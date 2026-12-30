"""Parity, migration, and ABI v12 compatibility tests for cmcd_projection_facts _cmcd_* columns."""

from __future__ import annotations

import ctypes
import json
import struct
import tempfile
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
import zstandard as zstd

from backend import config
from backend.core.clickhouse import client as ch_client_mod
from backend.core.clickhouse.rowbinary import CMCD_DERIVED_COLUMNS, cityhash64, encode_rowbinary
from backend.high_scale import _native
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_CMCD_COLS,
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_OMIT_PROJECTIONS_JSON,
    PreEncodedDerivedTable,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive import ArchiveSourceObject
from backend.high_scale.archive.clickhouse_batch import (
    _DOMAIN_COLUMNS,
    ClickHouseBatchAdapter,
    HighScaleBatch,
    _rows_for_domain,
    prepare_schema_sql,
    promote_cf_columns_and_mvs,
)
from backend.high_scale.cmcd import project_cmcd
from backend.high_scale.query import decode_source_object

pytestmark = pytest.mark.no_postgres

_LEGACY_MATERIALIZED_CMCD_DDL = """\
    _cmcd_sid String MATERIALIZED cmcd['sid'],
    _cmcd_sid_h UInt64 MATERIALIZED cityHash64(cmcd['sid']),
    _cmcd_cid String MATERIALIZED cmcd['cid'],
    _cmcd_ot LowCardinality(String) MATERIALIZED cmcd['ot'],
    _cmcd_sf LowCardinality(String) MATERIALIZED cmcd['sf'],
    _cmcd_st LowCardinality(String) MATERIALIZED cmcd['st'],
    _cmcd_bl Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['bl']),
    _cmcd_br Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['br']),
    _cmcd_mtp Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['mtp']),
    _cmcd_tb Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['tb']),
    _cmcd_bs Nullable(UInt8) MATERIALIZED if(cmcd['bs'] = '', NULL, cmcd['bs'] IN ('true', '1', 'True', 'TRUE')),
    _cmcd_su Nullable(UInt8) MATERIALIZED if(cmcd['su'] = '', NULL, cmcd['su'] IN ('true', '1', 'True', 'TRUE')),
    _cmcd_has_event UInt8 MATERIALIZED toUInt8(cmcd['sid'] != '' OR mapContains(cmcd, 'br') OR mapContains(cmcd, 'bl') OR mapContains(cmcd, 'ot')),"""

_DEFAULT_CMCD_DDL = """\
    _cmcd_sid String DEFAULT '',
    _cmcd_sid_h UInt64 DEFAULT 0,
    _cmcd_cid String DEFAULT '',
    _cmcd_ot LowCardinality(String) DEFAULT '',
    _cmcd_sf LowCardinality(String) DEFAULT '',
    _cmcd_st LowCardinality(String) DEFAULT '',
    _cmcd_bl Nullable(Float64) DEFAULT NULL,
    _cmcd_br Nullable(Float64) DEFAULT NULL,
    _cmcd_mtp Nullable(Float64) DEFAULT NULL,
    _cmcd_tb Nullable(Float64) DEFAULT NULL,
    _cmcd_bs Nullable(UInt8) DEFAULT NULL,
    _cmcd_su Nullable(UInt8) DEFAULT NULL,
    _cmcd_has_event UInt8 DEFAULT 0,"""

_SELECT_CMCD_13 = """\
SELECT
    event_timestamp,
    _cmcd_sid,
    toString(_cmcd_sid_h) AS _cmcd_sid_h,
    _cmcd_cid,
    _cmcd_ot,
    _cmcd_sf,
    _cmcd_st,
    _cmcd_bl IS NULL AS _bl_null,
    hex(reinterpretAsFixedString(_cmcd_bl)) AS _bl_hex,
    _cmcd_br IS NULL AS _br_null,
    hex(reinterpretAsFixedString(_cmcd_br)) AS _br_hex,
    _cmcd_mtp IS NULL AS _mtp_null,
    hex(reinterpretAsFixedString(_cmcd_mtp)) AS _mtp_hex,
    _cmcd_tb IS NULL AS _tb_null,
    hex(reinterpretAsFixedString(_cmcd_tb)) AS _tb_hex,
    _cmcd_bs,
    _cmcd_su,
    _cmcd_has_event
FROM {table}
ORDER BY event_timestamp"""


def _base_cmcd_cols() -> list[str]:
    return [c for c in _DOMAIN_COLUMNS["cmcd"] if c != "sample_prob"]


def _cmcd_schema_sql(*, legacy_materialized: bool = False) -> str:
    root = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
    raw = (root / "cmcd_schema.sql").read_text("utf-8")
    if legacy_materialized:
        assert _DEFAULT_CMCD_DDL in raw
        raw = raw.replace(_DEFAULT_CMCD_DDL, _LEGACY_MATERIALIZED_CMCD_DDL, 1)
    return prepare_schema_sql(raw, replicated=False)


def _edge_case_events() -> list[dict[str, Any]]:
    base_ms = 1_798_545_600_000  # 2026-12-29T12:00:00Z
    events: list[dict[str, Any]] = []

    def add(cmcd: dict[str, Any], *, country: str = "US", asn: int | None = 13335) -> None:
        i = len(events)
        sec, ms = divmod(base_ms + i * 1000, 1000)
        ts = f"2026-12-29T12:{sec // 60 % 60:02d}:{sec % 60:02d}.{ms:03d}Z"
        events.append(
            {"timestamp": ts, "url": f"/video/{i}", "status": 200, "country": country, "asn": asn, "cmcd": cmcd}
        )

    # Length boundaries for CityHash64 v1.0.2 (0..265, long, UTF-8, NUL) + cmcd_sid fallback ignored
    for n in (
        0,
        1,
        2,
        3,
        4,
        7,
        8,
        9,
        15,
        16,
        17,
        24,
        32,
        33,
        48,
        63,
        64,
        65,
        96,
        127,
        128,
        129,
        192,
        255,
        256,
        265,
        1024,
    ):
        sid = "".join(chr(ord("a") + (j * 7 + n) % 26) for j in range(n))
        add({"sid": sid, "cid": f"c-{n}"})
    add({"sid": "é'x-session-id-🚀", "cid": "utf8-cid"})
    add({"sid": "a\x00b\x00cdefghijklmnop", "cid": "nul-cid"})
    add({"cmcd_sid": "fallback-only-must-not-set-_cmcd_sid", "cid": "only-cid"})

    # mapContains vs NULL vs empty string for _cmcd_has_event
    add({"cid": "br-empty", "br": ""})
    add({"cid": "bl-empty", "bl": ""})
    add({"cid": "ot-empty", "ot": ""})
    add({"cid": "br-null", "br": None, "bl": None, "ot": None})
    add({"cid": "only-sf", "sf": "h", "st": "v"})

    # Float64 edge cases for bl/br/mtp/tb
    float_cases = [
        "",
        "0",
        "-0",
        "+0",
        "12.5",
        ".5",
        "5.",
        "1e5",
        "1e-324",
        "2.47e-324",
        "2.48e-324",
        "1e309",
        "-1e309",
        "inf",
        "-inf",
        "infinity",
        "Infinity",
        "nan",
        "-nan",
        "nan(123)",
        "-nan(a_1)",
        "nan(a-b)",
        " 123",
        "123 ",
        "1_000",
        "0x10",
        "abc",
        "123abc",
        "①",
    ]
    for i in range(0, len(float_cases), 4):
        chunk = float_cases[i : i + 4]
        cmcd: dict[str, Any] = {"sid": f"flt-{i}"}
        for key, val in zip(("bl", "br", "mtp", "tb"), chunk, strict=False):
            cmcd[key] = val
        add(cmcd)

    # Boolean edge cases for bs / su
    bool_cases = ["", "true", "1", "True", "TRUE", "false", "0", "tRuE", " true", "true ", "yes", "2", "False"]
    for i, val in enumerate(bool_cases):
        add(
            {
                "sid": f"bool-{i}",
                "ot": "v",
                "sf": "d",
                "st": "l",
                "bs": val,
                "su": bool_cases[(i + 1) % len(bool_cases)],
            }
        )
    return events


def _extract_cmcd_from_envelope(env: bytes) -> tuple[dict[str, Any], bytes]:
    (meta_len,) = struct.unpack_from("<I", env, 0)
    meta = json.loads(env[4 : 4 + meta_len])
    off = 4 + meta_len
    for entry in meta["chunks"]:
        off += int(entry["zstd_len"])
    for entry in meta.get("chunks_v2", ()):
        off += int(entry["zstd_len"])
    for entry in meta["derived_rb"]:
        zlen = int(entry["zstd_len"])
        if entry["domain"] == "cmcd":
            raw = zstd.ZstdDecompressor().decompress(env[off : off + zlen], max_output_size=8 * 1024 * 1024)
            return entry, raw
        off += zlen
    raise AssertionError("cmcd derived_rb entry missing from envelope")


def test_cityhash64_python_matches_chdb_all_branches() -> None:
    chdb_session = pytest.importorskip("chdb.session")
    cases = [bytes((j * 37 + i * 13) & 0xFF for j in range(i)) for i in range(0, 265)]
    cases += [
        b"",
        b"s1",
        b"\x00",
        b"\x00" * 16,
        b"\x00" * 65,
        "é'x-session-id-🚀".encode(),
        b"A" * 1024,
        b"B" * 4096,
    ]
    with chdb_session.Session() as db:
        vals = ", ".join(f"({i}, unhex('{b.hex()}'))" for i, b in enumerate(cases))
        out = json.loads(
            str(
                db.query(
                    f"SELECT idx, toString(cityHash64(s)) AS h FROM VALUES ('idx UInt32, s String', {vals}) ORDER BY idx",
                    "JSON",
                )
            )
        )["data"]
    assert len(out) == len(cases)
    for row in out:
        assert cityhash64(cases[row["idx"]]) == int(row["h"]), f"mismatch len={len(cases[row['idx']])}"


def test_cmcd_v12_rust_python_and_chdb_legacy_materialized_parity() -> None:
    chdb_session = pytest.importorskip("chdb.session")
    if not native_available():
        pytest.skip("libhs_fast not built")
    assert native_abi_version() >= 12

    events = _edge_case_events()
    payload = b"\n".join(json.dumps(e).encode("utf-8") for e in events) + b"\n"
    batch_uuid = str(uuid.uuid4())
    cmcd_uuid = str(uuid.uuid4())
    derived_uuids = {"cmcd": cmcd_uuid}

    with prepare_request_batch(
        [("raw/cmcd.log", "v1", payload)], service_id="svc-cmcd", transform_version="t1"
    ) as prep:
        assert prep is not None
        fin_v12 = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_projections=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_cmcd_cols=True,
        )
        assert fin_v12 is not None
        pre_cmcd = fin_v12.derived_rb["cmcd"]
        assert pre_cmcd.cmcd_cols is True
        assert pre_cmcd.row_count == len(events)
        rs_rb_v12 = zstd.ZstdDecompressor().decompress(pre_cmcd.rb_zstd, max_output_size=8 * 1024 * 1024)

        fin_v12_legacy = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_projections=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_cmcd_cols=False,
        )
        assert fin_v12_legacy is not None
        assert fin_v12_legacy.derived_rb["cmcd"].cmcd_cols is False
        rs_rb_v12_9col = zstd.ZstdDecompressor().decompress(
            fin_v12_legacy.derived_rb["cmcd"].rb_zstd, max_output_size=8 * 1024 * 1024
        )

        # Direct ABI v11 call emits legacy 9-col wire format matching v12 without bit 9.
        indices_arr = (ctypes.c_size_t * 1)(0)
        derived_json = json.dumps(derived_uuids).encode("utf-8")
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        flags_v11 = FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_DERIVED_RB | FINALIZE_FLAG_OMIT_PROJECTIONS_JSON
        assert (
            prep._lib.hs_fast_finalize_request_batch_v11(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                flags_v11,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        meta_v11, rs_rb_v11 = _extract_cmcd_from_envelope(_native._take_native_bytes(prep._lib, out_ptr, out_len))
        assert "cmcd_cols" not in meta_v11
        assert rs_rb_v11 == rs_rb_v12_9col

        # Passing bit 9 to v11 fails closed with rc == 1; passing bit 9 to v12 without bit 3 fails closed.
        assert (
            prep._lib.hs_fast_finalize_request_batch_v11(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                flags_v11 | FINALIZE_FLAG_EMIT_CMCD_COLS,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v12(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                None,
                0,
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_CMCD_COLS,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )

    # Python fallback byte-for-byte parity with Rust ABI v12.
    py_dec = decode_source_object(
        ArchiveSourceObject("svc-cmcd", "request", "raw/cmcd.log", "c", len(payload), "v1"),
        payload,
        transform_version="t1",
        domain="request",
    )
    py_cmcd_rows = tuple(p for ev in py_dec.events if (p := project_cmcd(ev)) is not None)
    assert len(py_cmcd_rows) == len(events)
    py_batch = HighScaleBatch("b-cmcd", "svc-cmcd", "cmcd", "1", py_cmcd_rows)
    base_cols = _base_cmcd_cols()
    cols_22 = [*base_cols, *CMCD_DERIVED_COLUMNS]
    mapped_22 = [
        (*r[:6], dict(sorted(r[6].items())), *r[7:]) for r in _rows_for_domain(py_batch, cmcd_uuid, direct_cmcd=True)
    ]
    py_rb_22 = encode_rowbinary("cmcd_projection_facts", cols_22, mapped_22)
    assert py_batch.digest == pre_cmcd.digest
    assert py_rb_22 == rs_rb_v12

    # Compare Rust ABI v12 inserted into DEFAULT table vs legacy ClickHouse MATERIALIZED expressions in chDB.
    db_name = f"cmcd_v12_{uuid.uuid4().hex[:10]}"
    with chdb_session.Session() as db, tempfile.TemporaryDirectory() as tmp:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(_cmcd_schema_sql(legacy_materialized=False))
            legacy_ddl = _cmcd_schema_sql(legacy_materialized=True).replace(
                "cmcd_projection_facts", "cmcd_projection_facts_legacy", 1
            )
            db.query(legacy_ddl)
            desc_default = {
                r["name"]: r["type"]
                for r in json.loads(str(db.query("DESCRIBE TABLE cmcd_projection_facts", "JSON")))["data"]
            }
            desc_legacy = {
                r["name"]: r["type"]
                for r in json.loads(str(db.query("DESCRIBE TABLE cmcd_projection_facts_legacy", "JSON")))["data"]
            }
            assert {c: desc_default[c] for c in CMCD_DERIVED_COLUMNS} == {
                c: desc_legacy[c] for c in CMCD_DERIVED_COLUMNS
            }

            p22 = Path(tmp) / "cmcd_22.rb"
            p22.write_bytes(rs_rb_v12)
            sql_cols_22 = ", ".join(f"`{c}`" for c in cols_22)
            schema_22 = ", ".join(f"`{c}` {desc_default[c]}" for c in cols_22)
            db.query(
                f"INSERT INTO cmcd_projection_facts ({sql_cols_22}) "
                f"SELECT {sql_cols_22} FROM file('{p22}', 'RowBinary', '{schema_22.replace(chr(39), chr(92) + chr(39))}')"
            )

            p9 = Path(tmp) / "cmcd_9.rb"
            p9.write_bytes(rs_rb_v12_9col)
            sql_cols_9 = ", ".join(f"`{c}`" for c in base_cols)
            schema_9 = ", ".join(f"`{c}` {desc_legacy[c]}" for c in base_cols)
            db.query(
                f"INSERT INTO cmcd_projection_facts_legacy ({sql_cols_9}) "
                f"SELECT {sql_cols_9} FROM file('{p9}', 'RowBinary', '{schema_9.replace(chr(39), chr(92) + chr(39))}')"
            )

            got_rows = json.loads(str(db.query(_SELECT_CMCD_13.format(table="cmcd_projection_facts"), "JSON")))["data"]
            exp_rows = json.loads(str(db.query(_SELECT_CMCD_13.format(table="cmcd_projection_facts_legacy"), "JSON")))[
                "data"
            ]
            assert len(got_rows) == len(events)
            assert got_rows == exp_rows
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


def test_cmcd_promote_migration_preserves_values_and_is_idempotent() -> None:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"cmcd_mig_{uuid.uuid4().hex[:10]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(_cmcd_schema_sql(legacy_materialized=True))
            db.query(
                """
                INSERT INTO cmcd_projection_facts
                    (service_id, projection_key, request_event_id, event_timestamp, batch_id, publication_state, cmcd, country, asn)
                VALUES
                    ('svc', generateUUIDv4(), generateUUIDv4(), '2026-12-29 12:00:00.000', generateUUIDv4(), 'visible',
                     map('sid', 's1', 'cid', 'c1', 'ot', 'v', 'sf', 'h', 'st', 'l', 'bl', '12.5', 'br', 'inf', 'mtp', '-nan', 'tb', '4000', 'bs', 'TRUE', 'su', '0'),
                     'US', 13335),
                    ('svc', generateUUIDv4(), generateUUIDv4(), '2026-12-29 12:00:01.000', generateUUIDv4(), 'visible',
                     map('br', ''), 'DE', NULL)
                """
            )
            before = json.loads(str(db.query(_SELECT_CMCD_13.format(table="cmcd_projection_facts"), "JSON")))["data"]

            executed: list[str] = []

            class _ChdbClient:
                def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
                    executed.append(sql)
                    out = db.query(sql, "JSONEachRow")
                    return [json.loads(line) for line in str(out).splitlines() if line.strip()]

            ch = _ChdbClient()
            promote_cf_columns_and_mvs(ch)  # type: ignore[arg-type]
            assert any("ALTER TABLE cmcd_projection_facts" in s for s in executed)
            executed.clear()
            promote_cf_columns_and_mvs(ch)  # type: ignore[arg-type]
            assert not any("ALTER TABLE cmcd_projection_facts" in s for s in executed)

            after = json.loads(str(db.query(_SELECT_CMCD_13.format(table="cmcd_projection_facts"), "JSON")))["data"]
            assert after == before

            cols_meta = ch.execute(
                "SELECT name, default_kind FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'cmcd_projection_facts' AND name LIKE '_cmcd_%'"
            )
            assert {r["name"] for r in cols_meta} == set(CMCD_DERIVED_COLUMNS)
            assert all(r["default_kind"] == "DEFAULT" for r in cols_meta)

            # Confirm explicit inserts are no longer overwritten by MATERIALIZED expressions.
            db.query(
                """
                INSERT INTO cmcd_projection_facts
                    (service_id, projection_key, request_event_id, event_timestamp, batch_id, publication_state, cmcd, country, asn,
                     _cmcd_sid, _cmcd_sid_h, _cmcd_cid, _cmcd_ot, _cmcd_sf, _cmcd_st, _cmcd_bl, _cmcd_br, _cmcd_mtp, _cmcd_tb, _cmcd_bs, _cmcd_su, _cmcd_has_event)
                VALUES
                    ('svc', generateUUIDv4(), generateUUIDv4(), '2026-12-29 12:00:02.000', generateUUIDv4(), 'visible',
                     map('sid', 'ignored'), 'US', NULL,
                     'explicit', 77, 'ec', 'a', 'd', 'v', 1.5, 2.5, 3.5, 4.5, 1, 0, 1)
                """
            )
            row = json.loads(
                str(
                    db.query(
                        "SELECT _cmcd_sid, _cmcd_sid_h, _cmcd_cid, _cmcd_bs, _cmcd_su, _cmcd_has_event "
                        "FROM cmcd_projection_facts WHERE event_timestamp = '2026-12-29 12:00:02.000'",
                        "JSONEachRow",
                    )
                )
            )
            assert row == {
                "_cmcd_sid": "explicit",
                "_cmcd_sid_h": 77,
                "_cmcd_cid": "ec",
                "_cmcd_bs": 1,
                "_cmcd_su": 0,
                "_cmcd_has_event": 1,
            }
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


def test_cmcd_v12_abi_guard_and_fail_closed_adapter() -> None:
    if native_available():
        payload = b'{"timestamp":"2025-12-29T12:00:00Z","url":"/v","status":200,"cmcd":{"sid":"s1"}}\n'
        with prepare_request_batch([("raw/g.log", "v1", payload)], service_id="svc", transform_version="t1") as prep:
            assert prep is not None
            with pytest.raises(ValueError, match="derived_batch_uuids"):
                finalize_request_batch(
                    prep,
                    (0,),
                    str(uuid.uuid4()),
                    emit_projections=True,
                    emit_cmcd_cols=True,
                )
            old_abi = prep._abi_version
            prep._abi_version = 11
            try:
                assert (
                    finalize_request_batch(
                        prep,
                        (0,),
                        str(uuid.uuid4()),
                        emit_projections=True,
                        derived_batch_uuids={"cmcd": str(uuid.uuid4())},
                        emit_cmcd_cols=True,
                    )
                    is None
                )
            finally:
                prep._abi_version = old_abi

    class _FakeCH:
        def __init__(self, col_rows: list[dict[str, str]]) -> None:
            self._col_rows = col_rows

        def execute(self, _sql: str, *_args: Any, **_kwargs: Any) -> list[dict[str, str]]:
            return self._col_rows

        def insert_rowbinary(self, *_args: Any, **_kwargs: Any) -> int:
            return 1

    from datetime import UTC, datetime

    ts = datetime(2025, 12, 29, 12, 0, tzinfo=UTC)
    batch = HighScaleBatch("b-1", "svc", "cmcd", "1", ())
    bid = str(uuid.uuid4())
    pre_22 = PreEncodedDerivedTable("cmcd", b"z", 10, 1, "sha256:abc", ts, ts, cmcd_cols=True)
    pre_9 = PreEncodedDerivedTable("cmcd", b"z", 10, 1, "sha256:abc", ts, ts, cmcd_cols=False)

    mat_cols = [{"name": c, "default_kind": "MATERIALIZED"} for c in CMCD_DERIVED_COLUMNS]
    def_cols = [{"name": c, "default_kind": "DEFAULT"} for c in CMCD_DERIVED_COLUMNS]
    mixed_cols = [
        {"name": c, "default_kind": "MATERIALIZED" if c == "_cmcd_sid" else "DEFAULT"} for c in CMCD_DERIVED_COLUMNS
    ]

    for bad_rows in (mat_cols, mixed_cols, []):
        adapter = ClickHouseBatchAdapter(_FakeCH(bad_rows))  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="DEFAULT"):
            adapter._prepare_batch_insert(batch, bid, pre_encoded=pre_22)
        assert adapter._prepare_batch_insert(batch, bid, pre_encoded=pre_9).columns == _base_cmcd_cols()

    ready_adapter = ClickHouseBatchAdapter(_FakeCH(def_cols))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="missing _cmcd_\\*"):
        ready_adapter._prepare_batch_insert(batch, bid, pre_encoded=pre_9)
    assert ready_adapter._prepare_batch_insert(batch, bid, pre_encoded=pre_22).columns == [
        *_base_cmcd_cols(),
        *CMCD_DERIVED_COLUMNS,
    ]

    py_batch = HighScaleBatch(
        "b-2",
        "svc",
        "cmcd",
        "1",
        (
            {
                "request_event_id": str(uuid.uuid4()),
                "timestamp": ts.isoformat(),
                "country": "US",
                "asn": 13335,
                "fields": {"sid": "s1", "br": "1000"},
            },
        ),
    )
    prep_py_ready = ready_adapter._prepare_batch_insert(py_batch, bid)
    assert prep_py_ready.columns[-13:] == list(CMCD_DERIVED_COLUMNS)
    assert prep_py_ready.mapped_rows is not None and len(prep_py_ready.mapped_rows[0]) == len(prep_py_ready.columns)

    mat_adapter = ClickHouseBatchAdapter(_FakeCH(mat_cols))  # type: ignore[arg-type]
    prep_py_mat = mat_adapter._prepare_batch_insert(py_batch, bid)
    assert "_cmcd_sid" not in prep_py_mat.columns


def test_cmcd_client_insert_rowbinary_wire(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, str | None, bytes]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.params.get("query", ""), request.headers.get("Content-Encoding"), request.content))
        return httpx.Response(200, text="", headers={"X-ClickHouse-Summary": '{"written_rows":"1"}'})

    settings = config.ClickHouseConfig(
        host="ch.local",
        port=8123,
        database="analytics",
        user="default",
        password="",
        secure=False,
        pool_max_size=1,
        pool_timeout_s=0.05,
    )
    client = ch_client_mod.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        cols_22 = [*_base_cmcd_cols(), *CMCD_DERIVED_COLUMNS]
        # constants.py is owned by a sibling; patch locally until *MATERIALIZED_CMCD_COLS is added to CLICKHOUSE_HIGH_SCALE_COLUMNS.
        monkeypatch.setitem(
            ch_client_mod.CLICKHOUSE_TABLE_COLUMNS,
            "cmcd_projection_facts",
            ch_client_mod.CLICKHOUSE_TABLE_COLUMNS["cmcd_projection_facts"] | set(CMCD_DERIVED_COLUMNS),
        )
        written = client.insert_rowbinary("cmcd_projection_facts", cols_22, b"payload", 1, compressed=True)
        assert written == 1
        assert len(seen) == 1
        sql, encoding, body = seen[0]
        assert sql == f"INSERT INTO `cmcd_projection_facts` ({', '.join(f'`{c}`' for c in cols_22)}) FORMAT RowBinary"
        assert encoding == "zstd"
        assert body == b"payload"
    finally:
        client.close()
