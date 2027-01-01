"""Parity, publication-fence, and fail-closed fallback tests for CMCD minute rollup reads."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import (
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
    cmcd_rollup_read_enabled,
)
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import cmcd_rollup as hs_cmcd_rollup
from backend.high_scale._native import finalize_request_batch, native_available, prepare_request_batch
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql, publication_batch_uuid
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id, build_cmcd_projection_key
from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS
from backend.models.analytics import CmcdAggregatesResponse, CmcdRequest
from backend.repositories.utils.response_cache import invalidate_service_cache
from backend.utils.bounded_cache import CacheRegistry
from tests.high_scale._ch_test_helpers import ALL_FIELDS, make_ch_test_service

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SERVICE_ID = "svc-cmcd-rollup"
_ALL_SECTIONS = {
    "overview",
    "sessions_ts",
    "buffer_health_ts",
    "bitrate_ts",
    "throughput_ts",
    "startup_ts",
    "session_duration_dist",
    "top_content",
    "rebuffer_by_country",
    "rebuffer_by_asn",
    "object_type_dist",
    "streaming_format_dist",
    "bitrate_ladder",
    "stream_type_dist",
}
_CMCD_DOMAINS = ("cmcd", "cmcd_summary", "cmcd_dims", "cmcd_session_minute")
_DOMAIN_TABLES = {
    "cmcd": "cmcd_projection_facts",
    "cmcd_summary": CMCD_SUMMARY_TABLE,
    "cmcd_dims": CMCD_DIMS_TABLE,
    "cmcd_session_minute": CMCD_SESSION_MINUTE_TABLE,
}


@contextmanager
def _isolated_chdb() -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        for filename in (
            "publication_schema.sql",
            "request_schema.sql",
            "cmcd_schema.sql",
            "cmcd_rollup_schema.sql",
        ):
            ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
            cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
            for stmt in cleaned.split(";"):
                if stmt.strip():
                    db.query(stmt.strip())
        yield db, ""


def _ch_type(val: Any) -> str:
    if isinstance(val, bool):
        return "UInt8"
    if isinstance(val, int):
        return "Int64"
    if isinstance(val, float):
        return "Float64"
    if isinstance(val, datetime):
        return "DateTime64(3, 'UTC')"
    return "String"


def _ch_literal(val: Any, ch_type: str) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, datetime):
        utc_dt = val.astimezone(UTC) if val.tzinfo is not None else val.replace(tzinfo=UTC)
        return f"toDateTime64('{utc_dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
    if ch_type.startswith("DateTime64"):
        return f"toDateTime64('{val}', 3, 'UTC')"
    if ch_type.startswith("UInt") or ch_type.startswith("Int") or ch_type == "Float64":
        return str(val)
    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


_PARAM_TOKEN_RE = re.compile(r"\{([a-zA-Z0-9_]+):([^}]+)\}")


def _substitute_params(sql: str, params: dict[str, Any]) -> str:
    def _repl(match: re.Match[str]) -> str:
        name, ch_type = match.group(1), match.group(2)
        if name not in params:
            return match.group(0)
        return _ch_literal(params[name], ch_type)

    return _PARAM_TOKEN_RE.sub(_repl, sql)


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        rendered = _substitute_params(sql, bound)
        raw = str(self._db.query(rendered, "JSON")).strip()
        if not raw:
            return []
        return json.loads(raw).get("data", [])


def _domain_uuids(service_id: str, manifest_id: str) -> dict[str, str]:
    return {
        dom: publication_batch_uuid(service_id, dom, "1", build_batch_id_from_manifest_id(f"{manifest_id}:{dom}"))
        for dom in _CMCD_DOMAINS
    }


def _insert_publication(
    db: Any,
    service_id: str,
    domain: str,
    batch_id: str,
    *,
    state: str = "visible",
    manifest_version: int = 1,
    rows: int = 1,
    updated_at: datetime | None = None,
) -> None:
    ts = updated_at or datetime.now(UTC)
    ts_sql = f"toDateTime64('{ts.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{batch_id}', '{service_id}', '{domain}', '1', 'sha256:00', {rows}, {rows}, 1, "
        f"'{state}', {manifest_version}, {ts_sql})"
    )


def _blake2b_64_be(text: str) -> int:
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big")


def _log_hist_slot_u16(val: float) -> int | None:
    if not math.isfinite(val):
        return None
    if val <= 0.0:
        return 0
    raw_slot = math.floor((math.log(val / 100.0) / math.log(600_000.0)) * 672.0)
    return max(1, min(2047, raw_slot + 256))


def _cmcd_bool(cm: dict[str, Any], key: str) -> bool | None:
    val = cm.get(key)
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val in ("true", "1", "True", "TRUE")
    return False


def _cmcd_float(cm: dict[str, Any], key: str) -> float | None:
    val = cm.get(key)
    if val is None or isinstance(val, bool) or val == "":
        return None
    try:
        parsed = float(val)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _ladder_tier(br: float) -> int:
    if br < 1000.0:
        return 1
    if br < 2500.0:
        return 2
    if br < 5000.0:
        return 3
    if br < 10000.0:
        return 4
    return 5


def _py_build_cmcd_tables(
    service_id: str,
    wires: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Mirror compute/hs-fast/src/cmcd_rollup.rs and cmcd_projection_facts for chdb parity tests."""
    raw_rows: list[dict[str, Any]] = []
    summaries: dict[tuple[datetime, str], dict[str, Any]] = {}
    dims: dict[tuple[datetime, str, str], dict[str, Any]] = {}
    sessions: dict[tuple[datetime, int, str, str, int, str, str], dict[str, Any]] = {}

    for wire in wires:
        cm = wire.get("cmcd")
        if not isinstance(cm, dict) or not any(v not in (None, "") for v in cm.values()):
            continue
        ts = datetime.fromisoformat(str(wire["timestamp"]).replace("Z", "+00:00")).astimezone(UTC)
        event_ms = int(ts.timestamp() * 1000)
        bkt = ts.replace(second=0, microsecond=0)
        eid = str(uuid4())
        proj_key = build_cmcd_projection_key({"request_event_id": eid})
        country = str(wire.get("country") or "").strip()
        raw_asn = wire.get("asn")
        asn_opt = int(raw_asn) if isinstance(raw_asn, int) and not isinstance(raw_asn, bool) and raw_asn > 0 else None
        raw_rows.append(
            {
                "service_id": service_id,
                "projection_key": proj_key,
                "request_event_id": eid,
                "event_timestamp": ts,
                "cmcd": {str(k): str(v) for k, v in cm.items() if v is not None},
                "country": country,
                "asn": asn_opt,
            }
        )

        sid = str(cm.get("sid") or cm.get("cmcd_sid") or "")
        if not (sid or "br" in cm or "bl" in cm or "ot" in cm):
            continue
        cid = str(cm.get("cid") or "")
        ot = str(cm.get("ot") or "")
        sf = str(cm.get("sf") or "")
        st = str(cm.get("st") or "")
        is_video = ot == "v"
        bl = _cmcd_float(cm, "bl")
        br = _cmcd_float(cm, "br")
        mtp = _cmcd_float(cm, "mtp")
        tb = _cmcd_float(cm, "tb")
        bs = _cmcd_bool(cm, "bs")
        su = _cmcd_bool(cm, "su")
        asn = asn_opt or 0

        pres = 0
        for cond, bit in (
            (bl is not None, 0),
            (br is not None, 1),
            (bs is not None, 2),
            (mtp is not None, 3),
            (bool(ot), 4),
            (bool(sf), 5),
            (bool(st), 6),
            (su is not None, 7),
            (tb is not None, 8),
            (bool(cid), 9),
            (bool(country), 10),
            (asn > 0, 11),
            (not sid, 12),
        ):
            if cond:
                pres |= 1 << bit
        bs_true = 1 if bs is True else 0
        su_true = 1 if su is True else 0

        s_acc = summaries.setdefault(
            (bkt, ot),
            {
                "bucket_start": bkt,
                "ot": ot,
                "semantic_version": 1,
                "events": 0,
                "presence_bits": 0,
                "bs_true_cnt": 0,
                "su_true_cnt": 0,
                "br_sum": 0.0,
                "br_cnt": 0,
                "bl_sum": 0.0,
                "bl_cnt": 0,
                "util_sum": 0.0,
                "util_cnt": 0,
                "bl_hist": {},
                "mtp_hist": {},
            },
        )
        s_acc["events"] += 1
        s_acc["presence_bits"] |= pres
        s_acc["bs_true_cnt"] += bs_true
        s_acc["su_true_cnt"] += su_true
        if br is not None:
            s_acc["br_sum"] += br
            s_acc["br_cnt"] += 1
            if tb is not None and tb > 0.0:
                s_acc["util_sum"] += br / tb
                s_acc["util_cnt"] += 1
        if bl is not None:
            s_acc["bl_sum"] += bl
            s_acc["bl_cnt"] += 1
            slot = _log_hist_slot_u16(bl)
            if slot is not None:
                s_acc["bl_hist"][slot] = s_acc["bl_hist"].get(slot, 0) + 1
        mtp_slot = _log_hist_slot_u16(mtp) if mtp is not None else None
        if mtp_slot is not None:
            s_acc["mtp_hist"][mtp_slot] = s_acc["mtp_hist"].get(mtp_slot, 0) + 1

        for dim_name, dim_val in (("ot", ot), ("sf", sf), ("st", st)):
            if dim_val:
                d_acc = dims.setdefault(
                    (bkt, dim_name, dim_val),
                    {
                        "bucket_start": bkt,
                        "dimension": dim_name,
                        "value": dim_val,
                        "semantic_version": 1,
                        "request_count": 0,
                        "bs_true_cnt": 0,
                        "br_sum": 0.0,
                        "br_cnt": 0,
                    },
                )
                d_acc["request_count"] += 1
        ladder_bit = 0
        if br is not None and br > 0.0 and (is_video or not ot):
            tier = _ladder_tier(br)
            if is_video:
                ladder_bit = 1 << (tier - 1)
                val = str(tier)
            else:
                ladder_bit = 1 << (tier + 4)
                val = f"all:{tier}"
            d_acc = dims.setdefault(
                (bkt, "ladder", val),
                {
                    "bucket_start": bkt,
                    "dimension": "ladder",
                    "value": val,
                    "semantic_version": 1,
                    "request_count": 0,
                    "bs_true_cnt": 0,
                    "br_sum": 0.0,
                    "br_cnt": 0,
                },
            )
            d_acc["request_count"] += 1
            d_acc["bs_true_cnt"] += bs_true
            d_acc["br_sum"] += br
            d_acc["br_cnt"] += 1

        if sid:
            sid_h = _blake2b_64_be(sid)
            skey = (bkt, sid_h, cid, country, asn, sf, st)
            m_acc = sessions.setdefault(
                skey,
                {
                    "bucket_start": bkt,
                    "sid_h": sid_h,
                    "cid": cid,
                    "country": country,
                    "asn": asn,
                    "sf": sf,
                    "st": st,
                    "semantic_version": 1,
                    "first_ts_ms": event_ms,
                    "last_ts_ms": event_ms,
                    "events": 0,
                    "bs_true_cnt": 0,
                    "ladder_mask": 0,
                    "br_sum_v": 0.0,
                    "br_cnt_v": 0,
                    "br_sum_all": 0.0,
                    "br_cnt_all": 0,
                    "bl_sum_v": 0.0,
                    "bl_cnt_v": 0,
                    "bl_sum_all": 0.0,
                    "bl_cnt_all": 0,
                    "mtp_hist_v": {},
                    "mtp_hist_all": {},
                },
            )
            m_acc["first_ts_ms"] = min(m_acc["first_ts_ms"], event_ms)
            m_acc["last_ts_ms"] = max(m_acc["last_ts_ms"], event_ms)
            m_acc["events"] += 1
            m_acc["bs_true_cnt"] += bs_true
            m_acc["ladder_mask"] |= ladder_bit
            if br is not None:
                m_acc["br_sum_all"] += br
                m_acc["br_cnt_all"] += 1
                if is_video:
                    m_acc["br_sum_v"] += br
                    m_acc["br_cnt_v"] += 1
            if bl is not None:
                m_acc["bl_sum_all"] += bl
                m_acc["bl_cnt_all"] += 1
                if is_video:
                    m_acc["bl_sum_v"] += bl
                    m_acc["bl_cnt_v"] += 1
            if mtp_slot is not None:
                m_acc["mtp_hist_all"][mtp_slot] = m_acc["mtp_hist_all"].get(mtp_slot, 0) + 1
                if is_video:
                    m_acc["mtp_hist_v"][mtp_slot] = m_acc["mtp_hist_v"].get(mtp_slot, 0) + 1
    return raw_rows, list(summaries.values()), list(dims.values()), list(sessions.values())


def _insert_domain_rows(
    db: Any,
    tmp_path: Path,
    service_id: str,
    dom: str,
    rows: list[dict[str, Any]],
    batch_uuid: str,
    *,
    row_state: str = "visible",
    pub_state: str = "visible",
) -> None:
    if not rows:
        return
    if dom == "cmcd":
        table = "cmcd_projection_facts"
        cols = [
            "service_id",
            "projection_key",
            "request_event_id",
            "event_timestamp",
            "batch_id",
            "publication_state",
            "cmcd",
            "country",
            "asn",
        ]
        mapped = [
            (
                service_id,
                r["projection_key"],
                r["request_event_id"],
                r["event_timestamp"],
                batch_uuid,
                row_state,
                r["cmcd"],
                r["country"],
                r["asn"],
            )
            for r in rows
        ]
    else:
        table, metric_cols = _ORIGIN_COLUMNS[dom]
        cols = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
        mapped = [(service_id, r["bucket_start"], *(r[c] for c in metric_cols), batch_uuid, row_state) for r in rows]
    raw_rb = encode_rowbinary(table, cols, mapped)
    rb_file = tmp_path / f"{dom}_{uuid4().hex[:8]}.rb"
    rb_file.write_bytes(raw_rb)
    db.query(f"INSERT INTO {table} ({', '.join(cols)}) FROM INFILE '{rb_file}' FORMAT RowBinary")
    _insert_publication(db, service_id, dom, batch_uuid, state=pub_state, rows=len(rows))


def _insert_request_agg_minutes(
    db: Any,
    service_id: str,
    minutes: dict[datetime, int],
    *,
    batch_id: str | None = None,
    row_state: str = "visible",
    pub_state: str = "visible",
) -> str:
    bid = batch_id or str(uuid4())
    if not minutes:
        return bid
    values: list[str] = []
    for bkt, count in sorted(minutes.items()):
        utc_bkt = bkt.astimezone(UTC).replace(second=0, microsecond=0)
        values.append(
            f"('{service_id}', toDateTime('{utc_bkt:%Y-%m-%d %H:%M:%S}', 'UTC'), "
            f"'status', '200', {int(count)}, '{bid}', '{row_state}')"
        )
    db.query(
        "INSERT INTO request_aggregates "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        + ", ".join(values)
    )
    _insert_publication(db, service_id, "request_aggregate", bid, state=pub_state, rows=len(minutes))
    return bid


def _ingest_batch(
    db: Any,
    tmp_path: Path,
    service_id: str,
    manifest_id: str,
    wires: list[dict[str, Any]],
    *,
    emit_domains: tuple[str, ...] = _CMCD_DOMAINS,
    emit_request_agg: bool = True,
    pub_states: dict[str, str] | None = None,
    row_states: dict[str, str] | None = None,
) -> dict[str, str]:
    if emit_request_agg and wires:
        agg_minutes: dict[datetime, int] = {}
        for wire in wires:
            ts = datetime.fromisoformat(str(wire["timestamp"]).replace("Z", "+00:00")).astimezone(UTC)
            bkt = ts.replace(second=0, microsecond=0)
            agg_minutes[bkt] = agg_minutes.get(bkt, 0) + 1
        _insert_request_agg_minutes(
            db,
            service_id,
            agg_minutes,
            row_state=(row_states or {}).get("request_aggregate", (row_states or {}).get("cmcd", "visible")),
            pub_state=(pub_states or {}).get("request_aggregate", (pub_states or {}).get("cmcd", "visible")),
        )
    uuids = _domain_uuids(service_id, manifest_id)
    if native_available():
        req_uuid = str(uuid4())
        raw = "\n".join(json.dumps(w) for w in wires).encode("utf-8")
        dctx = zstd.ZstdDecompressor()
        with prepare_request_batch(
            [(f"raw/{manifest_id}.log", "v1", raw)], service_id=service_id, transform_version="t1"
        ) as prep:
            assert prep is not None
            fin = finalize_request_batch(
                prep,
                tuple(range(len(prep.sources))),
                req_uuid,
                emit_projections=True,
                derived_batch_uuids=uuids,
                omit_projections_json=True,
                emit_cmcd_rollup=True,
            )
            assert fin is not None
            for dom in emit_domains:
                got = fin.derived_rb.get(dom)
                if got is None or got.row_count == 0:
                    continue
                raw_rb = dctx.decompress(got.rb_zstd, max_output_size=got.uncomp_bytes)
                if dom == "cmcd":
                    table = "cmcd_projection_facts"
                    cols = [
                        "service_id",
                        "projection_key",
                        "request_event_id",
                        "event_timestamp",
                        "batch_id",
                        "publication_state",
                        "cmcd",
                        "country",
                        "asn",
                    ]
                else:
                    table, metric_cols = _ORIGIN_COLUMNS[dom]
                    cols = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
                rb_file = tmp_path / f"{dom}_{uuid4().hex[:8]}.rb"
                rb_file.write_bytes(raw_rb)
                if row_states and row_states.get(dom) == "pending":
                    # publication_state is in ORDER BY on cmcd_minute_* tables, so rewrite via a staging table.
                    stage = f"_stage_{uuid4().hex[:8]}"
                    select_cols = [
                        "CAST('pending' AS Enum8('pending' = 1, 'visible' = 2)) AS publication_state"
                        if c == "publication_state"
                        else c
                        for c in cols
                    ]
                    db.query(f"CREATE TABLE {stage} AS {table}")
                    try:
                        db.query(f"INSERT INTO {stage} ({', '.join(cols)}) FROM INFILE '{rb_file}' FORMAT RowBinary")
                        db.query(
                            f"INSERT INTO {table} ({', '.join(cols)}) SELECT {', '.join(select_cols)} FROM {stage}"
                        )
                    finally:
                        db.query(f"DROP TABLE IF EXISTS {stage}")
                else:
                    db.query(f"INSERT INTO {table} ({', '.join(cols)}) FROM INFILE '{rb_file}' FORMAT RowBinary")
                p_state = (pub_states or {}).get(dom, "visible")
                _insert_publication(db, service_id, dom, uuids[dom], state=p_state, rows=got.row_count)
        return uuids

    raw_rows, s_rows, d_rows, m_rows = _py_build_cmcd_tables(service_id, wires)
    by_dom = {
        "cmcd": raw_rows,
        "cmcd_summary": s_rows,
        "cmcd_dims": d_rows,
        "cmcd_session_minute": m_rows,
    }
    for dom in emit_domains:
        _insert_domain_rows(
            db,
            tmp_path,
            service_id,
            dom,
            by_dom[dom],
            uuids[dom],
            row_state=(row_states or {}).get(dom, "visible"),
            pub_state=(pub_states or {}).get(dom, "visible"),
        )
    return uuids


def _multi_minute_wires(base: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    batch1 = [
        # Minute 0: s1 video US/13335 rebuffer=true, s2 video GB/20940 bl=0, s3 audio DE/no-asn
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "url": "/seg/1.ts",
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "4000",
                "br": "800",
                "mtp": "2000",
                "tb": "1600",
                "bs": "true",
                "su": "1",
            },
        },
        {
            "timestamp": (base + timedelta(seconds=20)).isoformat(),
            "url": "/seg/2.ts",
            "country": "GB",
            "asn": 20940,
            "cmcd": {
                "sid": "s2",
                "cid": "vid2",
                "ot": "v",
                "sf": "d",
                "st": "l",
                "bl": "0",
                "br": "2000",
                "mtp": "5000",
                "tb": "4000",
                "bs": "false",
                "su": "0",
            },
        },
        {
            "timestamp": (base + timedelta(seconds=35)).isoformat(),
            "url": "/seg/a1.m4a",
            "country": "DE",
            "cmcd": {
                "sid": "s3",
                "cid": "aud1",
                "ot": "a",
                "sf": "h",
                "st": "v",
                "bl": "9000",
                "br": "128",
                "mtp": "3000",
                "tb": "256",
            },
        },
        # Minute 1: s1 continues (no rebuffer, switches tier to 3 and switches country to CA/7922),
        # s4 single-event session (duration == 0!) with no mtp in FR.
        {
            "timestamp": (base + timedelta(minutes=1, seconds=10)).isoformat(),
            "url": "/seg/3.ts",
            "country": "CA",
            "asn": 7922,
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "8000",
                "br": "3500",
                "mtp": "9000",
                "tb": "7000",
                "bs": "false",
                "su": "0",
            },
        },
        {
            "timestamp": (base + timedelta(minutes=1, seconds=40)).isoformat(),
            "url": "/seg/4.ts",
            "country": "FR",
            "asn": 12322,
            "cmcd": {
                "sid": "s4",
                "cid": "vid2",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "3000",
                "br": "7000",
                "tb": "14000",
                "bs": "false",
            },
        },
    ]
    batch2 = [
        # Minute 1 overlap batch (same minute as batch1 to test multi-batch unmerged aggregation)
        {
            "timestamp": (base + timedelta(minutes=1, seconds=50)).isoformat(),
            "url": "/seg/5.ts",
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "6000",
                "br": "12000",
                "mtp": "15000",
                "tb": "24000",
                "bs": "false",
                "su": "0",
            },
        },
        # Minute 2: s2 ends after 2m10s, s5 starts with tier 2 & rebuffer=true
        {
            "timestamp": (base + timedelta(minutes=2, seconds=30)).isoformat(),
            "url": "/seg/6.ts",
            "country": "GB",
            "asn": 20940,
            "cmcd": {
                "sid": "s2",
                "cid": "vid2",
                "ot": "v",
                "sf": "d",
                "st": "l",
                "bl": "5000",
                "br": "4000",
                "mtp": "8000",
                "tb": "8000",
                "bs": "false",
                "su": "0",
            },
        },
        {
            "timestamp": (base + timedelta(minutes=2, seconds=45)).isoformat(),
            "url": "/seg/7.ts",
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "s5",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "1500",
                "br": "1500",
                "mtp": "4000",
                "tb": "3000",
                "bs": "true",
                "su": "1",
            },
        },
    ]
    return batch1, batch2


@pytest.fixture(autouse=True)
def _stub_and_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.config.is_cmcd_enabled", lambda _cfg: True)
    monkeypatch.setattr(
        hs_cmcd,
        "_asn_names",
        lambda _sid, _asns: {13335: "Cloudflare", 20940: "Akamai", 7922: "Comcast", 12322: "Free"},
    )
    hs_cmcd._memo.cache.clear()
    hs_cmcd_rollup._visibility_cache.clear()


def _assert_close_or_eq(got: float | None, expected: float | None, rel_tol: float = 0.03) -> None:
    if expected is None:
        assert got is None
        return
    assert got is not None
    if expected == 0.0:
        assert got == 0.0
        return
    assert math.isclose(got, expected, rel_tol=rel_tol, abs_tol=0.05), f"got={got} expected={expected}"


def _rollup_tables_touched(calls: list[tuple[str, dict[str, Any]]]) -> set[str]:
    found: set[str] = set()
    for sql, _ in calls:
        for tbl in (CMCD_SUMMARY_TABLE, CMCD_DIMS_TABLE, CMCD_SESSION_MINUTE_TABLE):
            if tbl in sql:
                found.add(tbl)
    return found


def test_default_flag_off_keeps_raw_path_untouched(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("HIGH_SCALE_CMCD_ROLLUP_READ", raising=False)
    assert cmcd_rollup_read_enabled() is False
    base = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    batch1, batch2 = _multi_minute_wires(base)
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m1", batch1)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m2", batch2)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60, top_n=10), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert res["has_data"] is True
        assert _rollup_tables_touched(client.calls) == set()
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        res0 = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60, top_n=10), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert res0["has_data"] is True
        assert _rollup_tables_touched(client.calls) == set()


@pytest.mark.parametrize("bucket_seconds", [60, 300])
def test_cmcd_rollup_chdb_parity_all_sections_multi_minute_multi_batch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bucket_seconds: int
) -> None:
    base = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    batch1, batch2 = _multi_minute_wires(base)
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m1", batch1)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m2", batch2)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=bucket_seconds, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        assert raw_res["_response_cache"]["state"] == "miss"

        # Flipping HIGH_SCALE_CMCD_ROLLUP_READ must not return the raw memoized response.
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        assert roll_res["_response_cache"]["state"] == "miss"
        assert _rollup_tables_touched(client.calls) == {
            CMCD_SUMMARY_TABLE,
            CMCD_DIMS_TABLE,
            CMCD_SESSION_MINUTE_TABLE,
        }
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        for sql, _ in client.calls:
            if "cmcd_rollup:session_hourly_plan" in sql:
                continue
            assert "publication_state='visible'" in sql
            assert "high_scale_batch_publications" in sql
            assert "cityHash64" not in sql
        assert len(client.calls) == 5
        summary_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:summary_and_dims" in sql)
        for col in ("br_sum_v", "bl_sum_v", "util_sum_v", "_bl_q", "_mtp_q"):
            assert re.search(rf"\b{col}\b", summary_sql), col
        for col in ("br_sum_all", "bl_sum_all", "util_sum_all", "_bl_q_all", "_mtp_q_all", "_med_mtp_all"):
            assert re.search(rf"\b{col}\b", summary_sql) is None, col
        life_ts_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:sessions_life_ts" in sql)
        assert life_ts_sql.count(f"FROM {CMCD_SESSION_MINUTE_TABLE}") == 1
        assert "WITH bkt_sid AS (" not in life_ts_sql
        assert (
            "GROUP BY GROUPING SETS ((cid, sid_h), (asn, sid_h), (sf, sid_h), (st, sid_h), (bucket_ts, sid_h), (sid_h))"
            in life_ts_sql
        )
        assert "ARRAY JOIN" not in life_ts_sql
        assert "mtp_hist" not in life_ts_sql
        assert "uniqExact" not in life_ts_sql
        assert "groupBitOr(ladder_mask)" in life_ts_sql
        assert "countIf(is_sess = 1 AND bitAnd(sess_ladder," in life_ts_sql
        assert "if(g_asn = 0, asn, toUInt32(0)) AS k_ord" in life_ts_sql
        assert (
            "row_number() OVER (PARTITION BY out_kind ORDER BY session_count DESC, out_k_ord ASC, out_k ASC)"
            in life_ts_sql
        )
        bd_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:session_breakdowns:" in sql]
        assert len(bd_sqls) == 2
        for sql in bd_sqls:
            assert "ARRAY JOIN" not in sql
        country_sql = next(sql for sql in bd_sqls if "session_breakdowns:rebuffer_by_country" in sql)
        scalar_sql = next(sql for sql in bd_sqls if "session_breakdowns:scalar" in sql)
        assert (
            f"if(semantic_version >= {hs_cmcd_rollup.CMCD_ROLLUP_SEMANTIC_VERSION}, "
            "w_mtp_hist_v, CAST(mtp_hist_v, 'Map(UInt16, Float64)')) AS _mh" in country_sql
        )
        assert re.search(r"\bmedian_mtp\b", country_sql)
        assert "mtp_hist_all" not in country_sql and re.search(r"\bmedian_mtp_all\b", country_sql) is None
        assert "WITH top_c AS (" not in country_sql
        assert "country IN (SELECT country FROM top_c)" not in country_sql
        assert country_sql.count(f"FROM {CMCD_SESSION_MINUTE_TABLE}") == 1
        for col in ("br_sum_v", "br_cnt_v", "bl_sum_v", "bl_cnt_v", "avg_br", "avg_bl"):
            assert re.search(rf"\b{col}\b", scalar_sql), col
        for col in ("br_sum_all", "br_cnt_all", "bl_sum_all", "bl_cnt_all", "avg_br_all", "avg_bl_all"):
            assert re.search(rf"\b{col}\b", scalar_sql) is None, col
        assert "arrayCumSum(" in country_sql and "quantileTDigestWeighted" not in country_sql

        CmcdAggregatesResponse.model_validate(roll_res)
        assert roll_res["has_data"] is True
        assert roll_res["available"] == raw_res["available"]
        assert roll_res["_approx"] is True
        assert roll_res["_approx_note"] == "Throughput percentiles use approximate quantiles."

        # Exact overview fields + approximate median_throughput.
        # Note: raw cmcd.py session_duration_dist omits HAVING duration > 0 (cmcd.py:1416-1417, 1475),
        # while cmcd_rollup always uses canonical duration > 0 (matching raw overview-only below).
        for key in (
            "active_sessions",
            "rebuffer_rate",
            "avg_bitrate",
            "avg_buffer_length",
            "peak_viewers",
        ):
            assert roll_res["overview"][key] == raw_res["overview"][key], f"overview.{key}"
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])

        # Exact timeseries fields + histogram quantile parity.
        assert roll_res["sessions_ts"] == raw_res["sessions_ts"]
        assert roll_res["bitrate_ts"] == raw_res["bitrate_ts"]
        assert roll_res["startup_ts"] == raw_res["startup_ts"]
        assert len(roll_res["buffer_health_ts"]) == len(raw_res["buffer_health_ts"])
        for got, exp in zip(roll_res["buffer_health_ts"], raw_res["buffer_health_ts"], strict=True):
            assert got["bucket"] == exp["bucket"]
            assert got["starvation_rate"] == exp["starvation_rate"]
            _assert_close_or_eq(got["p50_buffer"], exp["p50_buffer"])
            _assert_close_or_eq(got["p95_buffer"], exp["p95_buffer"])
        assert len(roll_res["throughput_ts"]) == len(raw_res["throughput_ts"])
        for got, exp in zip(roll_res["throughput_ts"], raw_res["throughput_ts"], strict=True):
            assert got["bucket"] == exp["bucket"]
            for p_key in ("p50", "p95", "p99"):
                _assert_close_or_eq(got[p_key], exp[p_key])

        # Exact distributions and breakdowns.
        assert roll_res["session_duration_dist"] == raw_res["session_duration_dist"]
        assert roll_res["top_content"] == raw_res["top_content"]
        assert roll_res["rebuffer_by_asn"] == raw_res["rebuffer_by_asn"]
        assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
        assert roll_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]

        assert len(roll_res["rebuffer_by_country"]) == len(raw_res["rebuffer_by_country"])
        for got, exp in zip(roll_res["rebuffer_by_country"], raw_res["rebuffer_by_country"], strict=True):
            assert got["country"] == exp["country"]
            assert got["rebuffer_rate"] == exp["rebuffer_rate"]
            assert got["session_count"] == exp["session_count"]
            _assert_close_or_eq(got["median_throughput"], exp["median_throughput"])
        fr_row = next(r for r in roll_res["rebuffer_by_country"] if r["country"] == "FR")
        assert fr_row["median_throughput"] is None

        # overview-only branch must match raw HAVING duration > 0 parity (excluding s4 duration == 0).
        hs_cmcd._memo.cache.clear()
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_ov = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        client.calls.clear()
        roll_ov = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        assert _rollup_tables_touched(client.calls)
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        ov_summary_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:summary" in sql)
        assert re.search(r"\b_med_mtp_v\b", ov_summary_sql)
        assert re.search(r"\b_med_mtp_all\b", ov_summary_sql) is None
        for key in (
            "active_sessions",
            "rebuffer_rate",
            "avg_bitrate",
            "avg_buffer_length",
            "peak_viewers",
            "avg_session_duration",
        ):
            assert roll_ov["overview"][key] == raw_ov["overview"][key], f"overview_only.{key}"
        assert roll_res["overview"]["avg_session_duration"] == roll_ov["overview"]["avg_session_duration"]
        _assert_close_or_eq(roll_ov["overview"]["median_throughput"], raw_ov["overview"]["median_throughput"])


def test_cmcd_rollup_chdb_parity_no_ot_uses_all_prefix_and_bl_without_bs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 11, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    wires = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "a1",
                "cid": "c1",
                "sf": "h",
                "st": "v",
                "bl": "3000",
                "br": "900",
                "mtp": "2500",
                "tb": "1800",
            },
        },
        {
            "timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "a1",
                "cid": "c1",
                "sf": "h",
                "st": "v",
                "bl": "6000",
                "br": "11000",
                "mtp": "14000",
                "tb": "22000",
            },
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-noot", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert len(client.calls) == 5
        summary_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:summary_and_dims" in sql)
        for col in ("br_sum_all", "bl_sum_all", "util_sum_all", "_bl_q_all", "_mtp_q_all"):
            assert re.search(rf"\b{col}\b", summary_sql), col
        for col in ("br_sum_v", "bl_sum_v", "util_sum_v", "_bl_q", "_mtp_q", "_med_mtp_v"):
            assert re.search(rf"\b{col}\b", summary_sql) is None, col
        life_ts_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:sessions_life_ts" in sql)
        assert life_ts_sql.count(f"FROM {CMCD_SESSION_MINUTE_TABLE}") == 1
        assert "WITH bkt_sid AS (" not in life_ts_sql
        assert "ARRAY JOIN" not in life_ts_sql
        assert "groupBitOr(ladder_mask)" in life_ts_sql
        bd_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:session_breakdowns:" in sql]
        assert len(bd_sqls) == 2
        for sql in bd_sqls:
            assert "ARRAY JOIN" not in sql
        scalar_sql = next(sql for sql in bd_sqls if "session_breakdowns:scalar" in sql)
        country_sql = next(sql for sql in bd_sqls if "session_breakdowns:rebuffer_by_country" in sql)
        for col in ("br_sum_all", "br_cnt_all", "bl_sum_all", "bl_cnt_all", "avg_br_all", "avg_bl_all"):
            assert re.search(rf"\b{col}\b", scalar_sql), col
        for col in ("br_sum_v", "br_cnt_v", "bl_sum_v", "bl_cnt_v", "avg_br", "avg_bl"):
            assert re.search(rf"\b{col}\b", scalar_sql) is None, col
        assert (
            f"if(semantic_version >= {hs_cmcd_rollup.CMCD_ROLLUP_SEMANTIC_VERSION}, "
            "w_mtp_hist_all, CAST(mtp_hist_all, 'Map(UInt16, Float64)')) AS _mh" in country_sql
        )
        assert "WITH top_c AS (" not in country_sql
        assert "arrayCumSum(" in country_sql and "quantileTDigestWeighted" not in country_sql
        assert roll_res["overview"]["rebuffer_rate"] == 0.0
        assert roll_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"]
        assert roll_res["overview"]["avg_bitrate"] == raw_res["overview"]["avg_bitrate"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["top_content"] == raw_res["top_content"]
        assert roll_res["rebuffer_by_asn"] == raw_res["rebuffer_by_asn"]
        assert roll_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
        assert "object_type_dist" not in roll_res


def test_cmcd_rollup_chdb_missing_sid_and_only_sid_minutes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    base = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    # Minute 0 & 1 have empty sid + cid: overview/bitrate/ladder/st can use rollup; top_content must fall back to raw.
    wires_missing_sid = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "cmcd": {"cid": "c1", "br": "1500", "bl": "2000", "st": "v"},
        },
        {
            "timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(),
            "country": "US",
            "cmcd": {"cid": "c1", "br": "3500", "bl": "4000", "st": "v"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-nosid", wires_missing_sid)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)
        no_content_secs = {"overview", "bitrate_ts", "bitrate_ladder", "stream_type_dist"}

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_nc = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), no_content_secs, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        client.calls.clear()
        roll_nc = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), no_content_secs, False)
        assert roll_nc["_response_cache"]["state"] == "miss"
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert roll_nc["overview"] == raw_nc["overview"]
        assert roll_nc["overview"]["active_sessions"] is None
        assert roll_nc["bitrate_ladder"] == raw_nc["bitrate_ladder"]
        assert roll_nc["stream_type_dist"] == raw_nc["stream_type_dist"]

        # With top_content requested and PRES_MISSING_SID + PRES_CID set, must fall back to raw.
        client.calls.clear()
        roll_tc = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"top_content"}, False)
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert roll_tc["top_content"][0]["content_id"] == "c1"
        assert roll_tc["top_content"][0]["session_count"] is None
        assert roll_tc["top_content"][0]["avg_bitrate"] == 2500.0

    # Minutes with ONLY sid (legitimately zero cmcd_minute_dims rows) must serve from rollup.
    with _isolated_chdb() as (db, _):
        wires_sid_only = [
            {"timestamp": (base + timedelta(seconds=5)).isoformat(), "cmcd": {"sid": "only1"}},
            {"timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(), "cmcd": {"sid": "only1"}},
        ]
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-sidonly", wires_sid_only)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 1
        assert res["overview"]["avg_session_duration"] == 60

    # Minutes with ot='' and br=0 (legitimately zero cmcd_minute_dims rows) must serve from rollup.
    with _isolated_chdb() as (db, _):
        wires_br_zero = [
            {"timestamp": (base + timedelta(seconds=5)).isoformat(), "cmcd": {"sid": "z1", "br": "0", "bl": "0"}},
            {
                "timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(),
                "cmcd": {"sid": "z1", "br": "0", "bl": "0"},
            },
        ]
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-brzero", wires_br_zero)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["avg_bitrate"] == 0.0
        assert res["overview"]["avg_buffer_length"] == 0.0
        assert res["buffer_health_ts"][0]["p50_buffer"] == 0.0
        assert res["bitrate_ladder"] == []


def test_cmcd_rollup_filtered_and_non_aligned_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    base = datetime(2026, 12, 25, 13, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    batch1, batch2 = _multi_minute_wires(base)
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-flt", batch1)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-flt2", batch2)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")

        # country filter -> raw cmcd_projection_facts
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60, filters={"country": {"mode": "include", "values": ["US"]}}),
            base.isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert _rollup_tables_touched(client.calls) == set()

        # asn filter -> raw cmcd_projection_facts
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60, filters={"asn": {"mode": "include", "values": ["13335"]}}),
            base.isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert _rollup_tables_touched(client.calls) == set()

        # invalid asn filter -> ValueError
        with pytest.raises(ValueError, match="asn"):
            hs_cmcd.cmcd_aggregates(
                svc,
                CmcdRequest(bucket_seconds=60, filters={"asn": {"mode": "include", "values": ["bad"]}}),
                base.isoformat(),
                end.isoformat(),
                {"overview"},
                False,
            )

        # url filter -> request_facts (not rollup)
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60, filters={"url": {"mode": "include", "values": ["/seg/1.ts"]}}),
            base.isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert any("request_facts" in sql for sql, _ in client.calls)
        assert _rollup_tables_touched(client.calls) == set()

        # Empty filter values -> still eligible for rollup!
        client.calls.clear()
        res_empty_flt = hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60, filters={"country": {"mode": "include", "values": []}}),
            base.isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert _rollup_tables_touched(client.calls)
        assert res_empty_flt["overview"]["active_sessions"] == 5

        # Non-minute-aligned bounds -> stitches rollup interior with raw edge span (no full-window raw overview).
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60),
            (base + timedelta(seconds=15)).isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert CMCD_SESSION_MINUTE_TABLE in _rollup_tables_touched(client.calls)
        assert not any("/* cmcd:overview */" in sql or "/* cmcd:probe */" in sql for sql, _ in client.calls)

        # Sub-minute bucket_seconds -> raw cmcd_projection_facts
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=30),
            base.isoformat(),
            end.isoformat(),
            {"overview"},
            False,
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert _rollup_tables_touched(client.calls) == set()


def test_cmcd_rollup_incomplete_window_pending_and_bad_semver_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    m0 = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {"sid": "x1", "cid": "c1", "ot": "v", "br": "1500", "bl": "3000"},
        }
    ]
    m1 = [
        {
            "timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {"sid": "x2", "cid": "c2", "ot": "v", "br": "2500", "bl": "5000"},
        }
    ]
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")

    # 1. Minute 1 missing from cmcd_minute_summary -> fallback to raw (sees both sessions x1, x2).
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "inc-m0", m0)
        _ingest_batch(
            db, tmp_path, _SERVICE_ID, "inc-m1", m1, emit_domains=("cmcd", "cmcd_dims", "cmcd_session_minute")
        )
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    # 2. Minute 1 missing from cmcd_minute_dims -> fallback to raw.
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "dim-m0", m0)
        _ingest_batch(
            db, tmp_path, _SERVICE_ID, "dim-m1", m1, emit_domains=("cmcd", "cmcd_summary", "cmcd_session_minute")
        )
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    # 3. Minute 1 missing from cmcd_session_minute -> fallback to raw.
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "sm-m0", m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "sm-m1", m1, emit_domains=("cmcd", "cmcd_summary", "cmcd_dims"))
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    # 4. Pending publication_state in table -> fallback to raw (only visible x1 counted).
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "pend-m0", m0)
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "pend-m1",
            m1,
            pub_states={"cmcd": "pending", "cmcd_summary": "pending"},
            row_states={"cmcd": "pending", "cmcd_summary": "pending"},
        )
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 1

    # 5. Row marked visible in cmcd_minute_summary, but receipt in high_scale_batch_publications is pending -> fallback.
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "rcpt-m0", m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "rcpt-m1", m1, pub_states={"cmcd_summary": "pending"})
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    # 6. Unlanded pending receipt in high_scale_batch_publications does NOT force raw fallback on a historical window,
    #    but DOES force raw fallback on a live-tail window (end >= now() - 300s).
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "inflight-hist-m0", m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "inflight-hist-m1", m1)
        _insert_publication(db, _SERVICE_ID, "cmcd_dims", str(uuid4()), state="pending", updated_at=datetime.now(UTC))
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert _rollup_tables_touched(client.calls)
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    live_end = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    live_base = live_end - timedelta(minutes=2)
    live_m0 = [
        {
            "timestamp": (live_base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {"sid": "l1", "cid": "c1", "ot": "v", "br": "1500", "bl": "3000"},
        }
    ]
    live_m1 = [
        {
            "timestamp": (live_base + timedelta(minutes=1, seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {"sid": "l2", "cid": "c2", "ot": "v", "br": "2500", "bl": "5000"},
        }
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "inflight-live-m0", live_m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "inflight-live-m1", live_m1)
        _insert_publication(db, _SERVICE_ID, "cmcd_dims", str(uuid4()), state="pending", updated_at=datetime.now(UTC))
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), live_base.isoformat(), live_end.isoformat(), _ALL_SECTIONS, False
        )
        assert _rollup_tables_touched(client.calls)
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["overview"]["active_sessions"] == 2

    # 7. Incompatible semantic_version NOT IN (1, 2) -> fallback to raw.
    for bad_dom, bad_tbl, extra_cols, extra_vals in (
        ("cmcd_summary", CMCD_SUMMARY_TABLE, "ot, events", "'v', 1"),
        ("cmcd_dims", CMCD_DIMS_TABLE, "dimension, value, request_count", "'ot', 'v', 1"),
        (
            "cmcd_session_minute",
            CMCD_SESSION_MINUTE_TABLE,
            "sid_h, cid, country, asn, sf, st, events",
            "1, '', 'US', 0, '', '', 1",
        ),
    ):
        with _isolated_chdb() as (db, _):
            _ingest_batch(db, tmp_path, _SERVICE_ID, f"sv-m0-{bad_dom}", m0)
            _ingest_batch(db, tmp_path, _SERVICE_ID, f"sv-m1-{bad_dom}", m1)
            bad_bid = str(uuid4())
            bkt_sql = f"toDateTime('{base:%Y-%m-%d %H:%M:%S}', 'UTC')"
            db.query(
                f"INSERT INTO {bad_tbl} (service_id, bucket_start, {extra_cols}, semantic_version, batch_id, publication_state) "
                f"VALUES ('{_SERVICE_ID}', {bkt_sql}, {extra_vals}, 3, '{bad_bid}', 'visible')"
            )
            _insert_publication(db, _SERVICE_ID, bad_dom, bad_bid, state="visible", rows=1)
            client = _ChdbClient(db)
            svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
            hs_cmcd._memo.cache.clear()
            res = hs_cmcd.cmcd_aggregates(
                svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
            )
            assert any("cmcd_projection_facts" in sql for sql, _ in client.calls), bad_dom
            assert res["overview"]["active_sessions"] == 2

    # 8. Empty window -> fallback to raw and return empty_cmcd_aggregates.
    with _isolated_chdb() as (db, _):
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["has_data"] is False


def test_cmcd_rollup_verifies_blake2b_sid_h_and_weighted_country_median(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 15, 0, tzinfo=UTC)
    end = base + timedelta(minutes=1)
    wires = [
        {
            "timestamp": (base + timedelta(seconds=1)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sid-alpha", "ot": "v", "mtp": "2000", "bl": "1000", "bs": "true"},
        },
        {
            "timestamp": (base + timedelta(seconds=2)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sid-alpha", "ot": "v", "mtp": "2000", "bl": "1000", "bs": "false"},
        },
        {
            "timestamp": (base + timedelta(seconds=3)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sid-alpha", "ot": "v", "mtp": "2000", "bl": "1000", "bs": "false"},
        },
        {
            "timestamp": (base + timedelta(seconds=4)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sid-beta", "ot": "v", "mtp": "10000", "bl": "1000", "bs": "false"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-b2b", wires)
        hashes = {
            int(r["sid_h"])
            for r in json.loads(str(db.query(f"SELECT DISTINCT sid_h FROM {CMCD_SESSION_MINUTE_TABLE}", "JSON")))[
                "data"
            ]
        }
        expected_hashes = {
            int.from_bytes(hashlib.blake2b(s.encode("utf-8"), digest_size=8).digest(), "big")
            for s in ("sid-alpha", "sid-beta")
        }
        assert hashes == expected_hashes

        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"rebuffer_by_country"}, False
        )
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        roll_res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"rebuffer_by_country"}, False
        )
        assert roll_res["rebuffer_by_country"][0]["session_count"] == 2
        assert roll_res["rebuffer_by_country"][0]["rebuffer_rate"] == 50.0
        _assert_close_or_eq(
            roll_res["rebuffer_by_country"][0]["median_throughput"],
            raw_res["rebuffer_by_country"][0]["median_throughput"],
        )


def test_cmcd_rollup_country_median_ignores_empty_mtp_hist_nan(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    base = datetime(2026, 12, 25, 16, 0, tzinfo=UTC)
    end = base + timedelta(minutes=1)
    wires_video = [
        {
            "timestamp": (base + timedelta(seconds=1)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "v-with-mtp", "ot": "v", "mtp": "4000", "bl": "1000", "bs": "false"},
        },
        {
            "timestamp": (base + timedelta(seconds=2)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "v-no-mtp", "ot": "v", "bl": "1000", "bs": "true"},
        },
        {
            "timestamp": (base + timedelta(seconds=3)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "a-only", "ot": "a", "mtp": "9000", "bl": "1000", "bs": "false"},
        },
        {
            "timestamp": (base + timedelta(seconds=4)).isoformat(),
            "country": "FR",
            "cmcd": {"sid": "fr-no-mtp", "ot": "v", "bl": "1000", "bs": "false"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-nan-v", wires_video)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"rebuffer_by_country"}, False
        )
        country_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:rebuffer_by_country" in sql)
        assert "mtp_reqs > 0 AND isFinite(median_mtp)" in country_sql
        assert "mtp_reqs_all" not in country_sql
        assert "median_mtp_all" not in country_sql
        by_country = {r["country"]: r for r in res["rebuffer_by_country"]}
        assert by_country["US"]["session_count"] == 3
        _assert_close_or_eq(by_country["US"]["median_throughput"], 4000.0)
        assert by_country["FR"]["median_throughput"] is None

    wires_no_ot = [
        {
            "timestamp": (base + timedelta(seconds=1)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "n1", "mtp": "6000", "bl": "1000"},
        },
        {
            "timestamp": (base + timedelta(seconds=2)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "n2", "bl": "1000"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-nan-all", wires_no_ot)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"rebuffer_by_country"}, False
        )
        country_sql_all = next(sql for sql, _ in client.calls if "cmcd_rollup:rebuffer_by_country" in sql)
        assert "mtp_reqs_all > 0 AND isFinite(median_mtp_all)" in country_sql_all
        assert "mtp_hist_v" not in country_sql_all
        assert re.search(r"\bmedian_mtp\b", country_sql_all) is None
        by_country = {r["country"]: r for r in res["rebuffer_by_country"]}
        assert by_country["US"]["session_count"] == 2
        _assert_close_or_eq(by_country["US"]["median_throughput"], 6000.0)


def test_cmcd_rollup_sparse_idle_minute_and_uncovered_agg_minute(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 17, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    m0 = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sp1", "cid": "c1", "ot": "v", "br": "1500", "bl": "3000", "bs": "false"},
        }
    ]
    m2 = [
        {
            "timestamp": (base + timedelta(minutes=2, seconds=5)).isoformat(),
            "country": "US",
            "cmcd": {"sid": "sp2", "cid": "c1", "ot": "v", "br": "2500", "bl": "5000", "bs": "true"},
        }
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "sp-m0", m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "sp-m2", m2)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(
            svc, req, base.isoformat(), end.isoformat(), {"overview", "sessions_ts"}, False
        )
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(
            svc, req, base.isoformat(), end.isoformat(), {"overview", "sessions_ts"}, False
        )
        assert _rollup_tables_touched(client.calls)
        assert not any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert roll_res["overview"] == raw_res["overview"]
        assert roll_res["sessions_ts"] == raw_res["sessions_ts"]
        assert len(roll_res["sessions_ts"]) == 3
        assert roll_res["sessions_ts"][1]["concurrent_sessions"] == 0

        # Once minute 1 has request_aggregates without cmcd_minute_summary, fail closed to raw.
        _insert_request_agg_minutes(db, _SERVICE_ID, {base + timedelta(minutes=1): 5})
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        fb_res = hs_cmcd.cmcd_aggregates(
            svc, req, base.isoformat(), end.isoformat(), {"overview", "sessions_ts"}, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert fb_res["overview"] == raw_res["overview"]


def test_cmcd_rollup_pres_missing_sid_with_cid_matches_raw_semantics(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 18, 0, tzinfo=UTC)
    end = base + timedelta(minutes=1)
    # Raw cmcd.py does not filter sid != '' in top_content, so dropping the sid='' row would
    # silently return avg_bitrate=1000.0 instead of 3000.0.
    wires = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "cmcd": {"sid": "s1", "cid": "c1", "br": "1000", "bl": "2000"},
        },
        {
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "cmcd": {"cid": "c1", "br": "5000", "bl": "6000"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-mixed-sid-cid", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"top_content"}, False
        )
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)
        assert res["top_content"] == [
            {
                "content_id": "c1",
                "session_count": None,
                "rebuffer_rate": None,
                "avg_bitrate": 3000.0,
                "avg_buffer_length": 4000.0,
            }
        ]


def test_cmcd_rollup_visibility_cache_hit_invalidation_and_dirty_short_circuit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
    end = base + timedelta(minutes=1)
    wires = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "cmcd": {"sid": "vc1", "cid": "c1", "ot": "v", "br": "1500", "bl": "3000"},
        }
    ]
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-vis", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60)

        # Cold miss: coverage SQL includes the 3 unfenced checks.
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        cov1 = next(sql for sql, _ in client.calls if "cmcd_rollup:coverage" in sql)
        assert "s_unfenced" in cov1 and "d_unfenced" in cov1 and "m_unfenced" in cov1

        # Warm visibility cache hit (after clearing response memo): skips all 3 visibility subqueries.
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        cov2 = next(sql for sql, _ in client.calls if "cmcd_rollup:coverage" in sql)
        assert "s_unfenced" not in cov2
        assert "d_unfenced" not in cov2
        assert "m_unfenced" not in cov2

        # Other service invalidation leaves our cached entry intact.
        invalidate_service_cache("other-service", scope="ingest")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        cov3 = next(sql for sql, _ in client.calls if "cmcd_rollup:coverage" in sql)
        assert "s_unfenced" not in cov3

        # Ingest invalidation for this service forces visibility re-check.
        invalidate_service_cache(_SERVICE_ID, scope="ingest")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), {"overview"}, False)
        cov4 = next(sql for sql, _ in client.calls if "cmcd_rollup:coverage" in sql)
        assert "s_unfenced" in cov4

        # CacheRegistry clear also resets the visibility cache.
        assert CacheRegistry.clear("high_scale.cmcd_rollup._visibility_cache") is True
        assert len(hs_cmcd_rollup._visibility_cache) == 0

    # Dirty visibility result short-circuits before issuing coverage SQL until invalidated.
    with _isolated_chdb() as (db, _):
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "m-vis-dirty",
            wires,
            pub_states={"cmcd_summary": "pending"},
        )
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"overview"}, False
        )
        assert any("cmcd_rollup:coverage" in sql for sql, _ in client.calls)
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)

        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), {"overview"}, False
        )
        assert not any("cmcd_rollup:coverage" in sql for sql, _ in client.calls)
        assert any("cmcd_projection_facts" in sql for sql, _ in client.calls)


def test_cmcd_rollup_eligible_window_alignment_edges() -> None:
    base = datetime(2026, 12, 25, 20, 0, tzinfo=UTC)
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=2), 60) is True
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=10), 300) is True
    assert hs_cmcd_rollup._eligible_window(base, base, 60) is False
    assert hs_cmcd_rollup._eligible_window(base + timedelta(minutes=1), base, 60) is False
    assert hs_cmcd_rollup._eligible_window(base + timedelta(seconds=1), base + timedelta(minutes=2), 60) is False
    assert hs_cmcd_rollup._eligible_window(base + timedelta(microseconds=500), base + timedelta(minutes=2), 60) is False
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=2, seconds=30), 60) is False
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=2, microseconds=1), 60) is False
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=2), 30) is False
    assert hs_cmcd_rollup._eligible_window(base, base + timedelta(minutes=2), 90) is False


def test_cmcd_rollup_fallback_reason_logging_names_failing_fields(caplog: pytest.LogCaptureFixture) -> None:
    import logging

    from backend.core.request_telemetry import HighScaleSections

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 25, 21, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)

    class _StubClient:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return self._rows

    def _call(
        rows: list[dict[str, Any]],
        *,
        start: datetime = base,
        stop: datetime = end,
        bucket_seconds: int = 60,
        sections: set[str] | None = None,
    ) -> dict[str, Any] | None:
        svc = make_ch_test_service(_StubClient(rows), _SERVICE_ID, b"s" * 32)
        return hs_cmcd_rollup.try_cmcd_rollup_aggregates(
            svc,
            CmcdRequest(bucket_seconds=bucket_seconds, top_n=10),
            start,
            stop,
            sections,
            cmcd_available=True,
            trace=HighScaleSections(_SERVICE_ID, "cmcd"),
            format_bucket_ts=hs_cmcd._format_bucket_ts,
            pad_fn=hs_cmcd._pad,
            round_fn=hs_cmcd._round,
            sessions_ts_fn=hs_cmcd._sessions_ts,
            asn_names_fn=hs_cmcd._asn_names,
            duration_buckets=hs_cmcd._DURATION_BUCKETS,
            bitrate_ladder_tiers=hs_cmcd._BITRATE_LADDER_TIERS,
        )

    for start_t, stop_t, bs, expected_reason in (
        (end, base, 60, "invalid_window"),
        (base + timedelta(seconds=5), end, 60, "unaligned_window"),
        (base, end, 30, "invalid_bucket_seconds"),
    ):
        caplog.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        assert _call([], start=start_t, stop=stop_t, bucket_seconds=bs) is None
        msg = "\n".join(r.getMessage() for r in caplog.records)
        assert f"reason={expected_reason}" in msg and f"failed=['{expected_reason}']" in msg

    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call([]) is None
    assert "reason=empty_coverage" in caplog.text and "failed=['cov_rows']" in caplog.text

    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call([{"s_unfenced": 0, "d_unfenced": 2, "m_unfenced": 0}]) is None
    assert "reason=unfenced_rows" in caplog.text and "failed=['d_unfenced']" in caplog.text
    assert "d_unfenced=2" in caplog.text

    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    fenced_res = _call(
        [
            {
                "s_unfenced": 0,
                "d_unfenced": 2,
                "m_unfenced": 0,
                "orphan_minutes": 0,
                "uncovered_minutes": 0,
                "bad_ver": 0,
                "missing_dim_minutes": 0,
                "missing_session_minutes": 0,
                "events": 10,
                "presence_bits": 0,
            }
        ],
        sections={"overview"},
    )
    assert fenced_res is not None
    assert "reason=unfenced_rows_fenced" in caplog.text and "failed=['d_unfenced']" in caplog.text
    assert "d_unfenced=2" in caplog.text
    assert len(hs_cmcd_rollup._visibility_cache) == 0

    # Second call with same client token hits dirty visibility cache and logs unfenced_cached.
    caplog.clear()
    dirty_client = _StubClient([])
    dirty_svc = make_ch_test_service(dirty_client, _SERVICE_ID, b"s" * 32)
    vis_key = (
        _SERVICE_ID,
        hs_cmcd_rollup.client_cache_token(dirty_client),
        hs_cmcd_rollup.normalize_cache_bound(base),
        hs_cmcd_rollup.normalize_cache_bound(end),
    )
    hs_cmcd_rollup._visibility_cache[vis_key] = False
    assert (
        hs_cmcd_rollup.try_cmcd_rollup_aggregates(
            dirty_svc,
            CmcdRequest(bucket_seconds=60),
            base,
            end,
            {"overview"},
            cmcd_available=True,
            trace=HighScaleSections(_SERVICE_ID, "cmcd"),
            format_bucket_ts=hs_cmcd._format_bucket_ts,
            pad_fn=hs_cmcd._pad,
            round_fn=hs_cmcd._round,
            sessions_ts_fn=hs_cmcd._sessions_ts,
            asn_names_fn=hs_cmcd._asn_names,
            duration_buckets=hs_cmcd._DURATION_BUCKETS,
            bitrate_ladder_tiers=hs_cmcd._BITRATE_LADDER_TIERS,
        )
        is None
    )
    assert "reason=unfenced_cached" in caplog.text and "failed=['visibility_cache']" in caplog.text

    base_cov = {
        "s_unfenced": 0,
        "d_unfenced": 0,
        "m_unfenced": 0,
        "orphan_minutes": 0,
        "uncovered_minutes": 0,
        "bad_ver": 0,
        "missing_dim_minutes": 0,
        "missing_session_minutes": 0,
        "events": 5,
        "presence_bits": 0,
    }
    for bad_field in (
        "orphan_minutes",
        "uncovered_minutes",
        "bad_ver",
        "missing_dim_minutes",
        "missing_session_minutes",
    ):
        caplog.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        assert _call([{**base_cov, bad_field: 1}]) is None
        assert "reason=coverage_incomplete" in caplog.text
        assert f"failed=['{bad_field}']" in caplog.text
        assert f"{bad_field}=1" in caplog.text

    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call([{**base_cov, "events": 0}]) is None
    assert "reason=no_events" in caplog.text and "failed=['events']" in caplog.text

    # Direct call without raw_top_content_fn fails closed with explicit missing_sid_with_cid reason.
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert (
        _call(
            [{**base_cov, "presence_bits": hs_cmcd_rollup.PRES_MISSING_SID | hs_cmcd_rollup.PRES_CID}],
            sections={"overview", "top_content"},
        )
        is None
    )
    assert "reason=missing_sid_with_cid" in caplog.text
    assert "PRES_MISSING_SID" in caplog.text and "PRES_CID" in caplog.text and "top_content" in caplog.text


@pytest.mark.parametrize("with_ot", [True, False])
def test_cmcd_rollup_partial_top_content_raw_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture, with_ot: bool
) -> None:
    import logging

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 25, 22, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    ot_v = {"ot": "v"} if with_ot else {}
    ot_a = {"ot": "a"} if with_ot else {}
    wires = [
        {
            "timestamp": (base + timedelta(seconds=5)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                **ot_v,
                "sf": "h",
                "st": "v",
                "br": "1000",
                "bl": "2000",
                "mtp": "4000",
                "tb": "2000",
                "bs": "false",
                "su": "1",
            },
        },
        # sid-less row with cid must contribute to raw top_content avg_bitrate/avg_buffer_length.
        {
            "timestamp": (base + timedelta(seconds=15)).isoformat(),
            "country": "US",
            "asn": 13335,
            "cmcd": {
                "cid": "vid1",
                **ot_v,
                "st": "v",
                "br": "5000",
                "bl": "6000",
                "mtp": "8000",
                "tb": "10000",
                "bs": "true",
                "su": "0",
            },
        },
        # Audio-only cid stays present in top_content with None metrics when ot is present.
        {
            "timestamp": (base + timedelta(minutes=1, seconds=5)).isoformat(),
            "country": "GB",
            "asn": 20940,
            "cmcd": {"sid": "s2", "cid": "aud1", **ot_a, "st": "l", "br": "200", "bl": "1000"},
        },
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, f"m-partial-{with_ot}", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        data_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:coverage" not in sql]
        assert any(CMCD_SUMMARY_TABLE in sql for sql in data_sqls)
        assert any(CMCD_DIMS_TABLE in sql for sql in data_sqls)
        assert not any(CMCD_SESSION_MINUTE_TABLE in sql for sql in data_sqls)
        raw_data_sqls = [sql for sql in data_sqls if "cmcd_projection_facts" in sql]
        assert len(raw_data_sqls) == 1
        assert "/* cmcd:top_content_raw */" in raw_data_sqls[0]
        assert "reason=partial_top_content_raw" in caplog.text
        assert "raw_sections=['top_content']" in caplog.text

        CmcdAggregatesResponse.model_validate(roll_res)
        assert roll_res["top_content"] == raw_res["top_content"]
        assert roll_res["overview"] == {
            **raw_res["overview"],
            "median_throughput": roll_res["overview"]["median_throughput"],
        }
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])
        assert roll_res["overview"]["active_sessions"] is None
        assert roll_res["bitrate_ts"] == raw_res["bitrate_ts"]
        assert roll_res["startup_ts"] == raw_res["startup_ts"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
        if with_ot:
            assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
        else:
            assert "object_type_dist" not in roll_res
        for omitted in (
            "sessions_ts",
            "session_duration_dist",
            "rebuffer_by_country",
            "rebuffer_by_asn",
            "streaming_format_dist",
        ):
            assert omitted not in roll_res


def _cmcd_wire(
    ts: datetime,
    *,
    sid: str,
    cid: str = "vid1",
    ot: str = "v",
    sf: str = "h",
    st: str = "v",
    country: str = "US",
    asn: int = 13335,
    br: str = "2000",
    bl: str = "3000",
    mtp: str = "5000",
    tb: str = "4000",
    bs: str = "false",
    su: str = "0",
) -> dict[str, Any]:
    return {
        "timestamp": ts.isoformat(),
        "country": country,
        "asn": asn,
        "cmcd": {
            "sid": sid,
            "cid": cid,
            "ot": ot,
            "sf": sf,
            "st": st,
            "br": br,
            "bl": bl,
            "mtp": mtp,
            "tb": tb,
            "bs": bs,
            "su": su,
        },
    }


@pytest.mark.parametrize("gap_side,bucket_seconds", [("tail", 60), ("head", 60), ("tail", 300)])
def test_cmcd_rollup_partial_gap_stitch_head_tail_and_straddling_bucket_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    gap_side: str,
    bucket_seconds: int,
) -> None:
    import logging

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    end = base + timedelta(minutes=5)
    gap_min = 4 if gap_side == "tail" else 0
    covered_mins = [m for m in range(5) if m != gap_min]
    covered_wires = [
        _cmcd_wire(
            base + timedelta(minutes=m, seconds=10),
            sid="shared-sid",
            br=str(1000 + m * 500),
            bl=str(2000 + m * 200),
            mtp=str(4000 + m * 1000),
            bs="true" if m == 2 else "false",
            su="1" if m == 1 else "0",
        )
        for m in covered_mins
    ]
    covered_wires.append(
        _cmcd_wire(
            base + timedelta(minutes=covered_mins[0], seconds=25),
            sid=f"only-cov-{gap_side}",
            cid="vid2",
            country="GB",
            asn=20940,
            br="3000",
            bl="4000",
            mtp="8000",
            tb="6000",
            bs="false",
            su="0",
        )
    )
    # Gap minute shares "shared-sid" with covered minutes (tests cross-boundary dedup exactness)
    # and carries exact boundary timestamps .000 and 59.999 (tests zero double-counting).
    gap_wires = [
        _cmcd_wire(
            base + timedelta(minutes=gap_min),
            sid="shared-sid",
            br="6000",
            bl="9000",
            mtp="12000",
            tb="10000",
            bs="true",
            su="1",
        ),
        _cmcd_wire(
            base + timedelta(minutes=gap_min, seconds=59, milliseconds=999),
            sid="only-gap",
            cid="vid2",
            country="DE",
            asn=3320,
            br="8000",
            bl="1000",
            mtp="1500",
            tb="10000",
            bs="false",
            su="0",
        ),
    ]

    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, f"gap-cov-{gap_side}-{bucket_seconds}", covered_wires)
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            f"gap-raw-{gap_side}-{bucket_seconds}",
            gap_wires,
            emit_domains=("cmcd",),
            emit_request_agg=True,
        )
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=bucket_seconds, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        sqls = [sql for sql, _ in client.calls]
        assert any("cmcd_rollup:summary_and_dims" in sql for sql in sqls)
        assert any("cmcd_rollup:gap_probe" in sql for sql in sqls)
        assert any("cmcd_rollup:gap_summary" in sql for sql in sqls)
        assert any("cmcd_rollup:gap_dims" in sql for sql in sqls)
        assert not any("cmcd_rollup:gap_quantiles" in sql for sql in sqls)
        if bucket_seconds > 60:
            sum_sql = next(sql for sql in sqls if "cmcd_rollup:summary_and_dims" in sql)
            gap_sum_sql = next(sql for sql in sqls if "cmcd_rollup:gap_summary" in sql)
            assert "_bl_gap_m" in sum_sql and "_mtp_gap_m" in sum_sql
            assert "_bl_gap_m" in gap_sum_sql and "_mtp_gap_m" in gap_sum_sql
        assert "reason=partial_gap_stitched" in caplog.text

        CmcdAggregatesResponse.model_validate(roll_res)
        # Non-additive session count must count "shared-sid" once (3 total: shared-sid, only-cov, only-gap).
        assert roll_res["overview"]["active_sessions"] == 3
        assert roll_res["overview"] == raw_res["overview"]
        assert roll_res["bitrate_ts"] == raw_res["bitrate_ts"]
        assert roll_res["startup_ts"] == raw_res["startup_ts"]
        assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
        assert roll_res["sessions_ts"] == raw_res["sessions_ts"]
        assert roll_res["session_duration_dist"] == raw_res["session_duration_dist"]
        assert roll_res["top_content"] == raw_res["top_content"]
        assert roll_res["rebuffer_by_country"] == raw_res["rebuffer_by_country"]
        assert roll_res["rebuffer_by_asn"] == raw_res["rebuffer_by_asn"]
        assert roll_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
        assert len(roll_res["buffer_health_ts"]) == len(raw_res["buffer_health_ts"])
        for got_b, exp_b in zip(roll_res["buffer_health_ts"], raw_res["buffer_health_ts"], strict=True):
            assert got_b["bucket"] == exp_b["bucket"]
            assert got_b["starvation_rate"] == exp_b["starvation_rate"]
            _assert_close_or_eq(got_b["p50_buffer"], exp_b["p50_buffer"])
            _assert_close_or_eq(got_b["p95_buffer"], exp_b["p95_buffer"])
        for got_t, exp_t in zip(roll_res["throughput_ts"], raw_res["throughput_ts"], strict=True):
            assert got_t["bucket"] == exp_t["bucket"]
            _assert_close_or_eq(got_t["p50"], exp_t["p50"])
            _assert_close_or_eq(got_t["p95"], exp_t["p95"])
            _assert_close_or_eq(got_t["p99"], exp_t["p99"])


def test_cmcd_rollup_idle_uncovered_minute_and_missing_dim_only_stitch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    m0 = [_cmcd_wire(base + timedelta(seconds=5), sid="s1", br="1500", bl="2000", mtp="4000", bs="false")]
    m2 = [_cmcd_wire(base + timedelta(minutes=2, seconds=5), sid="s2", br="2500", bl="4000", mtp="6000", bs="true")]

    # 1. Idle uncovered minute (request_aggregates present, 0 raw CMCD events) -> all sections from rollups.
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "idle-m0", m0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "idle-m2", m2)
        _insert_request_agg_minutes(db, _SERVICE_ID, {base + timedelta(minutes=1): 12})
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert len(sqls) == 6
        assert any("cmcd_rollup:gap_probe" in sql for sql in sqls)
        assert not any("cmcd_rollup:gap_summary" in sql for sql in sqls)
        assert not any("cmcd_rollup:gap_dims" in sql for sql in sqls)
        assert any("cmcd_rollup:sessions_life_ts" in sql for sql in sqls)
        assert any("cmcd_rollup:session_breakdowns" in sql for sql in sqls)
        assert "reason=gap_empty_served_from_rollup" in caplog.text
        # Note: raw cmcd.py session_duration_dist omits HAVING duration > 0 (cmcd.py:1416-1417, 1475),
        # while cmcd_rollup always uses canonical duration > 0 (None when all sessions have duration == 0).
        assert roll_res["overview"] == {
            **raw_res["overview"],
            "median_throughput": roll_res["overview"]["median_throughput"],
        }
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])
        assert roll_res["object_type_dist"] == raw_res["object_type_dist"]

    # 2. Missing dims only -> summary & session tables stay 100% rollup, only dims stitch gap minute.
    m1 = [_cmcd_wire(base + timedelta(minutes=1, seconds=10), sid="s3", br="3500", bl="5000", mtp="7000", st="l")]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "mdim-m0", m0)
        _ingest_batch(
            db, tmp_path, _SERVICE_ID, "mdim-m1", m1, emit_domains=("cmcd", "cmcd_summary", "cmcd_session_minute")
        )
        _ingest_batch(db, tmp_path, _SERVICE_ID, "mdim-m2", m2)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert len(sqls) == 6
        assert any("cmcd_rollup:gap_dims" in sql for sql in sqls)
        assert not any("cmcd_rollup:gap_probe" in sql for sql in sqls)
        assert not any("cmcd_rollup:gap_summary" in sql for sql in sqls)
        assert any("cmcd_rollup:sessions_life_ts" in sql for sql in sqls)
        assert any("cmcd_rollup:session_breakdowns" in sql for sql in sqls)
        assert "reason=partial_gap_stitched" in caplog.text
        assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
        assert roll_res["overview"]["active_sessions"] == 3


def test_cmcd_rollup_gap_limits_fall_back_with_log_reason(caplog: pytest.LogCaptureFixture) -> None:
    import logging

    from backend.core.request_telemetry import HighScaleSections

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    end = base + timedelta(minutes=60)

    class _StubClient:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return self._rows

    def _call(cov_row: dict[str, Any]) -> dict[str, Any] | None:
        svc = make_ch_test_service(_StubClient([cov_row]), _SERVICE_ID, b"s" * 32)
        return hs_cmcd_rollup.try_cmcd_rollup_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60, top_n=10),
            base,
            end,
            {"overview"},
            cmcd_available=True,
            trace=HighScaleSections(_SERVICE_ID, "cmcd"),
            format_bucket_ts=hs_cmcd._format_bucket_ts,
            pad_fn=hs_cmcd._pad,
            round_fn=hs_cmcd._round,
            sessions_ts_fn=hs_cmcd._sessions_ts,
            asn_names_fn=hs_cmcd._asn_names,
            duration_buckets=hs_cmcd._DURATION_BUCKETS,
            bitrate_ladder_tiers=hs_cmcd._BITRATE_LADDER_TIERS,
            raw_gap_probe_fn=lambda _s: {"events": 0, "presence_bits": 0},
            raw_gap_summary_fn=lambda *_a: {},
            raw_gap_quantiles_fn=lambda *_a: [],
            raw_gap_dims_fn=lambda *_a: [],
            raw_non_additive_fn=lambda _s: {},
        )

    base_cov = {
        "s_unfenced": 0,
        "d_unfenced": 0,
        "m_unfenced": 0,
        "orphan_minutes": 0,
        "uncovered_minutes": 0,
        "bad_ver": 0,
        "missing_dim_minutes": 0,
        "missing_session_minutes": 0,
        "uncovered_buckets": [],
        "missing_dim_buckets": [],
        "missing_sess_buckets": [],
        "events": 100,
        "presence_bits": hs_cmcd_rollup.PRES_OT | hs_cmcd_rollup.PRES_BR,
    }

    # 1. Gap ratio > 50% (31 of 60 minutes) -> gap_limit_exceeded.
    high_ratio = [int((base + timedelta(minutes=i)).timestamp()) for i in range(31)]
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call({**base_cov, "uncovered_minutes": 31, "uncovered_buckets": high_ratio}) is None
    assert "reason=gap_limit_exceeded" in caplog.text
    assert "failed=['uncovered_minutes']" in caplog.text

    # 2a. Fragmented *empty* uncovered gap (> MAX_GAP_SPANS) stays on rollup path.
    fragmented = [int((base + timedelta(minutes=i * 2)).timestamp()) for i in range(17)]
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call({**base_cov, "uncovered_minutes": 17, "uncovered_buckets": fragmented}) is not None
    assert "reason=gap_empty_served_from_rollup" in caplog.text

    # 2b. Fragmented *non-empty* uncovered gap (> MAX_GAP_SPANS) -> gap_limit_exceeded.
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    svc_non_empty = make_ch_test_service(
        _StubClient([{**base_cov, "uncovered_minutes": 17, "uncovered_buckets": fragmented}]),
        _SERVICE_ID,
        b"s" * 32,
    )
    assert (
        hs_cmcd_rollup.try_cmcd_rollup_aggregates(
            svc_non_empty,
            CmcdRequest(bucket_seconds=60, top_n=10),
            base,
            end,
            {"overview"},
            cmcd_available=True,
            trace=HighScaleSections(_SERVICE_ID, "cmcd"),
            format_bucket_ts=hs_cmcd._format_bucket_ts,
            pad_fn=hs_cmcd._pad,
            round_fn=hs_cmcd._round,
            sessions_ts_fn=hs_cmcd._sessions_ts,
            asn_names_fn=hs_cmcd._asn_names,
            duration_buckets=hs_cmcd._DURATION_BUCKETS,
            bitrate_ladder_tiers=hs_cmcd._BITRATE_LADDER_TIERS,
            raw_gap_probe_fn=lambda _s: {
                "events": 17,
                "presence_bits": hs_cmcd_rollup.PRES_OT | hs_cmcd_rollup.PRES_BR,
                "non_empty_minutes": fragmented,
            },
            raw_gap_summary_fn=lambda *_a: {},
            raw_gap_quantiles_fn=lambda *_a: [],
            raw_gap_dims_fn=lambda *_a: [],
            raw_non_additive_fn=lambda _s: {},
        )
        is None
    )
    assert "reason=gap_limit_exceeded" in caplog.text

    # 2c. Fragmented missing_dim_minutes (> MAX_GAP_SPANS) -> gap_limit_exceeded.
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert _call({**base_cov, "missing_dim_minutes": 17, "missing_dim_buckets": fragmented}) is None
    assert "reason=gap_limit_exceeded" in caplog.text

    # 3. Combined disjoint uncovered + missing_dim exceeding 50% -> gap_limit_exceeded.
    unc_b = [int((base + timedelta(minutes=i)).timestamp()) for i in range(16)]
    dim_b = [int((base + timedelta(minutes=i)).timestamp()) for i in range(16, 32)]
    caplog.clear()
    hs_cmcd_rollup._visibility_cache.clear()
    assert (
        _call(
            {
                **base_cov,
                "uncovered_minutes": 16,
                "uncovered_buckets": unc_b,
                "missing_dim_minutes": 16,
                "missing_dim_buckets": dim_b,
            }
        )
        is None
    )
    assert "reason=gap_limit_exceeded" in caplog.text
    assert "gap_spans=" in caplog.text


def test_cmcd_rollup_full_coverage_never_touches_gap_queries(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    base = datetime(2026, 12, 26, 13, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    wires = [
        _cmcd_wire(base + timedelta(seconds=5), sid="f1"),
        _cmcd_wire(base + timedelta(minutes=1, seconds=5), sid="f2"),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "full-cov", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        res = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=60), base.isoformat(), end.isoformat(), _ALL_SECTIONS, False
        )
        sqls = [sql for sql, _ in client.calls]
        assert not any("gap_" in sql for sql in sqls)
        assert not any("cmcd_projection_facts" in sql for sql in sqls)
        assert res["overview"]["active_sessions"] == 2
        assert res["bitrate_ts"][0]["avg_bitrate"] == 2000.0
        assert res["bitrate_ts"][1]["avg_bitrate"] == 2000.0


def test_cmcd_rollup_serves_fenced_when_unfenced_rows_exist(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 26, 14, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    vis_wires = [
        _cmcd_wire(base + timedelta(seconds=5), sid="vis-1", cid="c-vis", br="2000", bl="3000", mtp="5000", bs="false"),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=5),
            sid="vis-2",
            cid="c-vis",
            br="3000",
            bl="4000",
            mtp="6000",
            bs="true",
        ),
    ]
    pend_wires = [
        _cmcd_wire(
            base + timedelta(seconds=20), sid="pend-1", cid="c-pend", br="9900", bl="9900", mtp="9900", bs="true"
        ),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=20),
            sid="pend-2",
            cid="c-pend",
            br="9900",
            bl="9900",
            mtp="9900",
            bs="true",
        ),
    ]
    ret_wires = [
        _cmcd_wire(base + timedelta(seconds=35), sid="ret-1", cid="c-ret", br="8800", bl="8800", mtp="8800", bs="true"),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=35),
            sid="ret-2",
            cid="c-ret",
            br="8800",
            bl="8800",
            mtp="8800",
            bs="true",
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "unf-vis", vis_wires)
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "unf-pend",
            pend_wires,
            emit_request_agg=False,
            pub_states={d: "pending" for d in _CMCD_DOMAINS},
        )
        ret_uuids = _ingest_batch(db, tmp_path, _SERVICE_ID, "unf-ret", ret_wires, emit_request_agg=False)
        for dom in _CMCD_DOMAINS:
            _insert_publication(db, _SERVICE_ID, dom, ret_uuids[dom], state="pending", manifest_version=2)

        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        for attempt in (1, 2):
            hs_cmcd._memo.cache.clear()
            client.calls.clear()
            caplog.clear()
            roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
            sqls = [sql for sql, _ in client.calls]
            assert not any("cmcd_projection_facts" in sql for sql in sqls), f"attempt {attempt} fell back to raw"
            cov_sql = next(sql for sql in sqls if "cmcd_rollup:coverage" in sql)
            assert "s_unfenced" in cov_sql and "d_unfenced" in cov_sql and "m_unfenced" in cov_sql
            assert "reason=unfenced_rows_fenced" in caplog.text
            assert "s_unfenced=" in caplog.text and "d_unfenced=" in caplog.text and "m_unfenced=" in caplog.text
            # Note: raw cmcd.py session_duration_dist omits HAVING duration > 0 (cmcd.py:1416-1417, 1475),
            # while cmcd_rollup always uses canonical duration > 0 (None when all sessions have duration == 0).
            assert roll_res["overview"] == {
                **raw_res["overview"],
                "median_throughput": roll_res["overview"]["median_throughput"],
            }
            _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])
            assert roll_res["top_content"] == raw_res["top_content"]
            assert [r["content_id"] for r in roll_res["top_content"]] == ["c-vis"]
            assert roll_res["bitrate_ts"] == raw_res["bitrate_ts"]
            assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
            assert roll_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
            assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
            assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
            assert roll_res["rebuffer_by_asn"] == raw_res["rebuffer_by_asn"]
            assert len(hs_cmcd_rollup._visibility_cache) == 0


def test_cmcd_rollup_unaligned_window_stitches_non_session_and_keeps_sessions_raw(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 25, 13, 0, tzinfo=UTC)
    start = base + timedelta(seconds=15, milliseconds=500)
    end = base + timedelta(minutes=3, seconds=45, milliseconds=250)
    wires = [
        # Outside window before start (must be excluded)
        _cmcd_wire(base + timedelta(seconds=10), sid="s-pre", cid="c-pre", br="9000", bl="9000", mtp="9000"),
        # Leading edge inside [start, base+1m)
        _cmcd_wire(
            base + timedelta(seconds=15, milliseconds=500),
            sid="s-span",
            cid="c-1",
            br="2000",
            bl="1000",
            mtp="4000",
            bs="false",
        ),
        # Interior minutes [base+1m, base+3m)
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=20),
            sid="s-span",
            cid="c-1",
            br="4000",
            bl="3000",
            mtp="8000",
            bs="true",
        ),
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=20),
            sid="s-int",
            cid="c-2",
            br="1000",
            bl="2000",
            mtp="6000",
            bs="false",
        ),
        # Trailing edge inside [base+3m, end)
        _cmcd_wire(
            base + timedelta(minutes=3, seconds=45),
            sid="s-span",
            cid="c-1",
            br="6000",
            bl="5000",
            mtp="10000",
            bs="false",
        ),
        # Outside window after end (must be excluded)
        _cmcd_wire(
            base + timedelta(minutes=3, seconds=46), sid="s-post", cid="c-post", br="9999", bl="9999", mtp="9999"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "unaligned-1", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert any(CMCD_SUMMARY_TABLE in sql for sql in sqls)
        assert any(CMCD_DIMS_TABLE in sql for sql in sqls)
        assert any(CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:sessions_life_ts" in sql for sql in sqls)
        assert any(CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:session_breakdowns" in sql for sql in sqls)
        assert not any("/* cmcd:timeseries */" in sql or "/* cmcd:sessions_and_breakdowns */" in sql for sql in sqls)
        assert any("13:00:15.500" in sql and "13:03:45.250" in sql for sql in sqls)
        assert roll_res["bitrate_ts"] == raw_res["bitrate_ts"]
        assert roll_res["startup_ts"] == raw_res["startup_ts"]
        assert roll_res["object_type_dist"] == raw_res["object_type_dist"]
        assert roll_res["sessions_ts"] == raw_res["sessions_ts"]
        assert roll_res["session_duration_dist"] == raw_res["session_duration_dist"]
        assert roll_res["top_content"] == raw_res["top_content"]
        assert len(roll_res["rebuffer_by_country"]) == len(raw_res["rebuffer_by_country"])
        for got, exp in zip(roll_res["rebuffer_by_country"], raw_res["rebuffer_by_country"], strict=True):
            assert got["country"] == exp["country"]
            assert got["rebuffer_rate"] == exp["rebuffer_rate"]
            assert got["session_count"] == exp["session_count"]
            _assert_close_or_eq(got["median_throughput"], exp["median_throughput"])
        assert roll_res["rebuffer_by_asn"] == raw_res["rebuffer_by_asn"]
        assert roll_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
        assert roll_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert roll_res["stream_type_dist"] == raw_res["stream_type_dist"]
        assert roll_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 2
        assert roll_res["overview"]["rebuffer_rate"] == raw_res["overview"]["rebuffer_rate"]
        assert roll_res["overview"]["avg_bitrate"] == raw_res["overview"]["avg_bitrate"]
        assert roll_res["overview"]["avg_buffer_length"] == raw_res["overview"]["avg_buffer_length"]
        assert roll_res["overview"]["peak_viewers"] == raw_res["overview"]["peak_viewers"]
        assert roll_res["overview"]["avg_session_duration"] == raw_res["overview"]["avg_session_duration"]
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])

        # Session-only request on unaligned window stitches rollup interior + raw edge spans.
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        sess_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), {"sessions_ts"}, False)
        sess_sqls = [sql for sql, _ in client.calls]
        assert any(CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:sessions_life_ts" in sql for sql in sess_sqls)
        assert not any("/* cmcd:timeseries */" in sql or "/* cmcd:sessions */" in sql for sql in sess_sqls)
        assert sess_res["sessions_ts"] == raw_res["sessions_ts"]


def test_cmcd_rollup_span_pred_preserves_milliseconds() -> None:
    lo = datetime(2026, 12, 25, 13, 0, 15, 500_000, tzinfo=UTC)
    hi = datetime(2026, 12, 25, 13, 0, 15, 750_000, tzinfo=UTC)
    pred = hs_cmcd_rollup._span_pred_sql("event_timestamp", ((lo, hi),), dt64=True)
    assert "2026-12-25 13:00:15.500" in pred
    assert "2026-12-25 13:00:15.750" in pred
    assert hs_cmcd_rollup._span_bucket_ranges(((lo, hi),), 60, lo, hi) == ((lo, hi),)


@pytest.mark.parametrize("has_video_filter", [True, False])
def test_session_breakdowns_fused_single_scan_parity_vs_union_all(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, has_video_filter: bool
) -> None:
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
    base = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
    end = base + timedelta(minutes=3)
    wires = [
        _cmcd_wire(
            base + timedelta(seconds=5),
            sid="s1",
            cid="c1",
            asn=64501,
            country="US",
            sf="d",
            st="v",
            ot="v" if has_video_filter else "",
            br="2000",
            bl="5000",
            mtp="8000",
            bs="true",
        ),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=5),
            sid="s1",
            cid="c1",
            asn=64502,
            country="CA",
            sf="h",
            st="l",
            ot="a" if has_video_filter else "",
            br="4000",
            bl="3000",
            mtp="6000",
            bs="false",
        ),
        _cmcd_wire(
            base + timedelta(seconds=10),
            sid="s2",
            cid="c2",
            asn=64501,
            country="US",
            sf="d",
            st="v",
            ot="v" if has_video_filter else "",
            br="3000",
            bl="7000",
            mtp="10000",
            bs="false",
        ),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=10),
            sid="s2",
            cid="c3",
            asn=64503,
            country="DE",
            sf="s",
            st="v",
            ot="v" if has_video_filter else "",
            br="1500",
            bl="2000",
            mtp="4000",
            bs="false",
        ),
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=5),
            sid="s3",
            cid="",
            asn=0,
            country="",
            sf="o",
            st="l",
            ot="v" if has_video_filter else "",
            br="1000",
            bl="1000",
            mtp="2000",
            bs="false",
        ),
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=15),
            sid="s4",
            cid="c1",
            asn=64501,
            country="US",
            sf="d",
            st="v",
            ot="v" if has_video_filter else "",
            br="2500",
            bl="4000",
            mtp="9000",
            bs="false",
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-fused-sb", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=2)
        sections = {
            "top_content",
            "rebuffer_by_asn",
            "rebuffer_by_country",
            "streaming_format_dist",
            "stream_type_dist",
        }
        got = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), sections, False)
        bd_calls = [(sql, p) for sql, p in client.calls if "cmcd_rollup:session_breakdowns:" in sql]
        assert len(bd_calls) == 2
        bd_params = bd_calls[0][1]
        for sql, _ in bd_calls:
            assert "ARRAY JOIN" not in sql
        country_sql = next(sql for sql, _ in bd_calls if "session_breakdowns:rebuffer_by_country" in sql)
        scalar_sql = next(sql for sql, _ in bd_calls if "session_breakdowns:scalar" in sql)
        assert "WITH top_c AS (" not in country_sql
        assert "country IN (SELECT country FROM top_c)" not in country_sql
        assert country_sql.count(f"FROM {CMCD_SESSION_MINUTE_TABLE}") == 1
        assert "mtp_hist" not in scalar_sql
        assert "uniqExact" not in scalar_sql
        assert "GROUP BY GROUPING SETS ((cid, sid_h), (asn, sid_h), (sf, sid_h), (st, sid_h))" in scalar_sql
        assert "if(g_asn = 0, asn, toUInt32(0)) AS k_ord" in scalar_sql
        assert (
            "row_number() OVER (PARTITION BY out_kind ORDER BY session_count DESC, out_k_ord ASC, out_k ASC)"
            in scalar_sql
        )

        # Compare directly against the legacy 3-branch UNION ALL query in chDB.
        if has_video_filter:
            br_s, br_c, br_a = "br_sum_v", "br_cnt_v", "avg_br"
            bl_s, bl_c, bl_a = "bl_sum_v", "bl_cnt_v", "avg_bl"
            mtp_c, mtp_a, req_a = "mtp_hist_v", "median_mtp", "mtp_reqs"
        else:
            br_s, br_c, br_a = "br_sum_all", "br_cnt_all", "avg_br_all"
            bl_s, bl_c, bl_a = "bl_sum_all", "bl_cnt_all", "avg_bl_all"
            mtp_c, mtp_a, req_a = "mtp_hist_all", "median_mtp_all", "mtp_reqs_all"
        where = hs_cmcd_rollup._rollup_where("cmcd_session_minute")
        null_f = "CAST(NULL, 'Nullable(Float64)')"
        g_bs = hs_cmcd_rollup._cmcd_gated_col("bs_true_cnt")
        g_brs = hs_cmcd_rollup._cmcd_gated_col(br_s, is_float=True)
        g_brc = hs_cmcd_rollup._cmcd_gated_col(br_c)
        g_bls = hs_cmcd_rollup._cmcd_gated_col(bl_s, is_float=True)
        g_blc = hs_cmcd_rollup._cmcd_gated_col(bl_c)
        g_mh = hs_cmcd_rollup._cmcd_gated_hist(mtp_c)
        params = dict(bd_params)
        ref_sql = (
            f"SELECT kind, k, session_count, rebuffer_rate, {br_a}, {bl_a}, {mtp_a} FROM ("
            "SELECT 'content' AS kind, cid AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"toNullable(sum({br_s}) / nullIf(sum({br_c}), 0)) AS {br_a}, "
            f"toNullable(sum({bl_s}) / nullIf(sum({bl_c}), 0)) AS {bl_a}, {null_f} AS {mtp_a} "
            f"FROM (SELECT cid, sid_h, max({g_bs}) > 0 AS had_reb, sum({g_brs}) AS {br_s}, sum({g_brc}) AS {br_c}, "
            f"sum({g_bls}) AS {bl_s}, sum({g_blc}) AS {bl_c} FROM {CMCD_SESSION_MINUTE_TABLE} "
            f"WHERE {where} AND cid != '' GROUP BY cid, sid_h) GROUP BY cid ORDER BY session_count DESC, k ASC LIMIT {{top_n:UInt32}}) "
            "UNION ALL "
            f"SELECT kind, k, session_count, rebuffer_rate, {br_a}, {bl_a}, {mtp_a} FROM ("
            "SELECT 'asn' AS kind, toString(asn) AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"toNullable(sum({br_s}) / nullIf(sum({br_c}), 0)) AS {br_a}, "
            f"toNullable(sum({bl_s}) / nullIf(sum({bl_c}), 0)) AS {bl_a}, {null_f} AS {mtp_a} "
            f"FROM (SELECT asn, sid_h, max({g_bs}) > 0 AS had_reb, sum({g_brs}) AS {br_s}, sum({g_brc}) AS {br_c}, "
            f"sum({g_bls}) AS {bl_s}, sum({g_blc}) AS {bl_c} FROM {CMCD_SESSION_MINUTE_TABLE} "
            f"WHERE {where} AND asn > 0 GROUP BY asn, sid_h) GROUP BY asn ORDER BY session_count DESC, k ASC LIMIT {{top_n:UInt32}}) "
            "UNION ALL "
            f"SELECT kind, k, session_count, rebuffer_rate, {br_a}, {bl_a}, {mtp_a} FROM ("
            "SELECT 'country' AS kind, country AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"{null_f} AS {br_a}, {null_f} AS {bl_a}, "
            f"toNullable(sumIf({mtp_a} * {req_a}, {req_a} > 0 AND isFinite({mtp_a})) / "
            f"nullIf(sumIf({req_a}, {req_a} > 0 AND isFinite({mtp_a})), 0)) AS {mtp_a} "
            f"FROM (SELECT country, sid_h, had_reb, {hs_cmcd_rollup._exact_hist_median_sql('_mh')} AS {mtp_a}, "
            f"arraySum(mapValues(_mh)) AS {req_a} FROM (SELECT country, sid_h, max({g_bs}) > 0 AS had_reb, "
            f"sumMap({g_mh}) AS _mh FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {where} AND country != '' "
            "GROUP BY country, sid_h)) GROUP BY country ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}) "
            "UNION ALL "
            f"SELECT 'sf' AS kind, sf AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
            f"{null_f}, {null_f}, {null_f}, {null_f} FROM {CMCD_SESSION_MINUTE_TABLE} "
            f"WHERE {where} AND sf != '' GROUP BY sf "
            "UNION ALL "
            f"SELECT 'st' AS kind, st AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
            f"{null_f}, {null_f}, {null_f}, {null_f} FROM {CMCD_SESSION_MINUTE_TABLE} "
            f"WHERE {where} AND st != '' GROUP BY st"
        )
        got_rows = [row for sql, _ in bd_calls for row in client.execute(sql, params)]
        ref_rows = client.execute(ref_sql, params)

        def _norm(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
            return sorted(
                (r["kind"], r["k"], int(r["session_count"]), r["rebuffer_rate"], r[br_a], r[bl_a], r[mtp_a])
                for r in rows
            )

        assert _norm(got_rows) == _norm(ref_rows)
        # sf has 4 distinct values ('d','h','s','o') and must not be truncated by top_n=2.
        assert {r["streaming_format"] for r in got["streaming_format_dist"]} == {"d", "h", "s", "o"}
        assert len(got["top_content"]) == 2
        assert len(got["rebuffer_by_country"]) == 2
        assert len(got["rebuffer_by_asn"]) == 2


def test_fetch_raw_gap_dims_grouping_sets_parity(tmp_path: Path) -> None:
    base = datetime(2026, 12, 28, 11, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    wires = [
        _cmcd_wire(base + timedelta(seconds=5), sid="g1", ot="v", st="v", br="500", bs="true"),
        _cmcd_wire(base + timedelta(seconds=10), sid="g1", ot="v", st="v", br="1500", bs="false"),
        _cmcd_wire(base + timedelta(seconds=15), sid="g2", ot="a", st="l", br="4000", bs="false"),
        _cmcd_wire(base + timedelta(seconds=20), sid="g3", ot="", st="v", br="8000", bs="true"),
        _cmcd_wire(base + timedelta(seconds=25), sid="g4", ot="", st="", br="12000", bs="false"),
        _cmcd_wire(base + timedelta(seconds=30), sid="g5", ot="v", st="l", br="0", bs="false"),
        _cmcd_wire(base + timedelta(seconds=35), sid="g6", ot="v", st="v", br="", bs="false"),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "m-gap-dims", wires, emit_domains=("cmcd",))
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60)
        got_all = hs_cmcd._fetch_raw_gap_dims(
            svc, req, ((base, end),), live_ch=False, dim_names=["'ot'", "'st'", "'ladder'"]
        )
        all_sql = client.calls[-1][0]
        assert "GROUP BY GROUPING SETS" in all_sql
        assert "UNION ALL" not in all_sql
        assert "_gap_ev" not in all_sql

        # Reference: query each dimension individually and union.
        ref_all: list[dict[str, Any]] = []
        for dim in ("'ot'", "'st'", "'ladder'"):
            ref_all.extend(hs_cmcd._fetch_raw_gap_dims(svc, req, ((base, end),), live_ch=False, dim_names=[dim]))

        def _row_key(r: dict[str, Any]) -> tuple[Any, ...]:
            return (
                r["dimension"],
                r["value"],
                float(r["request_count"]),
                float(r["bs_true_cnt"]),
                float(r["br_sum"]),
                float(r["br_cnt"]),
            )

        assert sorted(_row_key(r) for r in got_all) == sorted(_row_key(r) for r in ref_all)
        assert {r["dimension"] for r in got_all} == {"ot", "st", "ladder"}
        for r in got_all:
            for num_col in ("request_count", "bs_true_cnt", "br_sum", "br_cnt"):
                assert isinstance(r[num_col], (int, float)) and not isinstance(r[num_col], bool)
        all_params = client.calls[-4][1]
        meta_types = {
            col["name"]: col["type"]
            for col in json.loads(str(db.query(_substitute_params(all_sql, all_params), "JSON")))["meta"]
        }
        assert meta_types == {
            "dimension": "String",
            "value": "String",
            "request_count": "Float64",
            "bs_true_cnt": "Float64",
            "br_sum": "Float64",
            "br_cnt": "Float64",
        }


def _rewrite_batch_semantic_version(db: Any, uuids: dict[str, str], target_ver: int) -> None:
    for dom, tbl in (
        ("cmcd_summary", CMCD_SUMMARY_TABLE),
        ("cmcd_dims", CMCD_DIMS_TABLE),
        ("cmcd_session_minute", CMCD_SESSION_MINUTE_TABLE),
    ):
        cols_row = json.loads(str(db.query(f"DESCRIBE TABLE {tbl}", "JSON")))["data"]
        col_names = [c["name"] for c in cols_row]
        col_types = {c["name"]: c["type"] for c in cols_row}
        sel_exprs: list[str] = []
        for c in col_names:
            if c == "semantic_version":
                sel_exprs.append(f"toUInt8({target_ver})")
            elif c.startswith("w_"):
                base_col = c[2:]
                if target_ver == 1:
                    sel_exprs.append("CAST(map(), 'Map(UInt16, Float64)')" if "hist" in c else "0.0")
                elif "hist" in c:
                    sel_exprs.append(f"if(semantic_version >= 2, {c}, CAST({base_col}, 'Map(UInt16, Float64)'))")
                else:
                    src = base_col if "Float64" in col_types[base_col] else f"toFloat64({base_col})"
                    sel_exprs.append(f"if(semantic_version >= 2, {c}, {src})")
            else:
                sel_exprs.append(c)
        stage = f"_stage_v{target_ver}_{uuid4().hex[:8]}"
        db.query(f"CREATE TABLE {stage} AS {tbl}")
        try:
            db.query(
                f"INSERT INTO {stage} ({', '.join(col_names)}) "
                f"SELECT {', '.join(sel_exprs)} FROM {tbl} "
                f"WHERE batch_id = '{uuids[dom]}'"
            )
            db.query(f"ALTER TABLE {tbl} DELETE WHERE batch_id = '{uuids[dom]}' SETTINGS mutations_sync=1")
            db.query(f"INSERT INTO {tbl} ({', '.join(col_names)}) SELECT {', '.join(col_names)} FROM {stage}")
        finally:
            db.query(f"DROP TABLE IF EXISTS {stage}")


def test_cmcd_rollup_mixed_v1_v2_keeps_gated_expressions_and_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    v1_wires = [
        _cmcd_wire(
            base + timedelta(seconds=5),
            sid="s-v1",
            cid="c1",
            country="US",
            asn=64501,
            sf="h",
            st="v",
            ot="v",
            br="2000",
            bl="3000",
            mtp="4000",
            bs="true",
        )
    ]
    v2_wires = [
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=5),
            sid="s-v2",
            cid="c1",
            country="US",
            asn=64501,
            sf="h",
            st="v",
            ot="v",
            br="4000",
            bl="5000",
            mtp="8000",
            bs="false",
        )
    ]
    with _isolated_chdb() as (db, _):
        v1_uuids = _ingest_batch(db, tmp_path, _SERVICE_ID, "mix-v1", v1_wires)
        v2_uuids = _ingest_batch(db, tmp_path, _SERVICE_ID, "mix-v2", v2_wires)
        _rewrite_batch_semantic_version(db, v1_uuids, 1)
        _rewrite_batch_semantic_version(db, v2_uuids, 2)

        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        hs_cmcd_rollup._session_hourly_plan_cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        country_sql = next(sql for sql, _ in client.calls if "session_breakdowns:rebuffer_by_country" in sql)
        assert (
            f"if(semantic_version >= {hs_cmcd_rollup.CMCD_ROLLUP_SEMANTIC_VERSION}, "
            "w_mtp_hist_v, CAST(mtp_hist_v, 'Map(UInt16, Float64)')) AS _mh" in country_sql
        )
        assert roll_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 2
        assert roll_res["overview"]["avg_bitrate"] == raw_res["overview"]["avg_bitrate"]
        assert roll_res["overview"]["avg_buffer_length"] == raw_res["overview"]["avg_buffer_length"]
        assert roll_res["overview"]["rebuffer_rate"] == raw_res["overview"]["rebuffer_rate"]
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])

        # Promote both batches to v2 and confirm zero semantic_version gates or hist CASTs.
        _rewrite_batch_semantic_version(db, v1_uuids, 2)
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        hs_cmcd_rollup._session_hourly_plan_cache.clear()
        client.calls.clear()
        v2_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        summary_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:summary_and_dims" in sql)
        life_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:sessions_life_ts" in sql)
        bd_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:session_breakdowns:" in sql]
        assert len(bd_sqls) == 2
        for sql in (summary_sql, life_sql, *bd_sqls):
            assert "if(semantic_version >=" not in sql
            assert "CAST(mtp_hist" not in sql
        v2_country_sql = next(sql for sql in bd_sqls if "session_breakdowns:rebuffer_by_country" in sql)
        assert "w_mtp_hist_v AS _mh" in v2_country_sql
        assert v2_res["overview"] == roll_res["overview"]
        assert v2_res["rebuffer_by_country"] == roll_res["rebuffer_by_country"]


def test_rolling_partial_hour_window_hits_sealed_core_minute_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from backend.high_scale import cmcd_session_hourly_rollup as csh

    h0 = datetime(2026, 12, 29, 14, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    win_start = h0 + timedelta(minutes=15)
    win_end = h1 + timedelta(minutes=15)
    wires_h0 = [
        _cmcd_wire(h0 + timedelta(minutes=5), sid="s-drop", cid="c-drop", br="1000", bl="1000", mtp="2000"),
        _cmcd_wire(
            h0 + timedelta(minutes=20),
            sid="s1",
            cid="c1",
            country="US",
            asn=64501,
            br="2000",
            bl="3000",
            mtp="5000",
            bs="true",
        ),
    ]
    wires_h1 = [
        _cmcd_wire(
            h1 + timedelta(minutes=5),
            sid="s1",
            cid="c1",
            country="US",
            asn=64501,
            br="4000",
            bl="5000",
            mtp="9000",
            bs="false",
        ),
        _cmcd_wire(
            h1 + timedelta(minutes=10),
            sid="s2",
            cid="c2",
            country="DE",
            asn=64502,
            br="3000",
            bl="4000",
            mtp="7000",
            bs="false",
        ),
    ]

    class _WritableChdbClient(_ChdbClient):
        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            if not rows:
                return
            meta = json.loads(str(self._db.query(f"DESCRIBE TABLE {table}", "JSON")))["data"]
            type_by_col = {c["name"]: c["type"] for c in meta}
            vals_sql = ", ".join(
                "(" + ", ".join(_ch_literal(v, type_by_col[col]) for col, v in zip(columns, row, strict=True)) + ")"
                for row in rows
            )
            self._db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {vals_sql}")

    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "rh-h0", wires_h0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "rh-h1", wires_h1)
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=h2).status == "rebuilt"

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, win_start.isoformat(), win_end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        hs_cmcd_rollup._session_hourly_plan_cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, win_start.isoformat(), win_end.isoformat(), _ALL_SECTIONS, False)

        plan = hs_cmcd_rollup._resolve_cmcd_session_hourly_plan(client, _SERVICE_ID, win_start, win_end)
        assert plan is not None
        assert len(plan.core_clean_pairs) == 1
        assert plan.clean_pairs == ()

        life_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:sessions_life_ts" in sql)
        content_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:top_content" in sql)
        sdim_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:session_dims" in sql)
        country_sql = next(sql for sql, _ in client.calls if "cmcd_rollup:rebuffer_by_country" in sql)
        for sql in (life_sql, content_sql, sdim_sql):
            assert csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in sql
        assert csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE not in country_sql
        assert roll_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 2
        assert {r["content_id"] for r in roll_res["top_content"]} == {"c1", "c2"}
        assert roll_res["overview"]["rebuffer_rate"] == raw_res["overview"]["rebuffer_rate"]
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])


def test_r80_cmcd_two_scan_explain_single_read_and_asn_numeric_tiebreak(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from backend.high_scale import cmcd_session_hourly_rollup as csh

    h0 = datetime(2026, 12, 30, 8, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    wires = [
        _cmcd_wire(
            h0 + timedelta(minutes=5),
            sid="s-a",
            cid="c1",
            country="US",
            asn=64501,
            sf="d",
            st="v",
            ot="v",
            br="2000",
            bl="3000",
            mtp="5000",
            bs="true",
        ),
        _cmcd_wire(
            h0 + timedelta(minutes=10),
            sid="s-b",
            cid="c1",
            country="US",
            asn=64501,
            sf="h",
            st="v",
            ot="v",
            br="3000",
            bl="4000",
            mtp="7000",
            bs="false",
        ),
        # Tie on session_count=1 between asn=9 and asn=10; numeric order must pick 9 over '10'.
        _cmcd_wire(
            h0 + timedelta(minutes=15),
            sid="s-c",
            cid="c2",
            country="CA",
            asn=10,
            sf="s",
            st="l",
            ot="v",
            br="4000",
            bl="5000",
            mtp="9000",
            bs="false",
        ),
        _cmcd_wire(
            h0 + timedelta(minutes=20),
            sid="s-d",
            cid="c3",
            country="DE",
            asn=9,
            sf="d",
            st="v",
            ot="v",
            br="1500",
            bl="2000",
            mtp="4000",
            bs="true",
        ),
        # Row with empty dims must still count in sessions_life_ts.
        _cmcd_wire(
            h0 + timedelta(minutes=25),
            sid="s-e",
            cid="",
            country="",
            asn=0,
            sf="",
            st="",
            ot="v",
            br="1000",
            bl="1000",
            mtp="3000",
            bs="false",
        ),
    ]

    class _WritableChdbClient(_ChdbClient):
        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            if not rows:
                return
            meta = json.loads(str(self._db.query(f"DESCRIBE TABLE {table}", "JSON")))["data"]
            type_by_col = {c["name"]: c["type"] for c in meta}
            vals_sql = ", ".join(
                "(" + ", ".join(_ch_literal(v, type_by_col[col]) for col, v in zip(columns, row, strict=True)) + ")"
                for row in rows
            )
            self._db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {vals_sql}")

    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "r80-h0", wires)
        client = _WritableChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=2)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h1.isoformat(), _ALL_SECTIONS, False)
        raw_asn_full = hs_cmcd.cmcd_aggregates(
            svc, CmcdRequest(bucket_seconds=300, top_n=10), h0.isoformat(), h1.isoformat(), {"rebuffer_by_asn"}, False
        )["rebuffer_by_asn"]

        # Unsealed path: 2 scans on cmcd_session_minute, each ReadFromMergeTree=1, numeric asn tie-break.
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        hs_cmcd_rollup._session_hourly_plan_cache.clear()
        client.calls.clear()
        unsealed_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h1.isoformat(), _ALL_SECTIONS, False)

        unsealed_sess_calls = [
            (sql, p)
            for sql, p in client.calls
            if CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:coverage" not in sql
        ]
        assert len(unsealed_sess_calls) == 2
        for sql, p in unsealed_sess_calls:
            plan = str(db.query(f"EXPLAIN actions=0 {_substitute_params(sql, p)}"))
            assert len(re.findall(rf"ReadFromMergeTree \([^)]+\.{CMCD_SESSION_MINUTE_TABLE}\)", plan)) == 1, plan
            assert plan.count("ReadFromMergeTree") == 1, plan
        assert [r["asn"] for r in unsealed_res["rebuffer_by_asn"]] == [64501, 9]
        # Raw cmcd.py orders LIMIT ties by string k ('10' < '9'); compare against raw_asn_full sorted numerically.
        assert unsealed_res["rebuffer_by_asn"] == raw_asn_full[:2]
        assert unsealed_res["top_content"] == raw_res["top_content"]
        assert unsealed_res["sessions_ts"] == raw_res["sessions_ts"]
        assert unsealed_res["session_duration_dist"] == raw_res["session_duration_dist"]
        assert unsealed_res["streaming_format_dist"] == raw_res["streaming_format_dist"]
        assert unsealed_res["stream_type_dist"] == raw_res["stream_type_dist"]
        assert unsealed_res["bitrate_ladder"] == raw_res["bitrate_ladder"]
        assert unsealed_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 5

        # Sealed split-table path: sessions_life_ts and rebuffer_by_country each ReadFromMergeTree=1.
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=h2).status == "rebuilt"
        hs_cmcd._memo.cache.clear()
        hs_cmcd_rollup._visibility_cache.clear()
        hs_cmcd_rollup._session_hourly_plan_cache.clear()
        client.calls.clear()
        sealed_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h1.isoformat(), _ALL_SECTIONS, False)

        life_call = next((sql, p) for sql, p in client.calls if "cmcd_rollup:sessions_life_ts" in sql)
        country_call = next((sql, p) for sql, p in client.calls if "cmcd_rollup:rebuffer_by_country" in sql)
        assert "WITH bkt_sid AS (" not in life_call[0]
        assert "GROUP BY GROUPING SETS ((bucket_ts, sid_h), (sid_h))" in life_call[0]
        assert "WITH top_c AS (" not in country_call[0]
        assert csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE in country_call[0]
        life_plan = str(db.query(f"EXPLAIN actions=0 {_substitute_params(*life_call)}"))
        country_plan = str(db.query(f"EXPLAIN actions=0 {_substitute_params(*country_call)}"))
        assert (
            len(re.findall(rf"ReadFromMergeTree \([^)]+\.{csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE}\)", life_plan)) == 1
        ), life_plan
        assert life_plan.count("ReadFromMergeTree") == 1, life_plan
        assert (
            len(re.findall(rf"ReadFromMergeTree \([^)]+\.{csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE}\)", country_plan))
            == 1
        ), country_plan
        assert country_plan.count("ReadFromMergeTree") == 1, country_plan
        assert [r["asn"] for r in sealed_res["rebuffer_by_asn"]] == [64501, 9]
        assert sealed_res["rebuffer_by_asn"] == raw_asn_full[:2]
        assert sealed_res["sessions_ts"] == raw_res["sessions_ts"]
        assert sealed_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 5
