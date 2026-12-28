"""Unit and chDB parity tests for ``value_minute_summary`` rollup reads."""

from __future__ import annotations

import json
import math
import re
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import zstandard as zstd

from backend.core.cache_state import classify as classify_cache_state
from backend.core.clickhouse.constants import VALUE_SUMMARY_TABLE, value_rollup_read_enabled
from backend.core.clickhouse.params import _date_value
from backend.high_scale import _common
from backend.high_scale import performance as hs_perf
from backend.high_scale._native import (
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields, prepare_schema_sql
from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS
from backend.high_scale.performance import value_summary
from backend.high_scale.value_rollup import (
    MAX_GAP_MINUTES,
    MAX_GAP_SPANS,
    VALUE_SUMMARY_SEMANTIC_VERSION,
    hist_percentiles_ms,
    hist_slot_midpoint_us,
    log_hist_slot_u16,
    merge_elapsed_hist,
    query_value_rollup_buckets,
    split_minute_window,
)
from backend.models.analytics import ValueSummaryRequest

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_PARAM_RE = re.compile(r"\{([a-zA-Z0-9_]+):[^}]+\}")
_SVC = "svc-value-rollup"
_ALL_VALUE_NO_IO = {"overview", "caching", "security", "bots", "performance", "network"}
_INFO_WAF_EXACT = frozenset(
    {
        "bot-analysis",
        "datacenter",
        "site-flagged-ip",
        "tor-exit",
        "corporate-proxy",
        "residential-proxy",
        "public-proxy",
        "vpn",
        "verified-bot",
        "suspected-bot",
        "suspected-bad-bot",
    }
)
_INFO_WAF_PREFIX_RE = re.compile(r"^(verified-bot|suspected-(bad-)?bot|site)\.[a-z0-9_.-]+$")


def _clear_perf_memo() -> None:
    hs_perf._perf_memo.cache.clear()
    hs_perf._perf_memo._telemetry_cache.clear()


def _sql_lit(val: Any) -> str:
    if isinstance(val, datetime):
        return f"toDateTime64('{_date_value(val)}', 3, 'UTC')"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _bind_sql(sql: str, params: dict[str, Any]) -> str:
    return _PARAM_RE.sub(lambda m: _sql_lit(params[m.group(1)]), sql)


class _ChdbRealClient:
    def __init__(self, sess: Any) -> None:
        self.sess = sess
        self.calls: list[str] = []
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        bound = _bind_sql(sql, dict(params or {}))
        raw = str(self.sess.query(bound, "JSONEachRow")).splitlines()
        return [json.loads(line) for line in raw if line.strip()]


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r45_val_rd_{uuid4().hex[:12]}"
    with chdb_session.Session() as sess:
        sess.query("SET session_timezone='UTC'")
        sess.query(f"CREATE DATABASE {db_name}")
        sess.query(f"USE {db_name}")
        for fname in ("publication_schema.sql", "request_schema.sql", "value_schema.sql"):
            ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
            for raw_stmt in ddl.split(";"):
                lines = [line for line in raw_stmt.splitlines() if not line.lstrip().startswith("--")]
                stmt = "\n".join(lines).strip()
                if stmt:
                    sess.query(stmt)
        try:
            yield sess
        finally:
            sess.query(f"DROP DATABASE IF EXISTS {db_name}")


def _make_service(client: Any, service_id: str = _SVC) -> SimpleNamespace:
    empty_wm = SimpleNamespace(coverage_start=None, coverage_end=None, last_visible_event_id=None)
    return SimpleNamespace(
        service_id=service_id,
        client=client,
        watermark=lambda: empty_wm,
        watermark_for=lambda domain="request": empty_wm,
    )


def _insert_publication(
    sess: Any,
    batch_id: str,
    domain: str,
    *,
    state: str = "visible",
    version: int = 1,
    updated_at: str | None = None,
) -> None:
    ts_sql = f"toDateTime64('{updated_at}', 3, 'UTC')" if updated_at else "now64(3)"
    sess.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{batch_id}', '{_SVC}', '{domain}', '1', 'dg', 1, 1, 1, '{state}', {version}, {ts_sql})"
    )


def _ch_str(val: Any) -> str:
    return "'" + str(val).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _insert_request_facts(sess: Any, batch_id: str, events: list[dict[str, Any]], *, state: str = "visible") -> None:
    lines: list[str] = []
    for idx, ev in enumerate(events):
        ts = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00")).astimezone(UTC)
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        cf = _extract_custom_fields(ev)
        if ev.get("_bot_name"):
            cf["_bot_name"] = str(ev["_bot_name"])
        lines.append(
            json.dumps(
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": ts_str,
                    "ingest_timestamp": ts_str,
                    "source_object_key": "src.log",
                    "source_object_version": "v1",
                    "line_ordinal": idx,
                    "transform_version": "v1",
                    "capture_v1": 0,
                    "country": str(ev.get("country") or ""),
                    "client_ip": str(ev.get("client_ip") or ""),
                    "url": str(ev.get("url") or ""),
                    "batch_id": batch_id,
                    "publication_state": state,
                    "custom_fields": {str(k): str(v) for k, v in sorted(cf.items())},
                }
            )
        )
    sess.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(lines))


def _insert_status_aggregates(
    sess: Any, batch_id: str, events: list[dict[str, Any]], *, state: str = "visible"
) -> None:
    counts: dict[tuple[str, str], int] = {}
    for ev in events:
        status = str(ev.get("status") or "").strip()
        if not status:
            continue
        ts = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00")).astimezone(UTC)
        bkt = ts.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        counts[(bkt, status)] = counts.get((bkt, status), 0) + 1
    if not counts:
        return
    vals = [
        f"('{_SVC}', toDateTime('{bkt}', 'UTC'), 'status', {_ch_str(status)}, {cnt}, '{batch_id}', '{state}')"
        for (bkt, status), cnt in sorted(counts.items())
    ]
    sess.query(
        "INSERT INTO request_aggregates "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) "
        "VALUES " + ", ".join(vals)
    )


def _has_attack_waf_sig(waf_sig: str) -> bool:
    for raw in waf_sig.split(","):
        tok = raw.strip(" \t\n\x0b\x0c\r").lower()
        if tok and tok not in _INFO_WAF_EXACT and not _INFO_WAF_PREFIX_RE.fullmatch(tok):
            return True
    return False


def _flag_lower(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "true" if val else "false"
    return str(val).lower()


def _build_value_summary_rows(
    batch_id: str,
    events: list[dict[str, Any]],
    *,
    state: str = "visible",
    semantic_version: int = VALUE_SUMMARY_SEMANTIC_VERSION,
) -> list[dict[str, Any]]:
    """Mirror ``compute/hs-fast/src/value_rollup.rs`` so chDB parity runs even without a native build."""
    buckets: dict[str, dict[str, Any]] = {}
    for ev in events:
        ts = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00")).astimezone(UTC)
        bkt = ts.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        acc = buckets.setdefault(
            bkt,
            {
                "service_id": _SVC,
                "bucket_start": bkt,
                "semantic_version": semantic_version,
                "batch_id": batch_id,
                "publication_state": state,
                "requests": 0,
                "hit_cnt": 0,
                "miss_cnt": 0,
                "pass_cnt": 0,
                "synth_cnt": 0,
                "origin_cnt": 0,
                "shield_hit": 0,
                "shield_cacheable": 0,
                "bandwidth_saved": 0,
                "total_bytes": 0,
                "sum_hit_elapsed": 0.0,
                "cnt_hit_elapsed": 0,
                "sum_miss_elapsed": 0.0,
                "cnt_miss_elapsed": 0,
                "elapsed_hist": {},
                "waf_sample_cnt": 0,
                "waf_inspected": 0,
                "waf_blocked": 0,
                "waf_logged": 0,
                "waf_passed": 0,
                "waf_sig_cnt": 0,
                "proto_sample_cnt": 0,
                "http3_cnt": 0,
                "h2_cnt": 0,
                "h11_cnt": 0,
                "tls_sample_cnt": 0,
                "tls_cnt": 0,
                "ipv6_sample_cnt": 0,
                "ipv6_cnt": 0,
                "bot_requests": 0,
                "verified_bots": 0,
                "ua_cnt": 0,
            },
        )
        acc["requests"] += 1
        outcome = classify_cache_state(str(ev.get("cache") or "")).outcome
        is_hit = outcome == "hit"
        is_miss = outcome == "miss"
        is_pass = outcome == "pass"
        is_synth = outcome == "synthetic"
        is_err = outcome == "error"
        acc["hit_cnt"] += int(is_hit)
        acc["miss_cnt"] += int(is_miss)
        acc["pass_cnt"] += int(is_pass)
        acc["synth_cnt"] += int(is_synth)
        acc["origin_cnt"] += int(is_miss or is_pass or is_err)

        raw_bytes = ev.get("resp_bytes")
        if raw_bytes in (None, ""):
            raw_bytes = ev.get("bytes")
        bval = int(raw_bytes) if raw_bytes not in (None, "") else 0
        acc["total_bytes"] += bval
        if is_hit:
            acc["bandwidth_saved"] += bval

        if _flag_lower(ev.get("is_shield")) in ("1", "true") or _flag_lower(ev.get("edge")) in ("0", "false"):
            acc["shield_hit"] += int(is_hit)
            acc["shield_cacheable"] += int(is_hit or is_miss)

        if ev.get("elapsed") not in (None, ""):
            el_us = float(ev["elapsed"])
            if math.isfinite(el_us):
                if is_hit:
                    acc["sum_hit_elapsed"] += el_us
                    acc["cnt_hit_elapsed"] += 1
                elif is_miss:
                    acc["sum_miss_elapsed"] += el_us
                    acc["cnt_miss_elapsed"] += 1
                slot = log_hist_slot_u16(el_us)
                if slot is not None:
                    sk = str(slot)
                    acc["elapsed_hist"][sk] = acc["elapsed_hist"].get(sk, 0) + 1

        waf_low = _flag_lower(ev.get("waf"))
        if waf_low not in ("", "-"):
            acc["waf_sample_cnt"] += 1
        waf_sig = str(ev.get("waf_sig") or "")
        if waf_sig:
            acc["waf_sig_cnt"] += 1
            if "verified-bot." in waf_sig.lower():
                acc["verified_bots"] += 1
        if waf_low in ("1", "true"):
            acc["waf_inspected"] += 1
            waf_resp = str(ev.get("waf_resp") or "")
            if waf_resp == "406":
                acc["waf_blocked"] += 1
            elif waf_sig and _has_attack_waf_sig(waf_sig):
                acc["waf_logged"] += 1
            elif waf_resp == "200":
                acc["waf_passed"] += 1

        proto = str(ev.get("proto") or ev.get("protocol") or "").strip().upper()
        if proto not in ("", "-", "NULL"):
            acc["proto_sample_cnt"] += 1
        if proto in ("3.0", "3", "HTTP/3", "HTTP/3.0", "H3"):
            acc["http3_cnt"] += 1
        elif proto in ("2.0", "2", "HTTP/2", "HTTP/2.0", "H2"):
            acc["h2_cnt"] += 1
        elif proto in ("1.1", "HTTP/1.1"):
            acc["h11_cnt"] += 1

        ssl = _flag_lower(ev.get("is_ssl"))
        tls = str(ev.get("tls_version") or ev.get("tls") or "").strip().lower()
        has_tls = tls not in ("", "-", "null")
        if ssl in ("1", "true", "0", "false") or has_tls:
            acc["tls_sample_cnt"] += 1
        if ssl in ("1", "true") or (ssl not in ("0", "false") and has_tls):
            acc["tls_cnt"] += 1

        ipv6 = _flag_lower(ev.get("is_ipv6")) or _flag_lower(ev.get("ipv6"))
        if ipv6 in ("1", "true", "0", "false"):
            acc["ipv6_sample_cnt"] += 1
            if ipv6 in ("1", "true"):
                acc["ipv6_cnt"] += 1

        if ev.get("_bot_name"):
            acc["bot_requests"] += 1
        if ev.get("ua"):
            acc["ua_cnt"] += 1
    scalar_cols = (
        "requests",
        "hit_cnt",
        "miss_cnt",
        "pass_cnt",
        "synth_cnt",
        "origin_cnt",
        "shield_hit",
        "shield_cacheable",
        "bandwidth_saved",
        "total_bytes",
        "sum_hit_elapsed",
        "cnt_hit_elapsed",
        "sum_miss_elapsed",
        "cnt_miss_elapsed",
        "waf_sample_cnt",
        "waf_inspected",
        "waf_blocked",
        "waf_logged",
        "waf_passed",
        "waf_sig_cnt",
        "proto_sample_cnt",
        "http3_cnt",
        "h2_cnt",
        "h11_cnt",
        "tls_sample_cnt",
        "tls_cnt",
        "ipv6_sample_cnt",
        "ipv6_cnt",
        "bot_requests",
        "verified_bots",
        "ua_cnt",
    )
    out = []
    for k in sorted(buckets):
        acc = buckets[k]
        for col in scalar_cols:
            acc[f"w_{col}"] = float(acc[col])
        acc["w_elapsed_hist"] = {hk: float(hv) for hk, hv in acc["elapsed_hist"].items()}
        out.append(acc)
    return out


def _insert_value_rollup(
    sess: Any,
    batch_id: str,
    events: list[dict[str, Any]],
    *,
    state: str = "visible",
    semantic_version: int = VALUE_SUMMARY_SEMANTIC_VERSION,
) -> None:
    if native_available() and native_abi_version() >= 8 and state == "visible" and semantic_version == 1:
        raw = ("\n".join(json.dumps({**ev, "event_id": str(uuid4())}) for ev in events) + "\n").encode("utf-8")
        with prepare_request_batch([("src.log", "v1", raw)], service_id=_SVC, transform_version="v1") as prepared:
            assert prepared is not None
            fin = finalize_request_batch(
                prepared,
                tuple(range(len(prepared.sources))),
                batch_id,
                emit_projections=True,
                derived_batch_uuids={"value_summary": batch_id},
                omit_projections_json=True,
                emit_value_rollup=True,
            )
            assert fin is not None and "value_summary" in fin.derived_rb
            val_out = fin.derived_rb["value_summary"]
            raw_rb = zstd.ZstdDecompressor().decompress(val_out.rb_zstd, max_output_size=val_out.uncomp_bytes)
        table, metric_cols = _ORIGIN_COLUMNS["value_summary"]
        cols = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
        with tempfile.NamedTemporaryFile(suffix=".rb") as rb_file:
            rb_file.write(raw_rb)
            rb_file.flush()
            sess.query(f"INSERT INTO {table} ({', '.join(cols)}) FROM INFILE '{rb_file.name}' FORMAT RowBinary")
        return
    rows = _build_value_summary_rows(batch_id, events, state=state, semantic_version=semantic_version)
    payload = "\n".join(json.dumps(r) for r in rows)
    sess.query(f"INSERT INTO {VALUE_SUMMARY_TABLE} FORMAT JSONEachRow\n{payload}")


def _sample_batch_a() -> list[dict[str, Any]]:
    return [
        {
            "timestamp": "2026-12-20T10:00:10Z",
            "url": "/hit-shield",
            "cache": "HIT",
            "status": "200",
            "resp_bytes": "1200",
            "elapsed": "12000",
            "is_shield": "true",
            "waf": "1",
            "waf_resp": "200",
            "waf_sig": "bot-analysis, verified-bot.googlebot",
            "proto": "HTTP/3",
            "is_ssl": "true",
            "is_ipv6": "true",
            "_bot_name": "Googlebot",
            "ua": "Googlebot/2.1",
        },
        {
            "timestamp": "2026-12-20T10:00:25Z",
            "url": "/miss-edge",
            "cache": "MISS-CLUSTER",
            "status": "200",
            "bytes": "800",
            "elapsed": "80000",
            "edge": "false",
            "waf": "true",
            "waf_resp": "406",
            "waf_sig": "SQLI",
            "protocol": "2.0",
            "tls_version": "TLSv1.3",
            "ipv6": "0",
        },
        {
            "timestamp": "2026-12-20T10:00:40Z",
            "url": "/pass-zero",
            "cache": "PASS",
            "status": "502",
            "resp_bytes": "500",
            "elapsed": "0",
            "waf": "1",
            "waf_resp": "200",
            "waf_sig": "bot-analysis, xss",
            "proto": "1.1",
            "is_ssl": "false",
            "is_ipv6": "false",
        },
        {
            "timestamp": "2026-12-20T10:01:05Z",
            "url": "/synth-other",
            "cache": "SYNTH",
            "status": "200",
            "resp_bytes": "300",
            "elapsed": "500",
            "waf": "0",
            "proto": "QUIC",
            "tls": "TLSv1.2",
            "is_ipv6": "1",
            "ua": "curl/8.0",
        },
    ]


def _sample_batch_b() -> list[dict[str, Any]]:
    return [
        {
            "timestamp": "2026-12-20T10:00:50Z",
            "url": "/hit-b",
            "cache": "HIT",
            "status": "200",
            "resp_bytes": "400",
            "elapsed": "4500",
            "is_shield": "0",
            "waf": "false",
            "proto": "2.0",
            "is_ssl": "1",
            "is_ipv6": "0",
        },
        {
            "timestamp": "2026-12-20T10:01:30Z",
            "url": "/err-b",
            "cache": "ERROR",
            "status": "503",
            "resp_bytes": "100",
            "elapsed": "250000",
            "waf": "1",
            "waf_resp": "200",
            "waf_sig": "site.custom_rule",
            "proto": "3.0",
            "is_ssl": "true",
            "is_ipv6": "1",
        },
    ]


def test_log_hist_slot_midpoint_and_percentiles() -> None:
    assert log_hist_slot_u16(float("nan")) is None
    assert log_hist_slot_u16(float("inf")) is None
    assert log_hist_slot_u16(0.0) == 0
    assert log_hist_slot_u16(-12.5) == 0
    assert log_hist_slot_u16(1e-9) == 1
    assert log_hist_slot_u16(100.0) == 256
    assert log_hist_slot_u16(1e18) == 2047

    assert hist_slot_midpoint_us(0) == 0.0
    assert hist_slot_midpoint_us(256) == pytest.approx(100.0 * (600_000.0 ** (0.5 / 672.0)))

    for val in (100.0, 500.0, 12_000.0, 80_000.0, 5_000_000.0):
        slot = log_hist_slot_u16(val)
        assert slot is not None
        mid = hist_slot_midpoint_us(slot)
        assert abs(mid - val) / val < 0.02

    assert hist_percentiles_ms({}, (0.5, 0.95, 0.99)) == (None, None, None)

    merged = merge_elapsed_hist(
        [
            {"elapsed_hist": {"0": 1, "256": 2}},
            {"elapsed_hist": {256: 1, "500": 2}},
            {"elapsed_hist": None},
        ]
    )
    assert merged == {0: 1, 256: 3, 500: 2}
    expanded = [hist_slot_midpoint_us(k) / 1000.0 for k, cnt in sorted(merged.items()) for _ in range(int(cnt))]
    expected = tuple(_common.percentiles(expanded, (0.5, 0.95, 0.99)))
    got = hist_percentiles_ms(merged, (0.5, 0.95, 0.99))
    assert got == pytest.approx(expected)


def test_query_value_rollup_rejects_bad_bucket_granularity() -> None:
    class _NeverClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            raise AssertionError("should fail closed before querying ClickHouse")

    svc = _make_service(_NeverClient())
    s = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    e = datetime(2026, 12, 20, 10, 2, tzinfo=UTC)
    assert query_value_rollup_buckets(svc, s, e, 30, {"overview"}) is None
    assert query_value_rollup_buckets(svc, s, e, 90, {"overview"}) is None
    assert query_value_rollup_buckets(svc, e, s, 60, {"overview"}) is None
    # Non-aligned windows fail closed when no edge callback is supplied or when no whole interior minute exists.
    s_part = datetime(2026, 12, 20, 10, 0, 15, tzinfo=UTC)
    e_part = datetime(2026, 12, 20, 10, 1, 30, tzinfo=UTC)
    assert query_value_rollup_buckets(svc, s_part, e, 60, {"overview"}) is None
    assert query_value_rollup_buckets(svc, s_part, e_part, 60, {"overview"}, edge_query_fn=lambda _edges: []) is None
    assert split_minute_window(s, e) == (s, e, ())
    assert split_minute_window(s_part, datetime(2026, 12, 20, 10, 2, 30, tzinfo=UTC)) == (
        datetime(2026, 12, 20, 10, 1, tzinfo=UTC),
        datetime(2026, 12, 20, 10, 2, tzinfo=UTC),
        (
            (s_part, datetime(2026, 12, 20, 10, 1, tzinfo=UTC)),
            (datetime(2026, 12, 20, 10, 2, tzinfo=UTC), datetime(2026, 12, 20, 10, 2, 30, tzinfo=UTC)),
        ),
    )


def test_value_rollup_default_off_keeps_raw_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_perf_memo()
    monkeypatch.delenv("HIGH_SCALE_VALUE_ROLLUP_READ", raising=False)
    assert value_rollup_read_enabled() is False

    class _FakeRealClient:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            return []

    client = _FakeRealClient()
    req = ValueSummaryRequest(filters={}, chart_interval="1 minute")
    value_summary(
        _make_service(client),
        req,
        "2026-12-20T10:00:00Z",
        "2026-12-20T10:05:00Z",
        sections=_ALL_VALUE_NO_IO,
    )
    assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in client.calls)
    assert not any(VALUE_SUMMARY_TABLE in sql for sql in client.calls)


def test_value_rollup_chdb_parity_and_merge_across_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    batch_a = str(uuid4())
    batch_b = str(uuid4())
    batch_pending_val = str(uuid4())
    events_a = _sample_batch_a()
    events_b = _sample_batch_b()
    pending_events = [
        {
            "timestamp": "2026-12-20T10:00:30Z",
            "url": "/pending",
            "cache": "HIT",
            "status": "200",
            "resp_bytes": "999999",
            "elapsed": "999999",
        }
    ]

    with _isolated_chdb() as sess:
        _insert_publication(sess, batch_a, "request", state="visible")
        _insert_publication(sess, batch_a, "request_aggregate", state="visible")
        _insert_publication(sess, batch_a, "value_summary", state="visible")
        _insert_request_facts(sess, batch_a, events_a, state="visible")
        _insert_status_aggregates(sess, batch_a, events_a, state="visible")
        _insert_value_rollup(sess, batch_a, events_a, state="visible")

        _insert_publication(sess, batch_b, "request", state="visible")
        _insert_publication(sess, batch_b, "request_aggregate", state="visible")
        _insert_publication(sess, batch_b, "value_summary", state="visible")
        _insert_request_facts(sess, batch_b, events_b, state="visible")
        _insert_status_aggregates(sess, batch_b, events_b, state="visible")
        _insert_value_rollup(sess, batch_b, events_b, state="visible")

        # Stale pending row in value_minute_summary (updated_at in the past) must be fenced out without blocking reads.
        _insert_publication(
            sess,
            batch_pending_val,
            "value_summary",
            state="pending",
            updated_at="2026-12-20 09:00:00.000",
        )
        _insert_value_rollup(sess, batch_pending_val, pending_events, state="pending")

        monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)
        raw_client = _ChdbRealClient(sess)
        rollup_client = _ChdbRealClient(sess)

        for interval in ("1 minute", "1 day"):
            req = ValueSummaryRequest(filters={}, chart_interval=interval)
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
            raw_res = value_summary(
                _make_service(raw_client),
                req,
                "2026-12-20T10:00:00Z",
                "2026-12-20T10:02:00Z",
                sections=_ALL_VALUE_NO_IO,
            )
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
            rollup_res = value_summary(
                _make_service(rollup_client),
                req,
                "2026-12-20T10:00:00Z",
                "2026-12-20T10:02:00Z",
                sections=_ALL_VALUE_NO_IO,
            )

            assert rollup_res.overview == raw_res.overview
            assert rollup_res.caching == raw_res.caching
            assert rollup_res.security == raw_res.security
            assert rollup_res.bots == raw_res.bots
            assert rollup_res.network == raw_res.network
            assert rollup_res.performance is not None and raw_res.performance is not None
            assert rollup_res.performance.avg_hit_latency_ms == raw_res.performance.avg_hit_latency_ms
            assert rollup_res.performance.avg_miss_latency_ms == raw_res.performance.avg_miss_latency_ms
            assert rollup_res.performance.cache_accel_factor == raw_res.performance.cache_accel_factor
            assert rollup_res.performance.total_requests == raw_res.performance.total_requests
            assert rollup_res.performance.latency_time_series == raw_res.performance.latency_time_series
            assert rollup_res.performance.p99_latency_ms is not None
            assert raw_res.performance.p99_latency_ms is not None
            rel_err = abs(rollup_res.performance.p99_latency_ms - raw_res.performance.p99_latency_ms) / max(
                1.0, raw_res.performance.p99_latency_ms
            )
            assert rel_err < 0.03

        assert any(VALUE_SUMMARY_TABLE in sql and "value:rollup_buckets" in sql for sql in rollup_client.calls)
        assert not any("FROM request_facts" in sql and "combined_buckets" in sql for sql in rollup_client.calls)
        assert not any("value:p99" in sql for sql in rollup_client.calls)
        assert not any("value:bots" in sql for sql in rollup_client.calls)

        # io alongside other sections still scans request_facts only for io_* and folds io_summary into io_series.
        raw_mixed_client = _ChdbRealClient(sess)
        monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
        raw_mixed_res = value_summary(
            _make_service(raw_mixed_client),
            ValueSummaryRequest(filters={}, chart_interval="1 minute"),
            "2026-12-20T10:00:00Z",
            "2026-12-20T10:02:00Z",
            sections={*_ALL_VALUE_NO_IO, "io"},
        )
        assert any("value:io_summary" in sql for sql in raw_mixed_client.calls)

        mixed_client = _ChdbRealClient(sess)
        monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
        mixed_res = value_summary(
            _make_service(mixed_client),
            ValueSummaryRequest(filters={}, chart_interval="1 minute"),
            "2026-12-20T10:00:00Z",
            "2026-12-20T10:02:00Z",
            sections={*_ALL_VALUE_NO_IO, "io"},
        )
        assert mixed_res.io is not None and raw_mixed_res.io is not None
        assert mixed_res.io.model_dump() == raw_mixed_res.io.model_dump()
        assert any("value:rollup_buckets" in sql for sql in mixed_client.calls)
        assert any("value:io_series" in sql for sql in mixed_client.calls)
        assert not any("value:io_summary" in sql for sql in mixed_client.calls)
        assert not any("FROM request_facts" in sql and "combined_buckets" in sql for sql in mixed_client.calls)

        # io alone skips rollup coverage and rollup buckets completely.
        io_only_client = _ChdbRealClient(sess)
        value_summary(
            _make_service(io_only_client),
            ValueSummaryRequest(filters={}, chart_interval="1 minute"),
            "2026-12-20T10:00:00Z",
            "2026-12-20T10:02:00Z",
            sections={"io"},
        )
        assert not any(VALUE_SUMMARY_TABLE in sql for sql in io_only_client.calls)


def test_value_rollup_fails_closed_on_filtered_partial_incomplete_and_version(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)

    def _run_case(
        setup_fn: Any,
        *,
        start: str | None = "2026-12-20T10:00:00Z",
        end: str | None = "2026-12-20T10:02:00Z",
        filters: dict[str, Any] | None = None,
    ) -> tuple[Any, list[str]]:
        with _isolated_chdb() as sess:
            setup_fn(sess)
            client = _ChdbRealClient(sess)
            res = value_summary(
                _make_service(client),
                ValueSummaryRequest(filters=filters or {}, chart_interval="1 minute"),
                start,
                end,
                sections=_ALL_VALUE_NO_IO,
            )
            return res, client.calls

    def _seed_full(sess: Any) -> None:
        bid = str(uuid4())
        events = _sample_batch_a()
        _insert_publication(sess, bid, "request")
        _insert_publication(sess, bid, "request_aggregate")
        _insert_publication(sess, bid, "value_summary")
        _insert_request_facts(sess, bid, events)
        _insert_status_aggregates(sess, bid, events)
        _insert_value_rollup(sess, bid, events)

    # 1. Filtered query skips value_minute_summary completely.
    _, calls = _run_case(_seed_full, filters={"country": ["US"]})
    assert not any(VALUE_SUMMARY_TABLE in sql for sql in calls)
    assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)

    # 2. Sub-minute / no-interior-minute windows and unbounded windows fail closed to raw.
    for s, e in (
        ("2026-12-20T10:00:15Z", "2026-12-20T10:01:30Z"),
        ("2026-12-20T10:00:15Z", "2026-12-20T10:00:45Z"),
        (None, "2026-12-20T10:02:00Z"),
        ("2026-12-20T10:00:00Z", None),
    ):
        _, calls = _run_case(_seed_full, start=s, end=e)
        assert not any(VALUE_SUMMARY_TABLE in sql for sql in calls)
        assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)

    # 3. Single missing minute (50% of 2-min window) stitches rollup + raw gap instead of full raw fallback.
    def _seed_missing_minute(sess: Any) -> None:
        bid = str(uuid4())
        events = _sample_batch_a()
        only_min_0 = [ev for ev in events if str(ev["timestamp"]).startswith("2026-12-20T10:00:")]
        _insert_publication(sess, bid, "request")
        _insert_publication(sess, bid, "request_aggregate")
        _insert_publication(sess, bid, "value_summary")
        _insert_request_facts(sess, bid, events)
        _insert_status_aggregates(sess, bid, events)
        _insert_value_rollup(sess, bid, only_min_0)

    res, calls = _run_case(_seed_missing_minute)
    assert any("value:rollup_coverage" in sql for sql in calls)
    assert any("value:rollup_buckets" in sql for sql in calls)
    assert any("value:rollup_edges" in sql for sql in calls)
    assert not any("value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 4

    # 3b. >50% missing minutes (2 of 3 minutes) falls back to full raw scan.
    def _seed_majority_missing(sess: Any) -> None:
        bid = str(uuid4())
        events = [
            *_sample_batch_a(),
            {
                "timestamp": "2026-12-20T10:02:10Z",
                "url": "/min2",
                "cache": "HIT",
                "status": "200",
                "resp_bytes": "200",
                "elapsed": "1500",
            },
        ]
        only_min_0 = [ev for ev in events if str(ev["timestamp"]).startswith("2026-12-20T10:00:")]
        _insert_publication(sess, bid, "request")
        _insert_publication(sess, bid, "request_aggregate")
        _insert_publication(sess, bid, "value_summary")
        _insert_request_facts(sess, bid, events)
        _insert_status_aggregates(sess, bid, events)
        _insert_value_rollup(sess, bid, only_min_0)

    res, calls = _run_case(_seed_majority_missing, end="2026-12-20T10:03:00Z")
    assert any("value:rollup_coverage" in sql for sql in calls)
    assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 5

    # 4. Partial batch missing in the same minute (val_reqs < agg_reqs) falls back to raw.
    def _seed_short_minute(sess: Any) -> None:
        b1, b2 = str(uuid4()), str(uuid4())
        ev1, ev2 = _sample_batch_a(), _sample_batch_b()
        for bid, evs in ((b1, ev1), (b2, ev2)):
            _insert_publication(sess, bid, "request")
            _insert_publication(sess, bid, "request_aggregate")
            _insert_request_facts(sess, bid, evs)
            _insert_status_aggregates(sess, bid, evs)
        _insert_publication(sess, b1, "value_summary")
        _insert_value_rollup(sess, b1, ev1)

    res, calls = _run_case(_seed_short_minute)
    assert any("value:rollup_coverage" in sql for sql in calls)
    assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 6

    # 5. Legacy/unknown semantic_version (0 and 3) falls back to raw.
    for bad_ver in (0, 3):

        def _seed_bad_semver(sess: Any, ver: int = bad_ver) -> None:
            bid = str(uuid4())
            events = _sample_batch_a()
            _insert_publication(sess, bid, "request")
            _insert_publication(sess, bid, "request_aggregate")
            _insert_publication(sess, bid, "value_summary")
            _insert_request_facts(sess, bid, events)
            _insert_status_aggregates(sess, bid, events)
            _insert_value_rollup(sess, bid, events, semantic_version=ver)

        res, calls = _run_case(_seed_bad_semver)
        assert any("value:rollup_coverage" in sql for sql in calls)
        assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
        assert res.overview is not None and res.overview.total_requests == 4

    # 6. Recent unrelated pending batch in value_minute_summary is fenced out by publication visibility
    # and still serves the visible rollup rows instead of forcing raw fallback during live ingest.
    def _seed_recent_pending(sess: Any) -> None:
        _seed_full(sess)
        pbid = str(uuid4())
        _insert_publication(sess, pbid, "value_summary", state="pending")
        _insert_value_rollup(sess, pbid, _sample_batch_b(), state="pending")

    res, calls = _run_case(_seed_recent_pending)
    assert any("value:rollup_coverage" in sql for sql in calls)
    assert any("value:rollup_buckets" in sql for sql in calls)
    assert not any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 4

    # 7. Empty rollup tables while raw facts exist fall back to raw.
    def _seed_raw_only(sess: Any) -> None:
        bid = str(uuid4())
        events = _sample_batch_a()
        _insert_publication(sess, bid, "request")
        _insert_request_facts(sess, bid, events)

    res, calls = _run_case(_seed_raw_only)
    assert any("value:rollup_coverage" in sql for sql in calls)
    assert any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 4

    # 8. Rows lacking status (val_reqs > agg_reqs) still serve from value_minute_summary.
    def _seed_missing_status_field(sess: Any) -> None:
        bid = str(uuid4())
        events = [{**_sample_batch_a()[0], "status": ""}]
        _insert_publication(sess, bid, "request")
        _insert_publication(sess, bid, "request_aggregate")
        _insert_publication(sess, bid, "value_summary")
        _insert_request_facts(sess, bid, events)
        _insert_status_aggregates(sess, bid, events)
        _insert_value_rollup(sess, bid, events)

    res, calls = _run_case(_seed_missing_status_field)
    assert any("value:rollup_buckets" in sql for sql in calls)
    assert not any("FROM request_facts" in sql and "value:combined_buckets" in sql for sql in calls)
    assert res.overview is not None and res.overview.total_requests == 1


def test_value_rollup_cache_key_isolates_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_perf_memo()
    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 60.0)

    class _CountingRealClient:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            return []

    req = ValueSummaryRequest(filters={}, chart_interval="1 minute")
    client = _CountingRealClient()

    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
    value_summary(_make_service(client), req, "2026-12-20T10:00:00Z", "2026-12-20T10:05:00Z", sections={"overview"})
    calls_after_off = len(client.calls)

    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
    value_summary(_make_service(client), req, "2026-12-20T10:00:00Z", "2026-12-20T10:05:00Z", sections={"overview"})
    assert len(client.calls) > calls_after_off
    assert any("value:rollup_coverage" in sql for sql in client.calls[calls_after_off:])


def test_value_rollup_rolling_window_stitches_boundary_edges_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    batch_id = str(uuid4())
    events = [
        *_sample_batch_a(),
        *_sample_batch_b(),
        {
            "timestamp": "2026-12-20T10:02:10Z",
            "url": "/edge-hit-tail",
            "cache": "HIT",
            "status": "200",
            "resp_bytes": "700",
            "elapsed": "2500",
            "is_shield": "true",
            "waf": "1",
            "waf_resp": "200",
            "waf_sig": "bot-analysis, verified-bot.bingbot",
            "proto": "HTTP/2",
            "is_ssl": "true",
            "is_ipv6": "false",
            "_bot_name": "Bingbot",
            "ua": "Bingbot/2.0",
        },
        {
            "timestamp": "2026-12-20T10:02:45Z",
            "url": "/excluded-after-end",
            "cache": "MISS",
            "status": "500",
            "resp_bytes": "9999",
            "elapsed": "900000",
        },
    ]

    with _isolated_chdb() as sess:
        _insert_publication(sess, batch_id, "request", state="visible")
        _insert_publication(sess, batch_id, "request_aggregate", state="visible")
        _insert_publication(sess, batch_id, "value_summary", state="visible")
        _insert_request_facts(sess, batch_id, events, state="visible")
        _insert_status_aggregates(sess, batch_id, events, state="visible")
        _insert_value_rollup(sess, batch_id, events, state="visible")

        monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)
        for start, end, interval in (
            ("2026-12-20T10:00:15Z", "2026-12-20T10:02:00Z", "1 minute"),
            ("2026-12-20T10:00:00Z", "2026-12-20T10:01:30Z", "1 minute"),
            ("2026-12-20T10:00:15Z", "2026-12-20T10:02:30Z", "1 minute"),
            ("2026-12-20T10:00:15Z", "2026-12-20T10:02:30Z", "1 hour"),
        ):
            req = ValueSummaryRequest(filters={}, chart_interval=interval)
            raw_client = _ChdbRealClient(sess)
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
            raw_res = value_summary(_make_service(raw_client), req, start, end, sections=_ALL_VALUE_NO_IO)

            rollup_client = _ChdbRealClient(sess)
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
            rollup_res = value_summary(_make_service(rollup_client), req, start, end, sections=_ALL_VALUE_NO_IO)

            assert rollup_res.overview == raw_res.overview
            assert rollup_res.caching == raw_res.caching
            assert rollup_res.security == raw_res.security
            assert rollup_res.bots == raw_res.bots
            assert rollup_res.network == raw_res.network
            assert rollup_res.performance is not None and raw_res.performance is not None
            assert rollup_res.performance.avg_hit_latency_ms == raw_res.performance.avg_hit_latency_ms
            assert rollup_res.performance.avg_miss_latency_ms == raw_res.performance.avg_miss_latency_ms
            assert rollup_res.performance.cache_accel_factor == raw_res.performance.cache_accel_factor
            assert rollup_res.performance.total_requests == raw_res.performance.total_requests
            assert rollup_res.performance.latency_time_series == raw_res.performance.latency_time_series
            assert rollup_res.performance.p99_latency_ms is not None
            assert raw_res.performance.p99_latency_ms is not None
            s_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
            e_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
            exp_hist: dict[int, int] = {}
            for ev in events:
                ev_dt = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00"))
                if s_dt <= ev_dt < e_dt and ev.get("elapsed") not in (None, ""):
                    slot = log_hist_slot_u16(float(ev["elapsed"]))
                    if slot is not None:
                        exp_hist[slot] = exp_hist.get(slot, 0) + 1
            (expected_p99,) = hist_percentiles_ms(exp_hist, (0.99,))
            assert expected_p99 is not None
            assert rollup_res.performance.p99_latency_ms == round(expected_p99, 2)

            assert any("value:rollup_buckets" in sql for sql in rollup_client.calls)
            assert any("value:rollup_edges" in sql for sql in rollup_client.calls)
            assert not any("value:combined_buckets" in sql for sql in rollup_client.calls)
            edge_sql = next(sql for sql in rollup_client.calls if "value:rollup_edges" in sql)
            assert "FROM request_facts PREWHERE service_id={service_id:String}" in edge_sql
            assert "edge_0_s" in edge_sql


def test_value_rollup_narrows_top_bots_prewhere_and_parallelizes_residual_io(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    _clear_perf_memo()
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)

    for has_mat_bot in (True, False):
        barrier = threading.Barrier(2, timeout=2.0)
        calls: list[str] = []

        class _Client:
            def __init__(self, mat: bool = has_mat_bot) -> None:
                self._http = SimpleNamespace(_transport=object())
                self._mat = mat

            def _ready_materialized_cf_keys(self) -> frozenset[str]:
                return frozenset({"_bot_name"}) if self._mat else frozenset()

            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                calls.append(sql)
                if "value:rollup_coverage" in sql:
                    return [
                        {
                            "val_rows": 2,
                            "covered_minutes": 2,
                            "gap_minutes": 0,
                            "gap_buckets": [],
                        }
                    ]
                if "value:rollup_buckets" in sql:
                    return [
                        {
                            "bucket": "2026-12-20 10:00:00",
                            "total": 10,
                            "bot_requests": 3,
                            "verified_bots": 1,
                            "ua_cnt": 4,
                            "waf_sample_cnt": 10,
                            "waf_sig_cnt": 0,
                        }
                    ]
                if "value:top_bots" in sql:
                    barrier.wait()
                    return [{"name": "Googlebot", "cnt": 3}]
                if "value:io_series" in sql:
                    barrier.wait()
                    return [{"bucket": "2026-12-20 10:00:00", "image_requests": 2, "io_count": 1, "io_pair_count": 0}]
                return []

        res = value_summary(
            _make_service(_Client()),
            ValueSummaryRequest(filters={}, chart_interval="1 minute"),
            "2026-12-20T10:00:00Z",
            "2026-12-20T10:02:00Z",
            sections={"bots", "io"},
        )
        assert res.bots is not None and res.bots.top_bots[0].name == "Googlebot"
        assert res.io is not None and res.io.total_requests == 10
        assert not any("value:io_summary" in sql for sql in calls)
        top_bots_sql = next(sql for sql in calls if "value:top_bots" in sql)
        after_prewhere = top_bots_sql.split("FROM request_facts PREWHERE ", 1)[1].rsplit(" GROUP BY name", 1)[0]
        pre_part, where_part = (
            after_prewhere.split(" WHERE ", 1) if " WHERE " in after_prewhere else (after_prewhere, "")
        )
        if has_mat_bot:
            assert "custom_fields['_bot_name'] != ''" in pre_part
            assert "custom_fields['_bot_name'] != ''" not in where_part
        else:
            assert "custom_fields['_bot_name'] != ''" not in pre_part
            assert "custom_fields['_bot_name'] != ''" in where_part


def test_value_rollup_reuses_buckets_and_rollup_for_fastly_reported_window(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.repositories import value as value_repo

    _clear_perf_memo()
    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")

    # 1. Unaligned rolling 4h window with hour-aligned Fastly-reported subwindow reuses hourly buckets with no extra query.
    calls: list[str] = []

    class _Client:
        def __init__(self, *, rep_rows: list[dict[str, Any]] | None = None) -> None:
            self._http = SimpleNamespace(_transport=object())
            self._rep_rows = rep_rows or []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:rollup_coverage" in sql:
                return [
                    {
                        "val_rows": 180,
                        "covered_minutes": 180,
                        "gap_minutes": 0,
                        "gap_buckets": [],
                    }
                ]
            if "value:rollup_buckets" in sql:
                return [
                    {
                        "bucket": f"2026-12-20 {h:02d}:00:00",
                        "total": h * 10,
                        "hit_cnt": h * 10,
                        "miss_cnt": 0,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "total_bytes": h * 1000,
                    }
                    for h in (10, 11, 12, 13, 14)
                ]
            if "value:rollup_edges" in sql:
                return []
            if "value:fastly_reported_window" in sql:
                return self._rep_rows
            return []

    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-12-20T11:00:00Z",
            "window_end": "2026-12-20T14:00:00Z",
            "requests": 365,
            "bandwidth_bytes": 36500,
            "hit_requests": 300,
        },
    )
    res = value_summary(
        _make_service(_Client()),
        ValueSummaryRequest(filters={}, chart_interval="1 hour"),
        "2026-12-20T10:15:30Z",
        "2026-12-20T14:15:30Z",
        sections={"overview"},
    )
    assert not any("value:fastly_reported_window" in sql for sql in calls)
    assert res.fastly_reported is not None
    assert res.fastly_reported.logged_requests == 110 + 120 + 130
    assert res.fastly_reported.logged_bandwidth_bytes == 11000 + 12000 + 13000

    # 2. Minute-aligned reported subwindow not matching query_bucket_sec reads value_minute_summary instead of raw facts.
    calls.clear()
    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-12-20T11:00:00Z",
            "window_end": "2026-12-20T12:45:00Z",
            "requests": 200,
            "bandwidth_bytes": 20000,
            "hit_requests": 150,
        },
    )
    res_sub = value_summary(
        _make_service(_Client(rep_rows=[{"requests": 180, "bandwidth_bytes": 18000}])),
        ValueSummaryRequest(filters={}, chart_interval="1 hour"),
        "2026-12-20T10:15:30Z",
        "2026-12-20T14:15:30Z",
        sections={"overview"},
    )
    rep_sql = next(sql for sql in calls if "value:fastly_reported_window" in sql)
    assert f"FROM {VALUE_SUMMARY_TABLE} " in rep_sql
    assert "FROM request_facts" not in rep_sql
    assert res_sub.fastly_reported is not None
    assert res_sub.fastly_reported.logged_requests == 180
    assert res_sub.fastly_reported.logged_bandwidth_bytes == 18000
    timings = {t["section"]: t for t in res_sub.section_timings}
    assert timings["value_summary.fastly_reported_window"]["source"] == "projection"

    # 3. With rollup disabled, raw fastly_reported_window fallback uses PREWHERE.
    calls.clear()
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
    value_summary(
        _make_service(_Client(rep_rows=[{"requests": 180, "bandwidth_bytes": 18000}])),
        ValueSummaryRequest(filters={}, chart_interval="1 hour"),
        "2026-12-20T10:15:30Z",
        "2026-12-20T14:15:30Z",
        sections={"overview"},
    )
    raw_rep_sql = next(sql for sql in calls if "value:fastly_reported_window" in sql)
    assert "FROM request_facts PREWHERE service_id={service_id:String}" in raw_rep_sql


def test_query_value_rollup_gap_caps_and_all_gaps_return_none() -> None:
    base = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)

    class _CovClient:
        def __init__(self, cov_row: dict[str, Any]) -> None:
            self._cov_row = cov_row
            self.calls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            if "value:rollup_coverage" in sql:
                return [self._cov_row]
            if "value:rollup_buckets" in sql:
                return [{"bucket": "2026-12-20 10:00:00", "total": 1}]
            return []

    def _ts(minute: int) -> int:
        return int((base + timedelta(minutes=minute)).timestamp())

    # All value_minute_summary minutes are gaps (covered_minutes == 0) -> return None cleanly.
    c_all_gap = _CovClient({"val_rows": 2, "covered_minutes": 0, "gap_minutes": 2, "gap_buckets": [_ts(0), _ts(1)]})
    assert (
        query_value_rollup_buckets(
            _make_service(c_all_gap),
            base,
            base + timedelta(minutes=6),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )
    assert len(c_all_gap.calls) == 1

    # Gap with edge_query_fn=None fails closed.
    c_no_edge = _CovClient({"val_rows": 3, "covered_minutes": 3, "gap_minutes": 1, "gap_buckets": [_ts(1)]})
    assert (
        query_value_rollup_buckets(_make_service(c_no_edge), base, base + timedelta(minutes=4), 60, {"overview"})
        is None
    )
    assert len(c_no_edge.calls) == 1

    # Gap > 50% of window minutes fails closed.
    c_over_half = _CovClient(
        {"val_rows": 2, "covered_minutes": 2, "gap_minutes": 3, "gap_buckets": [_ts(1), _ts(2), _ts(3)]}
    )
    assert (
        query_value_rollup_buckets(
            _make_service(c_over_half),
            base,
            base + timedelta(minutes=5),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )

    # Disjoint gap spans > MAX_GAP_SPANS fails closed.
    many_gaps = [_ts(i * 2 + 1) for i in range(MAX_GAP_SPANS + 1)]
    c_many_spans = _CovClient(
        {"val_rows": 20, "covered_minutes": 20, "gap_minutes": len(many_gaps), "gap_buckets": many_gaps}
    )
    assert (
        query_value_rollup_buckets(
            _make_service(c_many_spans),
            base,
            base + timedelta(minutes=40),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )

    # gap_minutes > MAX_GAP_MINUTES and truncated gap_buckets fail closed.
    c_too_many = _CovClient(
        {"val_rows": 1000, "covered_minutes": 1000, "gap_minutes": MAX_GAP_MINUTES + 1, "gap_buckets": []}
    )
    assert (
        query_value_rollup_buckets(
            _make_service(c_too_many),
            base,
            base + timedelta(minutes=2000),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )
    c_trunc = _CovClient({"val_rows": 3, "covered_minutes": 3, "gap_minutes": 2, "gap_buckets": [_ts(1)]})
    assert (
        query_value_rollup_buckets(
            _make_service(c_trunc),
            base,
            base + timedelta(minutes=5),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )

    # Contiguous gap minutes coalesce into [lo, hi) spans, exclude from rollup_buckets, and append after edges.
    seen_spans: list[tuple[tuple[datetime, datetime], ...]] = []
    c_ok = _CovClient(
        {
            "val_rows": 4,
            "covered_minutes": 4,
            "gap_minutes": 3,
            "gap_buckets": [_ts(1), _ts(2), _ts(4)],
        }
    )
    s_edge = base + timedelta(seconds=15)
    e_edge = base + timedelta(minutes=7, seconds=30)
    res = query_value_rollup_buckets(
        _make_service(c_ok),
        s_edge,
        e_edge,
        60,
        {"overview"},
        edge_query_fn=lambda spans: seen_spans.append(spans) or [],
    )
    assert res is not None
    expected_gaps = (
        (base + timedelta(minutes=1), base + timedelta(minutes=3)),
        (base + timedelta(minutes=4), base + timedelta(minutes=5)),
    )
    assert res.gap_spans == expected_gaps
    assert seen_spans == [
        (
            (s_edge, base + timedelta(minutes=1)),
            (base + timedelta(minutes=7), e_edge),
            *expected_gaps,
        )
    ]
    bkt_sql = next(sql for sql in c_ok.calls if "value:rollup_buckets" in sql)
    assert "AND NOT (" in bkt_sql
    assert "2026-12-20 10:01:00" in bkt_sql and "2026-12-20 10:03:00" in bkt_sql
    assert "2026-12-20 10:04:00" in bkt_sql and "2026-12-20 10:05:00" in bkt_sql


def test_value_rollup_partial_coverage_gap_stitching_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.repositories import value as value_repo

    def _ev(
        ts: str,
        *,
        cache: str = "HIT",
        resp_bytes: str = "1000",
        elapsed: str = "12000",
        waf: str = "1",
        waf_resp: str = "200",
        waf_sig: str = "",
        proto: str = "HTTP/2",
        is_ssl: str = "true",
        is_ipv6: str = "true",
        is_shield: str = "true",
        bot_name: str = "",
        ua: str = "curl/8.0",
    ) -> dict[str, Any]:
        row: dict[str, Any] = {
            "timestamp": ts,
            "url": f"/p/{ts}",
            "cache": cache,
            "status": "200",
            "resp_bytes": resp_bytes,
            "elapsed": elapsed,
            "waf": waf,
            "waf_resp": waf_resp,
            "waf_sig": waf_sig,
            "proto": proto,
            "is_ssl": is_ssl,
            "is_ipv6": is_ipv6,
            "is_shield": is_shield,
            "ua": ua,
        }
        if bot_name:
            row["_bot_name"] = bot_name
        return row

    # 8-minute window 10:00..10:08 with 3 gap minutes (37.5% <= 50%) in 2 coalesced spans:
    # - 10:00, 10:03, 10:05, 10:06, 10:07: fully covered (sem_ver=1)
    # - 10:01: missing from value_minute_summary (coalesces with 10:02 into [10:01, 10:03))
    # - 10:02: short minute (batch A in rollup, batch A + B in facts/agg -> excluded to avoid double count)
    # - 10:04: mixed semantic_version (batch A sem_ver=2 + batch B sem_ver=3 -> excluded to avoid double count)
    events_a = [
        _ev(
            "2026-12-20T10:00:20Z",
            cache="HIT",
            resp_bytes="1200",
            elapsed="12000",
            waf_sig="bot-analysis, verified-bot.googlebot",
            proto="HTTP/3",
            bot_name="Googlebot",
        ),
        _ev("2026-12-20T10:01:15Z", cache="MISS", resp_bytes="800", elapsed="80000", waf_resp="406", waf_sig="SQLI"),
        _ev("2026-12-20T10:02:10Z", cache="HIT", resp_bytes="600", elapsed="4500", proto="1.1", is_ssl="false"),
        _ev("2026-12-20T10:03:25Z", cache="PASS", resp_bytes="500", elapsed="0", is_ipv6="false", waf="0"),
        _ev("2026-12-20T10:04:10Z", cache="HIT", resp_bytes="900", elapsed="15000", waf_sig="bot-analysis, xss"),
        _ev("2026-12-20T10:05:30Z", cache="MISS", resp_bytes="1100", elapsed="42000", proto="HTTP/3"),
        _ev("2026-12-20T10:06:40Z", cache="HIT", resp_bytes="700", elapsed="2500"),
        _ev("2026-12-20T10:07:50Z", cache="SYNTH", resp_bytes="300", elapsed="500", proto="QUIC"),
    ]
    events_b_short = [
        _ev(
            "2026-12-20T10:02:40Z",
            cache="MISS",
            resp_bytes="1500",
            elapsed="250000",
            waf_resp="406",
            waf_sig="SQLI",
            bot_name="Bingbot",
        ),
    ]
    events_b_badver = [
        _ev("2026-12-20T10:04:45Z", cache="MISS", resp_bytes="2000", elapsed="120000", waf_resp="406", waf_sig="XSS"),
    ]
    all_events = [*events_a, *events_b_short, *events_b_badver]

    with _isolated_chdb() as sess:
        bid_a, bid_short, bid_bad = str(uuid4()), str(uuid4()), str(uuid4())
        for bid, evs in ((bid_a, events_a), (bid_short, events_b_short), (bid_bad, events_b_badver)):
            _insert_publication(sess, bid, "request", state="visible")
            _insert_publication(sess, bid, "request_aggregate", state="visible")
            _insert_request_facts(sess, bid, evs, state="visible")
            _insert_status_aggregates(sess, bid, evs, state="visible")

        _insert_publication(sess, bid_a, "value_summary", state="visible")
        _insert_value_rollup(
            sess,
            bid_a,
            [ev for ev in events_a if not str(ev["timestamp"]).startswith("2026-12-20T10:01:")],
            state="visible",
        )
        _insert_publication(sess, bid_bad, "value_summary", state="visible")
        _insert_value_rollup(sess, bid_bad, events_b_badver, state="visible", semantic_version=3)

        monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)
        for start, end, interval in (
            ("2026-12-20T10:00:00Z", "2026-12-20T10:08:00Z", "1 minute"),
            ("2026-12-20T10:00:00Z", "2026-12-20T10:08:00Z", "1 hour"),
            ("2026-12-20T10:00:15Z", "2026-12-20T10:08:00Z", "1 minute"),
        ):
            req = ValueSummaryRequest(filters={}, chart_interval=interval)
            raw_client = _ChdbRealClient(sess)
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "0")
            raw_res = value_summary(_make_service(raw_client), req, start, end, sections=_ALL_VALUE_NO_IO)

            rollup_client = _ChdbRealClient(sess)
            monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
            rollup_res = value_summary(_make_service(rollup_client), req, start, end, sections=_ALL_VALUE_NO_IO)

            assert rollup_res.overview == raw_res.overview
            assert rollup_res.caching == raw_res.caching
            assert rollup_res.security == raw_res.security
            assert rollup_res.bots == raw_res.bots
            assert rollup_res.network == raw_res.network
            assert rollup_res.performance is not None and raw_res.performance is not None
            assert rollup_res.performance.avg_hit_latency_ms == raw_res.performance.avg_hit_latency_ms
            assert rollup_res.performance.avg_miss_latency_ms == raw_res.performance.avg_miss_latency_ms
            assert rollup_res.performance.cache_accel_factor == raw_res.performance.cache_accel_factor
            assert rollup_res.performance.total_requests == raw_res.performance.total_requests
            assert rollup_res.performance.latency_time_series == raw_res.performance.latency_time_series

            s_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
            e_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
            exp_hist: dict[int, int] = {}
            for ev in all_events:
                ev_dt = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00"))
                if s_dt <= ev_dt < e_dt and ev.get("elapsed") not in (None, ""):
                    slot = log_hist_slot_u16(float(ev["elapsed"]))
                    if slot is not None:
                        exp_hist[slot] = exp_hist.get(slot, 0) + 1
            exp_p50, exp_p95, exp_p99 = hist_percentiles_ms(exp_hist, (0.50, 0.95, 0.99))
            assert exp_p99 is not None
            assert rollup_res.performance.p99_latency_ms == round(exp_p99, 2)

            bkt_sql = next(sql for sql in rollup_client.calls if "value:rollup_buckets" in sql)
            edge_sql = next(sql for sql in rollup_client.calls if "value:rollup_edges" in sql)
            assert not any("value:combined_buckets" in sql for sql in rollup_client.calls)
            assert "AND NOT (" in bkt_sql
            assert "2026-12-20 10:01:00" in bkt_sql and "2026-12-20 10:03:00" in bkt_sql
            assert "2026-12-20 10:04:00" in bkt_sql and "2026-12-20 10:05:00" in bkt_sql
            assert "elapsed_hist" not in edge_sql
            assert "sumMapIf" not in edge_sql
            assert any("value:rollup_edges_hist" in sql for sql in rollup_client.calls)

            # Direct check on merged p50/p95/p99 via query_value_rollup_buckets.
            if interval == "1 minute" and start == "2026-12-20T10:00:00Z":
                ov_client = _ChdbRealClient(sess)
                ov_res = value_summary(_make_service(ov_client), req, start, end, sections={"overview"})
                assert ov_res.overview == raw_res.overview
                ov_edge_sql = next(sql for sql in ov_client.calls if "value:rollup_edges" in sql)
                assert "waf_blocked" in ov_edge_sql and "threats_cnt" not in ov_edge_sql

                captured_spans: list[tuple[tuple[datetime, datetime], ...]] = []

                def _direct_edge(spans: tuple[tuple[datetime, datetime], ...]) -> list[dict[str, Any]]:
                    captured_spans.append(spans)
                    preds = " OR ".join(
                        f"(event_timestamp >= toDateTime64('{_date_value(lo)}', 3, 'UTC') "
                        f"AND event_timestamp < toDateTime64('{_date_value(hi)}', 3, 'UTC'))"
                        for lo, hi in spans
                    )
                    sql = (
                        "SELECT toDateTime(intDiv(toUInt32(event_timestamp), 60) * 60, 'UTC') AS bucket, "
                        "count() AS total, "
                        "countIf(upper(custom_fields['cache']) LIKE 'HIT%') AS hit_cnt, "
                        "countIf(upper(custom_fields['cache']) LIKE 'MISS%') AS miss_cnt, "
                        "countIf(upper(custom_fields['cache']) = 'PASS') AS pass_cnt, "
                        "countIf(upper(custom_fields['cache']) = 'SYNTH') AS synth_cnt, "
                        "sumIf(toFloat64OrNull(custom_fields['elapsed']), upper(custom_fields['cache']) LIKE 'HIT%') AS sum_hit_elapsed, "
                        "countIf(toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL AND upper(custom_fields['cache']) LIKE 'HIT%') AS cnt_hit_elapsed, "
                        "sumIf(toFloat64OrNull(custom_fields['elapsed']), upper(custom_fields['cache']) LIKE 'MISS%') AS sum_miss_elapsed, "
                        "countIf(toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL AND upper(custom_fields['cache']) LIKE 'MISS%') AS cnt_miss_elapsed, "
                        "sumMapIf(map(toUInt16(if(isFinite(ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0)) AND ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0) > 0, "
                        "least(2047, greatest(1, toInt64(floor((log(if(isFinite(ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0)) AND ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0) > 0, ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0), 100.0) / 100.0) "
                        f"/ {math.log(600_000.0)!r}) * 672.0)) + 256)), 0)), toUInt64(1)), "
                        "toUInt8(toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL AND isFinite(ifNull(toFloat64OrNull(custom_fields['elapsed']), -1.0)))) AS elapsed_hist "
                        f"FROM request_facts WHERE service_id = '{_SVC}' AND ({preds}) GROUP BY bucket ORDER BY bucket"
                    )
                    return _ChdbRealClient(sess).execute(sql)

                direct = query_value_rollup_buckets(
                    _make_service(_ChdbRealClient(sess)),
                    s_dt,
                    e_dt,
                    60,
                    {"performance"},
                    edge_query_fn=_direct_edge,
                )
                assert direct is not None
                assert captured_spans == [
                    (
                        (datetime(2026, 12, 20, 10, 1, tzinfo=UTC), datetime(2026, 12, 20, 10, 3, tzinfo=UTC)),
                        (datetime(2026, 12, 20, 10, 4, tzinfo=UTC), datetime(2026, 12, 20, 10, 5, tzinfo=UTC)),
                    )
                ]
                assert direct.p50_ms == pytest.approx(exp_p50)
                assert direct.p95_ms == pytest.approx(exp_p95)
                assert direct.p99_ms == pytest.approx(exp_p99)

        # _reported_window_task falls back to raw facts when overlapping a gap span, and stays on rollup otherwise.
        monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
        for rep_start, rep_end, expect_src, expect_table in (
            ("2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z", "fact", "FROM request_facts"),
            ("2026-12-20T10:05:00Z", "2026-12-20T10:07:00Z", "projection", f"FROM {VALUE_SUMMARY_TABLE}"),
            ("2026-12-20T10:03:00Z", "2026-12-20T10:04:00Z", "projection", f"FROM {VALUE_SUMMARY_TABLE}"),
        ):
            monkeypatch.setattr(
                value_repo,
                "fetch_fastly_reported",
                lambda *_a, rs=rep_start, re_ts=rep_end, **_kw: {
                    "window_start": rs,
                    "window_end": re_ts,
                    "requests": 99,
                    "bandwidth_bytes": 9900,
                    "hit_requests": 50,
                },
            )
            rep_client = _ChdbRealClient(sess)
            rep_res = value_summary(
                _make_service(rep_client),
                ValueSummaryRequest(filters={}, chart_interval="1 hour"),
                "2026-12-20T10:00:00Z",
                "2026-12-20T10:08:00Z",
                sections={"overview"},
            )
            rs_dt = datetime.fromisoformat(rep_start.replace("Z", "+00:00"))
            re_dt = datetime.fromisoformat(rep_end.replace("Z", "+00:00"))
            expected_reqs = sum(
                1
                for ev in all_events
                if rs_dt <= datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00")) < re_dt
            )
            expected_bytes = sum(
                int(ev["resp_bytes"])
                for ev in all_events
                if rs_dt <= datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00")) < re_dt
            )
            rep_sql = next(sql for sql in rep_client.calls if "value:fastly_reported_window" in sql)
            assert expect_table in rep_sql
            assert rep_res.fastly_reported is not None
            assert rep_res.fastly_reported.logged_requests == expected_reqs
            assert rep_res.fastly_reported.logged_bandwidth_bytes == expected_bytes
            timings = {t["section"]: t for t in rep_res.section_timings}
            assert timings["value_summary.fastly_reported_window"]["source"] == expect_src


def test_value_rollup_logs_gap_stitching_and_fallbacks(caplog: pytest.LogCaptureFixture) -> None:
    import logging

    caplog.set_level(logging.INFO, logger="backend.high_scale.value_rollup")
    base = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)

    class _StubClient:
        def __init__(self, cov_rows: list[dict[str, Any]], bucket_rows: list[dict[str, Any]] | None = None) -> None:
            self._cov_rows = cov_rows
            self._bucket_rows = bucket_rows or []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "value:rollup_coverage" in sql:
                return self._cov_rows
            if "value:rollup_buckets" in sql:
                return self._bucket_rows
            return []

    gap_ts = int((base + timedelta(minutes=1)).timestamp())

    caplog.clear()
    assert (
        query_value_rollup_buckets(_make_service(_StubClient([])), base, base + timedelta(minutes=4), 60, {"overview"})
        is None
    )
    assert "reason=empty_coverage" in caplog.text

    caplog.clear()
    assert (
        query_value_rollup_buckets(
            _make_service(_StubClient([{"val_rows": 0, "covered_minutes": 0, "gap_minutes": 0, "gap_buckets": []}])),
            base,
            base + timedelta(minutes=4),
            60,
            {"overview"},
        )
        is None
    )
    assert "reason=no_rollup_rows" in caplog.text

    caplog.clear()
    assert (
        query_value_rollup_buckets(
            _make_service(_StubClient([{"val_rows": 2, "covered_minutes": 2, "gap_minutes": 3, "gap_buckets": []}])),
            base,
            base + timedelta(minutes=4),
            60,
            {"overview"},
            edge_query_fn=lambda _edges: [],
        )
        is None
    )
    assert "reason=gap_limit_exceeded" in caplog.text and "gap_minutes=3" in caplog.text

    caplog.clear()
    res = query_value_rollup_buckets(
        _make_service(
            _StubClient(
                [{"val_rows": 3, "covered_minutes": 3, "gap_minutes": 1, "gap_buckets": [gap_ts]}],
                [{"bucket": "2026-12-20 10:00:00", "total": 1}],
            )
        ),
        base,
        base + timedelta(minutes=4),
        60,
        {"overview"},
        edge_query_fn=lambda _edges: [],
    )
    assert res is not None
    assert "reason=stitching_gaps" in caplog.text
    assert "gap_minutes=1" in caplog.text and "2026-12-20T10:01:00+00:00" in caplog.text

    caplog.clear()
    assert (
        query_value_rollup_buckets(
            _make_service(
                _StubClient([{"val_rows": 3, "covered_minutes": 3, "gap_minutes": 0, "gap_buckets": []}], [])
            ),
            base,
            base + timedelta(minutes=4),
            60,
            {"overview"},
        )
        is None
    )
    assert "reason=empty_rollup_buckets" in caplog.text


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rollup_edges_narrow_histogram_matches_summapif_across_analyzer_modes(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    import threading

    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 0.0)
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")

    def _ev(ts: str, *, cache: str, elapsed: str) -> dict[str, Any]:
        return {
            "timestamp": ts,
            "url": f"/p/{ts}",
            "cache": cache,
            "status": "200",
            "resp_bytes": "1000",
            "elapsed": elapsed,
        }

    covered_events = [
        _ev("2026-12-20T10:00:10Z", cache="HIT", elapsed="4000"),
        _ev("2026-12-20T10:02:10Z", cache="MISS", elapsed="85000"),
    ]
    edge_and_gap_events = [
        _ev("2026-12-20T10:01:02Z", cache="HIT", elapsed="0"),
        _ev("2026-12-20T10:01:05Z", cache="HIT", elapsed="-5"),
        _ev("2026-12-20T10:01:10Z", cache="HIT", elapsed="50"),
        _ev("2026-12-20T10:01:15Z", cache="MISS", elapsed="100"),
        _ev("2026-12-20T10:01:20Z", cache="PASS", elapsed="123456.78"),
        _ev("2026-12-20T10:01:25Z", cache="MISS", elapsed="999999999"),
        _ev("2026-12-20T10:01:30Z", cache="HIT", elapsed=""),
        _ev("2026-12-20T10:01:35Z", cache="HIT", elapsed="not-a-num"),
        _ev("2026-12-20T10:01:40Z", cache="HIT", elapsed="inf"),
        _ev("2026-12-20T10:01:45Z", cache="HIT", elapsed="-inf"),
        _ev("2026-12-20T10:01:50Z", cache="HIT", elapsed="nan"),
        _ev("2026-12-20T10:03:05Z", cache="MISS", elapsed="5000"),
    ]
    all_events = [*covered_events, *edge_and_gap_events]

    class _AnalyzerLockedClient(_ChdbRealClient):
        def __init__(self, sess: Any, analyzer_mode: int) -> None:
            super().__init__(sess)
            self._lock = threading.Lock()
            self._analyzer_mode = analyzer_mode

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            bound = _bind_sql(sql, dict(params or {}))
            with self._lock:
                raw = str(
                    self.sess.query(f"{bound} SETTINGS enable_analyzer = {self._analyzer_mode}", "JSONEachRow")
                ).splitlines()
            return [json.loads(line) for line in raw if line.strip()]

    with _isolated_chdb() as sess:
        bid_cov, bid_gap = str(uuid4()), str(uuid4())
        for bid, evs in ((bid_cov, covered_events), (bid_gap, edge_and_gap_events)):
            _insert_publication(sess, bid, "request", state="visible")
            _insert_publication(sess, bid, "request_aggregate", state="visible")
            _insert_request_facts(sess, bid, evs, state="visible")
            _insert_status_aggregates(sess, bid, evs, state="visible")
        _insert_publication(sess, bid_cov, "value_summary", state="visible")
        _insert_value_rollup(sess, bid_cov, covered_events, state="visible")

        start, end = "2026-12-20T10:00:00Z", "2026-12-20T10:03:30Z"
        s_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
        e_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
        req = ValueSummaryRequest(filters={}, chart_interval="1 minute")

        narrow_client = _AnalyzerLockedClient(sess, enable_analyzer)
        narrow_res = value_summary(_make_service(narrow_client), req, start, end, sections={"performance"})
        assert narrow_res.performance is not None
        assert any("value:rollup_edges_hist" in sql for sql in narrow_client.calls)
        edge_sql = next(sql for sql in narrow_client.calls if "value:rollup_edges" in sql)
        assert "sumMapIf" not in edge_sql and "elapsed_hist" not in edge_sql

        el_expr = "toFloat64OrNull(custom_fields['elapsed'])"
        el_nonnull = f"ifNull({el_expr}, -1.0)"
        el_pos_finite = f"(isFinite({el_nonnull}) AND {el_nonnull} > 0)"
        slot_sql = (
            f"toUInt16(if({el_pos_finite}, "
            f"least(2047, greatest(1, toInt64(floor((log(if({el_pos_finite}, {el_nonnull}, 100.0) / 100.0) "
            f"/ {math.log(600_000.0)!r}) * 672.0)) + 256)), 0))"
        )
        hist_cond = f"toUInt8({el_expr} IS NOT NULL AND isFinite({el_nonnull}))"
        spans_pred = (
            "(event_timestamp >= toDateTime64('2026-12-20 10:01:00.000', 3, 'UTC') "
            "AND event_timestamp < toDateTime64('2026-12-20 10:02:00.000', 3, 'UTC')) OR "
            "(event_timestamp >= toDateTime64('2026-12-20 10:03:00.000', 3, 'UTC') "
            "AND event_timestamp < toDateTime64('2026-12-20 10:03:30.000', 3, 'UTC'))"
        )
        ref_sql = (
            "SELECT toDateTime(intDiv(toUInt32(event_timestamp), 60) * 60, 'UTC') AS bucket, "
            f"sumMapIf(map({slot_sql}, toUInt64(1)), {hist_cond}) AS elapsed_hist "
            f"FROM request_facts WHERE service_id = '{_SVC}' AND ({spans_pred}) GROUP BY bucket ORDER BY bucket"
        )
        ref_rows = _AnalyzerLockedClient(sess, enable_analyzer).execute(ref_sql)
        ref_by_bucket = {
            r["bucket"]: {int(k): int(v) for k, v in (r["elapsed_hist"] or {}).items() if int(v) > 0} for r in ref_rows
        }
        hist_sql = next(sql for sql in narrow_client.calls if "value:rollup_edges_hist" in sql)
        narrow_rows = _AnalyzerLockedClient(sess, enable_analyzer).execute(
            hist_sql,
            {
                "service_id": _SVC,
                "edge_0_s": datetime(2026, 12, 20, 10, 3, tzinfo=UTC),
                "edge_0_e": datetime(2026, 12, 20, 10, 3, 30, tzinfo=UTC),
                "edge_1_s": datetime(2026, 12, 20, 10, 1, tzinfo=UTC),
                "edge_1_e": datetime(2026, 12, 20, 10, 2, tzinfo=UTC),
            },
        )
        narrow_by_bucket: dict[str, dict[int, int]] = {}
        for nr in narrow_rows:
            bkt = narrow_by_bucket.setdefault(nr["bucket"], {})
            bkt[int(nr["slot"])] = bkt.get(int(nr["slot"]), 0) + int(nr["cnt"])
        assert narrow_by_bucket == ref_by_bucket

        exp_hist: dict[int, int] = {}
        for ev in all_events:
            ev_dt = datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00"))
            if s_dt <= ev_dt < e_dt and ev.get("elapsed") not in (None, ""):
                try:
                    val = float(ev["elapsed"])
                except ValueError:
                    continue
                slot = log_hist_slot_u16(val)
                if slot is not None:
                    exp_hist[slot] = exp_hist.get(slot, 0) + 1
        ref_merged = merge_elapsed_hist(ref_rows)
        for ev in covered_events:
            slot = log_hist_slot_u16(float(ev["elapsed"]))
            assert slot is not None
            ref_merged[slot] = ref_merged.get(slot, 0) + 1
        assert ref_merged == exp_hist
        ref_p50, ref_p95, ref_p99 = hist_percentiles_ms(ref_merged, (0.50, 0.95, 0.99))
        exp_p50, exp_p95, exp_p99 = hist_percentiles_ms(exp_hist, (0.50, 0.95, 0.99))
        assert (ref_p50, ref_p95, ref_p99) == (exp_p50, exp_p95, exp_p99)
        assert exp_p99 is not None
        assert narrow_res.performance.p99_latency_ms == round(exp_p99, 2)

        # Non-performance section skips value:rollup_edges_hist.
        ov_client = _AnalyzerLockedClient(sess, enable_analyzer)
        value_summary(_make_service(ov_client), req, start, end, sections={"overview"})
        assert not any("value:rollup_edges_hist" in sql for sql in ov_client.calls)


def test_value_rollup_result_marks_approx_only_when_p99_from_hist() -> None:
    def _handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "value:rollup_coverage" in sql:
            return [{"val_rows": 1, "covered_minutes": 1, "gap_minutes": 0, "gap_buckets": []}]
        if "value:rollup_buckets" in sql:
            return [{"bucket": "2026-12-20 10:00:00", "total": 10, "elapsed_hist": {300: 10}}]
        return []

    svc = _make_service(SimpleNamespace(execute=_handler))
    start_dt = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 20, 10, 1, tzinfo=UTC)
    perf_res = query_value_rollup_buckets(svc, start_dt, end_dt, 60, {"performance"})
    assert perf_res is not None and perf_res.p99_ms is not None and perf_res.approx is True
    ov_res = query_value_rollup_buckets(svc, start_dt, end_dt, 60, {"overview"})
    assert ov_res is not None and ov_res.p99_ms is None and ov_res.approx is False
