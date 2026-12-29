"""Unit and chDB parity tests for ``performance_minute_dimensions_v2`` read routing and dual-write."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import (
    PERFORMANCE_DIMENSIONS_TABLE,
    PERFORMANCE_DIMENSIONS_V2_TABLE,
    perf_dims_v2_dual_write_enabled,
    perf_dims_v2_read_enabled,
    performance_dimensions_read_table,
)
from backend.high_scale import performance as hs_perf
from backend.high_scale.archive import HighScaleBatch, PartialInsert
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.ingest_controller.service import AggregateBatchAdapter
from backend.models.analytics import PerformanceRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_BARE_V1_RE = re.compile(r"\bperformance_minute_dimensions\b")
_V2_RE = re.compile(r"\bperformance_minute_dimensions_v2\b")
_SERVICE_ID = "svc-perf-v2"


@pytest.fixture(autouse=True)
def _stub_asn_names(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import fos_client

    monkeypatch.setattr(fos_client, "get_asn_names", lambda _service_id, _asns: {})


def _clear_perf_memo() -> None:
    hs_perf._perf_memo.cache.clear()
    hs_perf._perf_memo._telemetry_cache.clear()


class _RecordingClient:
    def __init__(self, handler: Any = None, *, real_ch: bool = False) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        if real_ch:
            self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        if self._handler is not None:
            return self._handler(sql, bound)
        return []


def _capture_read_site_sqls() -> dict[str, list[str]]:
    start = "2026-12-20T01:00:00Z"
    end = "2026-12-20T02:00:00Z"
    edges = hs_perf._MinuteEdges(
        "service_id={service_id:String} AND event_timestamp >= {edge_start:DateTime64(3)} "
        "AND event_timestamp < {start:DateTime64(3)}",
        {
            "edge_start": datetime(2026, 12, 20, 0, 59, 30, tzinfo=UTC),
            "start": datetime(2026, 12, 20, 1, 0, tzinfo=UTC),
        },
    )
    epoch_pairs = [(1766192400, 1766194200)]
    out: dict[str, list[str]] = {}

    def _run(name: str, fn: Any) -> None:
        client = _RecordingClient()
        fn(make_ch_test_service(client, _SERVICE_ID, b""))
        out[name] = [sql for sql, _ in client.calls]

    _run(
        "legacy_dim_windows_single",
        lambda s: hs_perf._legacy_dim_windows(s, start, end, dimensions=["url"]),
    )
    _run(
        "legacy_dim_windows_multi",
        lambda s: hs_perf._legacy_dim_windows(s, start, end, dimensions=["url", "asn"]),
    )
    _run(
        "hybrid_dim_percentile_rows",
        lambda s: hs_perf._hybrid_dim_percentile_rows(
            s,
            marker="top_urls_fallback",
            dimension="url",
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            min_requests=5,
            epoch_pairs=epoch_pairs,
        ),
    )
    _run(
        "hybrid_dim_percentile_batch",
        lambda s: hs_perf._hybrid_dim_percentile_batch(
            s,
            dimensions=["url", "asn"],
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            epoch_pairs=epoch_pairs,
        ),
    )
    _run(
        "projection_percentile_batch_no_edges",
        lambda s: hs_perf._projection_percentile_batch(
            s,
            dimensions=["url", "asn"],
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
        ),
    )
    _run(
        "projection_percentile_batch_with_edges",
        lambda s: hs_perf._projection_percentile_batch(
            s,
            dimensions=["url", "asn"],
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            edges=edges,
        ),
    )
    _run(
        "projection_percentile_batch_no_legacy_no_edges",
        lambda s: hs_perf._projection_percentile_batch(
            s,
            dimensions=["url", "asn"],
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            include_legacy=False,
        ),
    )
    _run(
        "projection_percentile_batch_no_legacy_with_edges",
        lambda s: hs_perf._projection_percentile_batch(
            s,
            dimensions=["url", "asn"],
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            edges=edges,
            include_legacy=False,
        ),
    )
    _run(
        "projection_percentile_rows",
        lambda s: hs_perf._projection_percentile_rows(
            s,
            marker="top_urls",
            dimension="url",
            start_time=start,
            end_time=end,
            sort_column="p50_ms",
            min_requests=5,
            fallback_to_facts=False,
        ),
    )
    return out


def test_perf_dims_v2_flags_default_off_and_recognize_truthy_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    assert perf_dims_v2_dual_write_enabled() is False
    assert perf_dims_v2_read_enabled() is False
    assert performance_dimensions_read_table() == PERFORMANCE_DIMENSIONS_TABLE == "performance_minute_dimensions"
    assert PERFORMANCE_DIMENSIONS_V2_TABLE == "performance_minute_dimensions_v2"

    for truthy in ("1", "true", "TRUE", "yes", "on"):
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", truthy)
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", truthy)
        assert perf_dims_v2_dual_write_enabled() is True
        assert perf_dims_v2_read_enabled() is True
        assert performance_dimensions_read_table() == PERFORMANCE_DIMENSIONS_V2_TABLE

    for falsy in ("", "0", "false", "no", "off"):
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", falsy)
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", falsy)
        assert perf_dims_v2_dual_write_enabled() is False
        assert perf_dims_v2_read_enabled() is False
        assert performance_dimensions_read_table() == PERFORMANCE_DIMENSIONS_TABLE


def test_all_perf_dims_read_sites_switch_cleanly_between_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    off = _capture_read_site_sqls()

    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    on = _capture_read_site_sqls()

    expected_min_refs = {
        "legacy_dim_windows_single": 1,
        "legacy_dim_windows_multi": 1,
        "hybrid_dim_percentile_rows": 1,
        "hybrid_dim_percentile_batch": 1,
        "projection_percentile_batch_no_edges": 2,
        "projection_percentile_batch_with_edges": 2,
        "projection_percentile_batch_no_legacy_no_edges": 1,
        "projection_percentile_batch_no_legacy_with_edges": 1,
        "projection_percentile_rows": 1,
    }
    assert set(off) == set(on) == set(expected_min_refs)
    for name, min_refs in expected_min_refs.items():
        off_sqls = off[name]
        on_sqls = on[name]
        assert len(off_sqls) == len(on_sqls) >= 1, name
        off_joined = "\n".join(off_sqls)
        on_joined = "\n".join(on_sqls)
        assert not _V2_RE.search(off_joined), name
        assert not _BARE_V1_RE.search(on_joined), name
        assert len(_BARE_V1_RE.findall(off_joined)) >= min_refs, name
        assert len(_V2_RE.findall(on_joined)) == len(_BARE_V1_RE.findall(off_joined)), name
        assert _BARE_V1_RE.sub(PERFORMANCE_DIMENSIONS_V2_TABLE, off_joined) == on_joined, name


def test_perf_memo_key_separates_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_perf_memo()
    monkeypatch.setattr(hs_perf, "_HS_PERF_CACHE_TTL", 60.0)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if PERFORMANCE_DIMENSIONS_V2_TABLE in sql:
            return [
                {
                    "value": "/v2",
                    "req_count": 20,
                    "avg_ms": 2.0,
                    "p50_ms": 2.0,
                    "p95_ms": 3.0,
                    "p99_ms": 4.0,
                    "legacy_rows": 0,
                }
            ]
        return [
            {
                "value": "/v1",
                "req_count": 10,
                "avg_ms": 1.0,
                "p50_ms": 1.0,
                "p95_ms": 2.0,
                "p99_ms": 3.0,
                "legacy_rows": 0,
            }
        ]

    client = _RecordingClient(_handler)
    service = make_ch_test_service(client, _SERVICE_ID, b"")
    req = PerformanceRequest(sort_by="p50")

    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    v1_res = hs_perf.performance_aggregates(
        service, req, "2026-12-20T01:00:00Z", "2026-12-20T02:00:00Z", sections={"top_urls"}
    )
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    v2_res = hs_perf.performance_aggregates(
        service, req, "2026-12-20T01:00:00Z", "2026-12-20T02:00:00Z", sections={"top_urls"}
    )
    assert [r.url for r in v1_res.top_urls] == ["/v1"]
    assert [r.url for r in v2_res.top_urls] == ["/v2"]
    assert len(client.calls) == 2
    assert PERFORMANCE_DIMENSIONS_V2_TABLE not in client.calls[0][0]
    assert PERFORMANCE_DIMENSIONS_V2_TABLE in client.calls[1][0]


class _PerfDualWriteClient:
    def __init__(
        self,
        *,
        existing_pub: dict[str, Any] | None = None,
        counts: dict[str, list[int]] | None = None,
    ) -> None:
        self.events: list[str] = []
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.deleted: list[tuple[str, str]] = []
        self.existing_pub = existing_pub
        self.counts = {k: list(v) for k, v in (counts or {}).items()}
        self.table_inserts: dict[str, tuple[list[str], list[tuple[Any, ...]]]] = {}
        self.pub_versions: list[tuple[str, int]] = []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if table == "high_scale_batch_publications":
            state = str(rows[0][8])
            version = int(rows[0][9])
            self.events.append(f"pub:{state}:v{version}")
            self.pub_versions.append((state, version))
            return
        self.events.append(table)
        cols, prev = self.table_inserts.get(table, (list(columns), []))
        prev.extend(rows)
        self.table_inserts[table] = (cols, prev)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self.events.append(f"delete:{table}")
        self.deleted.append((table, batch_id))

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str) -> None:  # noqa: ARG002
        self.events.append(f"delete_derived:{table}")

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, dict(params or {})))
        if "FROM high_scale_batch_publications" in sql:
            return [] if self.existing_pub is None else [self.existing_pub]
        if "SELECT count() AS row_count" in sql:
            target = sql.split("`")[1]
            self.events.append(f"count:{target}")
            return [{"row_count": self.counts[target].pop(0)}]
        return []


def _make_perf_dims_batch() -> HighScaleBatch:
    bucket = datetime.now(UTC).replace(minute=10, second=0, microsecond=0).isoformat()
    return HighScaleBatch(
        batch_id="b-perf-dual-1",
        service_id="svc-1",
        domain="performance_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": bucket,
                "dimension": "url",
                "value": "/home",
                "requests": 10,
                "latency_count": 10,
                "latency_sum_ms": 10_000.0,
                "latency_p50_ms": 1000.0,
                "latency_p95_ms": 1500.0,
                "latency_p99_ms": 2000.0,
                "latency_min_us": 500.0,
                "latency_max_us": 2000.0,
                "latency_sk_v": [1000.0, 2000.0],
                "latency_sk_w": [8, 2],
                "semantic_version": 2,
            },
            {
                "bucket_start": bucket,
                "dimension": "asn",
                "value": "64500",
                "requests": 12,
                "latency_count": 12,
                "latency_sum_ms": 12_000.0,
                "latency_p50_ms": 1000.0,
                "latency_p95_ms": 1500.0,
                "latency_p99_ms": 2000.0,
                "latency_sk_v": [1000.0],
                "latency_sk_w": [12],
            },
        ),
    )


def test_aggregate_batch_adapter_perf_dims_dual_write_flag_off_has_zero_v2_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
    client = _PerfDualWriteClient(counts={PERFORMANCE_DIMENSIONS_TABLE: [2]})
    receipt = AggregateBatchAdapter(client).insert(_make_perf_dims_batch())

    assert receipt.rows_inserted == 2
    assert PERFORMANCE_DIMENSIONS_V2_TABLE not in client.table_inserts
    assert all(PERFORMANCE_DIMENSIONS_V2_TABLE not in sql for sql, _ in client.executed)
    assert client.events == [
        "pub:pending:v1",
        PERFORMANCE_DIMENSIONS_TABLE,
        f"count:{PERFORMANCE_DIMENSIONS_TABLE}",
        "pub:visible:v2",
    ]


def test_aggregate_batch_adapter_perf_dims_dual_write_flag_on_mirrors_and_verifies_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "1")
    client = _PerfDualWriteClient(counts={PERFORMANCE_DIMENSIONS_TABLE: [2], PERFORMANCE_DIMENSIONS_V2_TABLE: [2]})
    receipt = AggregateBatchAdapter(client).insert(_make_perf_dims_batch())

    assert receipt.rows_inserted == 2
    assert client.table_inserts[PERFORMANCE_DIMENSIONS_TABLE] == client.table_inserts[PERFORMANCE_DIMENSIONS_V2_TABLE]
    assert client.events == [
        "pub:pending:v1",
        PERFORMANCE_DIMENSIONS_TABLE,
        f"count:{PERFORMANCE_DIMENSIONS_TABLE}",
        PERFORMANCE_DIMENSIONS_V2_TABLE,
        f"count:{PERFORMANCE_DIMENSIONS_V2_TABLE}",
        "pub:visible:v2",
    ]


def test_aggregate_batch_adapter_perf_dims_dual_write_partial_insert_cleans_up_and_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "true")
    client = _PerfDualWriteClient(counts={PERFORMANCE_DIMENSIONS_TABLE: [2], PERFORMANCE_DIMENSIONS_V2_TABLE: [1]})
    with pytest.raises(PartialInsert) as exc_info:
        AggregateBatchAdapter(client).insert(_make_perf_dims_batch())

    assert exc_info.value.rows_inserted == 1
    assert len(client.deleted) == 1
    assert client.deleted[0][0] == PERFORMANCE_DIMENSIONS_TABLE
    assert all(state != "visible" for state, _ in client.pub_versions)


def _init_chdb(tmp_path: Path) -> Any:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")
    for fname in ("publication_schema.sql", "request_schema.sql", "performance_schema.sql"):
        ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for stmt in ddl.split(";"):
            lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
            cleaned = "\n".join(lines).strip()
            if cleaned:
                db.query(cleaned)
    return db


def _seed_perf_chdb(db: Any, *, table: str, batch_id: str, start: datetime) -> None:
    ts = start.strftime("%Y-%m-%d %H:%M:%S")
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{batch_id}', '{_SERVICE_ID}', 'request', '1', 'd', 12, 12, 1, 'visible', 1, toDateTime64('{ts}.000', 3, 'UTC')), "
        f"('{batch_id}', '{_SERVICE_ID}', 'performance_dimensions', '1', 'd', 2, 2, 1, 'visible', 1, toDateTime64('{ts}.000', 3, 'UTC'))"
    )
    db.query(
        f"INSERT INTO {table} "
        "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
        "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
        "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SERVICE_ID}', toDateTime('{ts}', 'UTC'), 'url', '/api', 12, 12, 24000.0, "
        f"1500.0, 3000.0, 3500.0, 1000.0, 3500.0, CAST([1000.0, 2500.0], 'Array(Float64)'), "
        f"CAST([6, 6], 'Array(UInt32)'), 2, toUUID('{batch_id}'), 'visible'), "
        f"('{_SERVICE_ID}', toDateTime('{ts}', 'UTC'), 'asn', '64500', 12, 12, 24000.0, "
        f"1500.0, 3000.0, 3500.0, 1000.0, 3500.0, CAST([1000.0, 2500.0], 'Array(Float64)'), "
        f"CAST([6, 6], 'Array(UInt32)'), 2, toUUID('{batch_id}'), 'visible')"
    )


def _insert_legacy_row(db: Any, *, table: str, batch_id: str, ts: datetime) -> None:
    leg_ts = ts.strftime("%Y-%m-%d %H:%M:%S")
    db.query(
        f"INSERT INTO {table} "
        "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
        "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
        "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SERVICE_ID}', toDateTime('{leg_ts}', 'UTC'), 'url', '/leg', 2, 2, 2000.0, "
        f"1000.0, 1000.0, 1000.0, 1000.0, 1000.0, CAST([1000.0], 'Array(Float64)'), "
        f"CAST([2], 'Array(UInt32)'), 1, toUUID('{batch_id}'), 'visible')"
    )


def test_chdb_parity_v1_vs_v2_only_tables(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pytest.importorskip("chdb.session")
    start = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    end = start + timedelta(hours=1)
    leg_ts = start + timedelta(minutes=1)
    bid = str(uuid4())
    req = PerformanceRequest(sort_by="p95")

    def _run_for(sub: str, table: str, flag: bool) -> tuple[dict[str, Any], list[str]]:
        _clear_perf_memo()
        db = _init_chdb(tmp_path / sub)
        try:
            _seed_perf_chdb(db, table=table, batch_id=bid, start=start)
            calls: list[str] = []

            class _RealEmbedded(EmbeddedInsightClient):
                def __init__(self, session: Any) -> None:
                    super().__init__(session)
                    self._http = SimpleNamespace(_transport=object())

                def execute(
                    self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
                ) -> list[dict[str, Any]]:
                    calls.append(sql)
                    return super().execute(sql, params or {}, settings=settings)

            if flag:
                monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
            else:
                monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
            svc = make_ch_test_service(_RealEmbedded(db), _SERVICE_ID, b"")
            batch_res = hs_perf.performance_aggregates(
                svc, req, start.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"}
            )
            single_res = hs_perf._projection_percentile_rows(
                svc,
                marker="top_urls",
                dimension="url",
                start_time=start.isoformat(),
                end_time=end.isoformat(),
                sort_column="p95_ms",
                min_requests=5,
                fallback_to_facts=False,
            )
            _insert_legacy_row(db, table=table, batch_id=bid, ts=leg_ts)
            legacy_windows = hs_perf._legacy_dim_windows(svc, start.isoformat(), end.isoformat(), dimensions=["url"])
            epoch_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in legacy_windows]
            hybrid_single = hs_perf._hybrid_dim_percentile_rows(
                svc,
                marker="top_urls_fallback",
                dimension="url",
                start_time=start.isoformat(),
                end_time=end.isoformat(),
                sort_column="p95_ms",
                min_requests=5,
                epoch_pairs=epoch_pairs,
            )
            hybrid_batch = hs_perf._hybrid_dim_percentile_batch(
                svc,
                dimensions=["url", "asn"],
                start_time=start.isoformat(),
                end_time=end.isoformat(),
                sort_column="p95_ms",
                epoch_pairs=epoch_pairs,
            )
            payload = {
                "top_urls": [r.model_dump() for r in batch_res.top_urls],
                "top_asns": [r.model_dump() for r in batch_res.top_asns],
                "single_url_rows": single_res,
                "legacy_windows": [(lo.isoformat(), hi.isoformat()) for lo, hi in legacy_windows],
                "hybrid_single": hybrid_single,
                "hybrid_batch": hybrid_batch,
            }
            return payload, calls
        finally:
            db.close()

    off_payload, off_calls = _run_for("v1", PERFORMANCE_DIMENSIONS_TABLE, False)
    on_payload, on_calls = _run_for("v2", PERFORMANCE_DIMENSIONS_V2_TABLE, True)

    assert not any(_V2_RE.search(sql) for sql in off_calls)
    assert not any(_BARE_V1_RE.search(sql) for sql in on_calls)
    assert any(_V2_RE.search(sql) for sql in on_calls)
    assert [r["url"] for r in off_payload["top_urls"]] == ["/api"]
    assert [r["asn"] for r in off_payload["top_asns"]] == [64500]
    assert len(off_payload["legacy_windows"]) == 1
    assert [r["value"] for r in off_payload["hybrid_single"]] == ["/api"]
    assert [r["value"] for r in off_payload["hybrid_batch"]["url"]] == ["/api"]
    assert [r["value"] for r in off_payload["hybrid_batch"]["asn"]] == ["64500"]
    assert on_payload == off_payload


def test_aggregate_batch_adapter_perf_dims_skips_v1_only_when_flag_false_and_v2_read_write_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "true")
    client = _PerfDualWriteClient(counts={PERFORMANCE_DIMENSIONS_V2_TABLE: [2]})

    receipt = AggregateBatchAdapter(client).insert(_make_perf_dims_batch())

    assert receipt.rows_inserted == 2
    assert PERFORMANCE_DIMENSIONS_TABLE not in client.table_inserts
    assert PERFORMANCE_DIMENSIONS_V2_TABLE in client.table_inserts
    assert all(f"`{PERFORMANCE_DIMENSIONS_TABLE}`" not in sql for sql, _ in client.executed)
    assert client.events == [
        "pub:pending:v1",
        PERFORMANCE_DIMENSIONS_V2_TABLE,
        f"count:{PERFORMANCE_DIMENSIONS_V2_TABLE}",
        "pub:visible:v2",
    ]


@pytest.mark.parametrize(
    ("v2_dual_write", "v2_read"),
    [("false", "true"), ("true", "false"), ("false", "false")],
)
def test_aggregate_batch_adapter_perf_dims_keeps_v1_write_if_v2_not_both_enabled(
    monkeypatch: pytest.MonkeyPatch,
    v2_dual_write: str,
    v2_read: str,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", v2_dual_write)
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", v2_read)
    counts = {PERFORMANCE_DIMENSIONS_TABLE: [2]}
    if v2_dual_write == "true":
        counts[PERFORMANCE_DIMENSIONS_V2_TABLE] = [2]
    client = _PerfDualWriteClient(counts=counts)

    receipt = AggregateBatchAdapter(client).insert(_make_perf_dims_batch())

    assert receipt.rows_inserted == 2
    assert PERFORMANCE_DIMENSIONS_TABLE in client.table_inserts


@pytest.mark.parametrize("analyzer", [0, 1])
def test_hybrid_dim_percentile_batch_two_stage_eligible_parity_chdb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    leg_start = start + timedelta(minutes=1)
    leg_end = start + timedelta(minutes=2)
    end = start + timedelta(minutes=10)
    bid = str(uuid4())
    ts_proj = start.strftime("%Y-%m-%d %H:%M:%S")
    ts_leg = leg_start.strftime("%Y-%m-%d %H:%M:%S")

    db = _init_chdb(tmp_path / f"hybrid-a{analyzer}")
    try:
        db.query(f"SET enable_analyzer={analyzer}")
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
            f"('{bid}', '{_SERVICE_ID}', 'request', '1', 'd', 20, 20, 1, 'visible', 1, toDateTime64('{ts_proj}.000', 3, 'UTC')), "
            f"('{bid}', '{_SERVICE_ID}', 'performance_dimensions', '1', 'd', 6, 6, 1, 'visible', 1, toDateTime64('{ts_proj}.000', 3, 'UTC'))"
        )
        # /split-ok: 3 proj + 3 facts = 6 (> 5); /split-low: 2 proj + 2 facts = 4 (<= 5);
        # /proj-only: 8 proj (> 5); ASN 64500: 6 proj + 6 facts = 12 (> 10); ASN 64501: 5 proj + 4 facts = 9 (<= 10).
        db.query(
            "INSERT INTO performance_minute_dimensions "
            "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'url', '/split-ok', 3, 3, 6000.0, 2000.0, 2000.0, 2000.0, 1000.0, 3000.0, CAST([1000.0, 2000.0, 3000.0], 'Array(Float64)'), CAST([1, 1, 1], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible'), "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'url', '/split-low', 2, 2, 2000.0, 1000.0, 1000.0, 1000.0, 1000.0, 1000.0, CAST([1000.0], 'Array(Float64)'), CAST([2], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible'), "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'url', '/proj-only', 8, 8, 24000.0, 3000.0, 3000.0, 3000.0, 3000.0, 3000.0, CAST([3000.0], 'Array(Float64)'), CAST([8], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible'), "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'url', '/one-hit-proj', 1, 1, 90000.0, 90000.0, 90000.0, 90000.0, 90000.0, 90000.0, CAST([90000.0], 'Array(Float64)'), CAST([1], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible'), "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'asn', '64500', 6, 6, 12000.0, 2000.0, 2000.0, 2000.0, 2000.0, 2000.0, CAST([2000.0], 'Array(Float64)'), CAST([6], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible'), "
            f"('{_SERVICE_ID}', toDateTime('{ts_proj}', 'UTC'), 'asn', '64501', 5, 5, 10000.0, 2000.0, 2000.0, 2000.0, 2000.0, 2000.0, CAST([2000.0], 'Array(Float64)'), CAST([5], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible')"
        )
        fact_rows = [
            ("/split-ok", "64500", "0.004"),
            ("/split-ok", "64500", "0.005"),
            ("/split-ok", "64500", "0.006"),
            ("/split-low", "64500", "0.007"),
            ("/split-low", "64500", "0.008"),
            ("/one-hit-fact", "64500", "0.090"),
            ("/neither-low", "64501", "0.050"),
            ("/neither-low", "64501", "0.051"),
            ("/neither-low", "64501", "0.052"),
            ("/neither-low", "64501", "0.053"),
            ("/null-elapsed", "64500", ""),
        ]
        vals = [
            f"('{_SERVICE_ID}', toDateTime64('{ts_leg}.{idx:03d}', 3, 'UTC'), toUUID('{uuid4()}'), "
            f"'{url}', map('asn', '{asn}', 'elapsed', '{elapsed}'), toUUID('{bid}'), 'visible')"
            for idx, (url, asn, elapsed) in enumerate(fact_rows)
        ]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_timestamp, event_id, url, custom_fields, batch_id, publication_state) "
            f"VALUES {', '.join(vals)}"
        )

        calls: list[str] = []

        class _RealEmbedded(EmbeddedInsightClient):
            def __init__(self, session: Any) -> None:
                super().__init__(session)
                self._http = SimpleNamespace(_transport=object())

            def execute(
                self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
            ) -> list[dict[str, Any]]:
                calls.append(sql)
                return super().execute(sql, params or {}, settings=settings)

        svc = make_ch_test_service(_RealEmbedded(db), _SERVICE_ID, b"")
        epoch_pairs = [(int(leg_start.timestamp()), int(leg_end.timestamp()))]
        batch = hs_perf._hybrid_dim_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
        )
        ref_url = hs_perf._hybrid_dim_percentile_rows(
            svc,
            marker="top_urls_fallback",
            dimension="url",
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            min_requests=5,
            epoch_pairs=epoch_pairs,
        )
        ref_asn = hs_perf._hybrid_dim_percentile_rows(
            svc,
            marker="top_asns_fallback",
            dimension="asn",
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            min_requests=10,
            epoch_pairs=epoch_pairs,
        )
    finally:
        db.close()

    assert [{k: v for k, v in r.items() if k != "dimension"} for r in batch["url"]] == ref_url
    assert [{k: v for k, v in r.items() if k != "dimension"} for r in batch["asn"]] == ref_asn
    assert [r["value"] for r in batch["url"]] == ["/proj-only", "/split-ok"]
    assert [r["value"] for r in batch["asn"]] == ["64500"]
    elig_sql = next(sql for sql in calls if "perf:top_dims_eligible" in sql)
    batch_sql = next(sql for sql in calls if "perf:top_dims_fallback" in sql)
    assert "GROUP BY dimension, value HAVING sum(latency_count) >" in elig_sql
    assert "WITH CAST([" in batch_sql
    assert "AS _hist_bounds," in batch_sql
    assert "eligible AS (" not in batch_sql
    assert "AS _elig_url" in batch_sql
    assert "AS _elig_asn" in batch_sql
    assert "PREWHERE service_id={service_id:String}" in batch_sql
    assert "dimension IN (" in batch_sql
    assert "value IN _elig_url" in batch_sql
    assert "value IN _elig_asn" in batch_sql
