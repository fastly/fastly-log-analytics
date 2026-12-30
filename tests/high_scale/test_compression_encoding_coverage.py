"""Unit tests for bounded compression encoding coverage evaluation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.client import _MATERIALIZED_CF_KEYS, _SYSTEM_MATERIALIZED_CF_SPECS
from backend.high_scale.archive.clickhouse_batch import HighScaleBatch, _extract_custom_fields, _rows_for_domain
from backend.high_scale.capture import capture_mask
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf


class _FakeCompressionClient:
    def __init__(self, snapshot_rows: list[dict[str, Any]]) -> None:
        self._snapshot_rows = snapshot_rows
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []

    def _has_materialized_cf_columns(self) -> bool:
        return True

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {}), dict(settings) if settings else None))
        if "insight:compression_snapshot" in sql:
            return list(self._snapshot_rows)
        if "system.columns" in sql or "DESCRIBE" in sql:
            return []
        if "GROUP BY hour" in sql or "hour_rows" in sql or "hours" in sql:
            now = datetime.now(UTC)
            return [
                {
                    "earliest": now - timedelta(hours=36),
                    "latest": now,
                    "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                    "window_total": 100,
                    "hours": [],
                    "hour_rows": [],
                    "hour_checksums": [],
                    "window_invalid_status": 0,
                    "baseline_invalid_status": 0,
                }
            ]
        return []


def _run_compression_eval(
    monkeypatch: pytest.MonkeyPatch, snapshot_rows: list[dict[str, Any]]
) -> tuple[dict[str, Any], _FakeCompressionClient]:
    from types import SimpleNamespace

    client = _FakeCompressionClient(snapshot_rows)
    service = SimpleNamespace(service_id="svc-comp", client=client)
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: False)

    envelope, has_error = evaluator._evaluate(
        service,  # type: ignore[arg-type]
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=None,
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
    )
    assert not has_error
    cards = {c["id"]: c for c in envelope["insights"]}
    return cards["payload_compression_regression"], client


@pytest.mark.no_postgres
def test_extract_custom_fields_marks_encoding_captured_when_key_present() -> None:
    nested_empty = _extract_custom_fields({"custom_fields": {"resp_header_content_encoding": ""}})
    assert nested_empty["_fla_encoding_captured_v1"] == "1"
    assert nested_empty["resp_header_content_encoding"] == ""

    nested_gzip = _extract_custom_fields({"custom_fields": {"resp_header_content_encoding": "gzip"}})
    assert nested_gzip == {"resp_header_content_encoding": "gzip", "_fla_encoding_captured_v1": "1"}

    nested_alias_empty = _extract_custom_fields({"custom_fields": {"content_encoding": ""}})
    assert nested_alias_empty == {"content_encoding": "", "_fla_encoding_captured_v1": "1"}

    nested_alias = _extract_custom_fields({"custom_fields": {"content_encoding": "gzip"}})
    assert nested_alias["_fla_encoding_captured_v1"] == "1"
    assert nested_alias["resp_header_content_encoding"] == "gzip"

    top_empty = _extract_custom_fields({"resp_header_content_encoding": ""})
    assert top_empty["_fla_encoding_captured_v1"] == "1"

    top_alias_empty = _extract_custom_fields({"content_encoding": ""})
    assert top_alias_empty["_fla_encoding_captured_v1"] == "1"
    assert "resp_header_content_encoding" not in top_alias_empty

    absent = _extract_custom_fields({"url": "/app.js", "custom_fields": {"status": "200"}})
    assert "_fla_encoding_captured_v1" not in absent

    batch = HighScaleBatch(
        batch_id="11111111-1111-1111-1111-111111111111",
        service_id="svc-1",
        domain="request",
        generation=1,
        rows=[
            {
                "event_id": "22222222-2222-2222-2222-222222222222",
                "timestamp": "2026-12-10T00:00:00Z",
                "source_object_key": "k1",
                "source_object_version": "v1",
                "line_ordinal": 1,
                "transform_version": "1",
                "client_ip": "1.2.3.4",
                "url": "/a.js",
                "resp_header_content_encoding": "",
            },
            {
                "event_id": "33333333-3333-3333-3333-333333333333",
                "timestamp": "2026-12-10T00:00:01Z",
                "source_object_key": "k1",
                "source_object_version": "v1",
                "line_ordinal": 2,
                "transform_version": "1",
                "client_ip": "1.2.3.4",
                "url": "/b.js",
                "custom_fields": {"status": "200"},
            },
        ],
    )
    mapped = _rows_for_domain(batch, batch.batch_id)
    assert mapped[0][-2]["_fla_encoding_captured_v1"] == "1"
    assert "_fla_encoding_captured_v1" not in mapped[1][-2]


@pytest.mark.no_postgres
def test_schema_and_cf_specs_include_encoding_captured() -> None:
    assert _SYSTEM_MATERIALIZED_CF_SPECS.get("_fla_encoding_captured_v1") == "LowCardinality(String)"
    assert "_fla_encoding_captured_v1" in _MATERIALIZED_CF_KEYS

    schema_path = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql" / "request_schema.sql"
    schema_sql = schema_path.read_text("utf-8")
    assert "\n    `_cf__fla_encoding_captured_v1` LowCardinality(String) DEFAULT '',\n" in schema_sql


@pytest.mark.no_postgres
def test_compression_snapshot_sql_is_bounded_and_uses_captured_marker() -> None:
    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS, compression_snapshot_sql

    assert COMPRESSION_SCAN_MAX_ROWS == 1_000_000
    sql = compression_snapshot_sql("service_id = {service_id:String}")
    assert f"LIMIT {COMPRESSION_SCAN_MAX_ROWS + 1}" in sql
    assert "custom_fields['_fla_encoding_captured_v1']" in sql
    assert "countIf(encoding_captured != '1') AS missing_encoding" in sql

    # Outer SELECT computes invalid_sampling, w_rate, b_rate from the GROUPING SETS
    # subquery's raw aggregates so ClickHouse never sees sibling aggregate aliases.
    outer_select, rest = sql.split("FROM (SELECT GROUPING(url) AS proof", 1)
    assert "AS invalid_sampling" in outer_select
    assert "AS w_rate" in outer_select
    assert "AS b_rate" in outer_select
    grouping_select, _ = rest.split("GROUP BY GROUPING SETS ((url), ())", 1)
    assert "AS invalid_sampling" not in grouping_select
    assert "AS w_rate" not in grouping_select
    assert "AS b_rate" not in grouping_select
    assert "nullIf(w_total" not in grouping_select
    assert "nullIf(b_total" not in grouping_select
    assert "isFinite(w_total)" not in grouping_select
    assert "isFinite(b_total)" not in grouping_select
    assert "AS invalid_prob" in grouping_select
    assert "AS w_uncompressed" in grouping_select
    assert "AS b_uncompressed" in grouping_select

    rewritten = rewrite_materialized_cf(sql, {}, use_cf=True)
    assert "_cf__fla_encoding_captured_v1" in rewritten
    assert "_cf_resp_header_content_encoding" in rewritten


@pytest.mark.no_postgres
def test_evaluator_compression_captured_empty_vs_uncaptured_vs_truncated(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS

    # Captured empty encoding -> evaluated normally and returns regression item
    card_ok, client_ok = _run_compression_eval(
        monkeypatch,
        [
            {
                "proof": 1,
                "url": "",
                "scanned": 250,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 0.0,
                "b_total": 0.0,
                "w_rate": None,
                "b_rate": None,
            },
            {
                "proof": 0,
                "url": "/app.js",
                "scanned": 250,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 100.0,
                "b_total": 200.0,
                "w_rate": 0.85,
                "b_rate": 0.05,
            },
        ],
    )
    assert "not_evaluated" not in card_ok
    assert len(card_ok["items"]) == 1
    assert card_ok["items"][0]["label"] == "/app.js"
    snap_calls = [c for c in client_ok.calls if "insight:compression_snapshot" in c[0]]
    assert len(snap_calls) == 1
    assert snap_calls[0][2] is not None
    assert int(snap_calls[0][2]["max_rows_to_read"]) <= COMPRESSION_SCAN_MAX_ROWS * 2
    assert snap_calls[0][2]["read_overflow_mode"] == "throw"
    assert snap_calls[0][2]["result_overflow_mode"] == "throw"

    # Uncaptured empty encoding -> not_evaluated(source_coverage)
    card_uncaptured, _ = _run_compression_eval(
        monkeypatch,
        [
            {
                "proof": 1,
                "url": "",
                "scanned": 100,
                "missing_encoding": 5,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 0.0,
                "b_total": 0.0,
                "w_rate": None,
                "b_rate": None,
            }
        ],
    )
    assert card_uncaptured["not_evaluated"] == {"reason": "source_coverage"}
    assert "Content-Encoding" in card_uncaptured["summary"]


@pytest.mark.no_postgres
def test_compression_snapshot_bursty_hours_and_missing_hour_rows_stay_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    import re
    from types import SimpleNamespace

    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS

    now = datetime(2026, 12, 23, 23, 0, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    burst_hour = int((now - timedelta(hours=2)).timestamp())
    window_hour = int(window_start.timestamp())
    # 20M rows concentrated in a single baseline hour and 5M in the latest window hour.
    hours = [int((baseline_start + timedelta(hours=i)).timestamp()) for i in range(25)]
    hour_rows = [0] * 25
    hour_rows[hours.index(burst_hour)] = 20_000_000
    hour_rows[hours.index(window_hour)] = 5_000_000
    captured_sqls: list[str] = []

    class _BurstyClient:
        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            captured_sqls.append(sql)
            if "insight:compression_snapshot" in sql:
                return [
                    {
                        "proof": 1,
                        "url": "",
                        "scanned": 500_000,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 0.0,
                        "b_total": 0.0,
                        "w_rate": None,
                        "b_rate": None,
                    }
                ]
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "has_prior": 1,
                        "window_total": 5_000_000,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": hours,
                        "hour_rows": hour_rows,
                        "hour_checksums": [0] * 25,
                    }
                ]
            return []

    with monkeypatch.context() as mp:
        mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: False)
        mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
        svc = SimpleNamespace(service_id="svc-bursty", client=_BurstyClient())
        env, has_err = evaluator._evaluate(
            svc,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
        assert not has_err
        card = {c["id"]: c for c in env["insights"]}["payload_compression_regression"]
        assert "not_evaluated" not in card
        assert card.get("_approx") is True
        snap_sql = next(s for s in captured_sqls if "insight:compression_snapshot" in s)
        ranges = [
            (int(lo), int(hi))
            for lo, hi in re.findall(
                r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
                snap_sql,
            )
        ]
        assert len(ranges) == 2
        assert all(
            burst_hour <= lo < hi <= burst_hour + 3600 or window_hour <= lo < hi <= window_hour + 3600
            for lo, hi in ranges
        )
        est_rows = sum(
            (hi - lo) / 3600 * (20_000_000 if lo >= burst_hour and hi <= burst_hour + 3600 else 5_000_000)
            for lo, hi in ranges
        )
        assert est_rows <= COMPRESSION_SCAN_MAX_ROWS * 0.65

        # Also verify missing hour_rows falls back to full baseline+window estimate rather than window_total alone.
        captured_sqls.clear()
        mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})

        class _NoHourRowsClient(_BurstyClient):
            def execute(
                self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
            ) -> list[dict[str, Any]]:
                captured_sqls.append(sql)
                if "insight:compression_snapshot" in sql:
                    return [
                        {
                            "proof": 1,
                            "url": "",
                            "scanned": 500_000,
                            "missing_encoding": 0,
                            "invalid_values": 0,
                            "invalid_sampling": 0,
                            "min_sample_prob": 1.0,
                            "w_total": 0.0,
                            "b_total": 0.0,
                            "w_rate": None,
                            "b_rate": None,
                        }
                    ]
                if "hour_rows" in sql:
                    return [
                        {
                            "earliest": baseline_start - timedelta(hours=1),
                            "has_prior": 1,
                            "window_total": 200_000,
                            "min_sample_prob": 1.0,
                            "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                            "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                            "insight_mask": 0,
                            "window_mask": 0,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "hours": [],
                            "hour_rows": [],
                            "hour_checksums": [],
                        }
                    ]
                return []

        svc2 = SimpleNamespace(service_id="svc-no-hrows", client=_NoHourRowsClient())
        env2, has_err2 = evaluator._evaluate(
            svc2,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
        assert not has_err2
        snap_sql2 = next(s for s in captured_sqls if "insight:compression_snapshot" in s)
        assert "toDateTime(" in snap_sql2
        assert {c["id"]: c for c in env2["insights"]}["payload_compression_regression"].get("_approx") is True

    # Truncated (> COMPRESSION_SCAN_MAX_ROWS) -> not_evaluated(source_coverage)
    card_truncated, _ = _run_compression_eval(
        monkeypatch,
        [
            {
                "proof": 1,
                "url": "",
                "scanned": COMPRESSION_SCAN_MAX_ROWS + 1,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 0.0,
                "b_total": 0.0,
                "w_rate": None,
                "b_rate": None,
            }
        ],
    )
    assert card_truncated["not_evaluated"] == {"reason": "source_coverage"}
    assert "bounded" in card_truncated["summary"].lower()


@pytest.mark.no_postgres
def test_evaluator_compression_samples_when_history_exceeds_scan_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS

    class _LargeHistoryClient(_FakeCompressionClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            rows = super().execute(sql, params=params, settings=settings)
            if "GROUP BY hour" in sql or "hour_rows" in sql or "hours" in sql:
                now = datetime.now(UTC)
                return [
                    {
                        "earliest": now - timedelta(hours=60),
                        "latest": now,
                        "has_prior": 1,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_total": 10_800_000,
                        "hours": [int((now - timedelta(hours=h)).timestamp()) for h in range(48, 0, -1)],
                        "hour_rows": [450_000] * 48,
                        "hour_checksums": ["c"] * 48,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                    }
                ]
            return rows

    client = _LargeHistoryClient(
        [
            {
                "proof": 1,
                "url": "",
                "scanned": 745_000,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 0.0,
                "b_total": 0.0,
                "w_rate": None,
                "b_rate": None,
            },
            {
                "proof": 0,
                "url": "/bundle.js",
                "scanned": 745_000,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 100.0,
                "b_total": 200.0,
                "w_rate": 0.90,
                "b_rate": 0.05,
            },
        ]
    )
    service = SimpleNamespace(service_id="svc-big", client=client)
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: False)
    envelope, has_error = evaluator._evaluate(
        service,  # type: ignore[arg-type]
        window_hours=24.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=None,
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
    )
    assert not has_error
    card = {c["id"]: c for c in envelope["insights"]}["payload_compression_regression"]
    assert "not_evaluated" not in card
    assert card["items"][0]["label"] == "/bundle.js"
    snap_calls = [c for c in client.calls if "insight:compression_snapshot" in c[0]]
    assert len(snap_calls) == 1
    assert "OR (" in snap_calls[0][0]
    assert int(snap_calls[0][2]["max_rows_to_read"]) <= COMPRESSION_SCAN_MAX_ROWS * 2
    assert card.get("_approx") is True


@pytest.mark.no_postgres
def test_extract_custom_fields_normalizes_content_encoding_alias() -> None:
    top_alias = _extract_custom_fields({"content_encoding": "br"})
    assert top_alias["resp_header_content_encoding"] == "br"
    assert top_alias["_fla_encoding_captured_v1"] == "1"

    empty_primary = _extract_custom_fields(
        {"custom_fields": {"resp_header_content_encoding": "", "content_encoding": "zstd"}}
    )
    assert empty_primary["resp_header_content_encoding"] == "zstd"

    explicit_primary = _extract_custom_fields(
        {"custom_fields": {"resp_header_content_encoding": "br", "content_encoding": "gzip"}}
    )
    assert explicit_primary["resp_header_content_encoding"] == "br"


@pytest.mark.no_postgres
def test_evaluator_compression_too_many_rows_returns_not_evaluated(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.core.clickhouse.client import ClickHouseError

    class _OverflowClient(_FakeCompressionClient):
        def __init__(self, exc: Exception) -> None:
            super().__init__([])
            self._exc = exc

        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if "insight:compression_snapshot" in sql:
                raise self._exc
            return super().execute(sql, params, settings)

    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: False)

    for exc in (
        ClickHouseError(
            "Code: 158. DB::Exception: Limit for rows (2000000) exceeded. (TOO_MANY_ROWS)",
            query_id="q-overflow",
        ),
        RuntimeError("max_rows_to_read exceeded"),
    ):
        client = _OverflowClient(exc)
        service = SimpleNamespace(service_id="svc-comp", client=client)
        envelope, has_error = evaluator._evaluate(
            service,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
        assert not has_error
        card = {c["id"]: c for c in envelope["insights"]}["payload_compression_regression"]
        assert card["not_evaluated"] == {"reason": "source_coverage"}
        assert card["severity"] == "info"


@pytest.mark.no_postgres
def test_clickhouse_http_500_ch_code_158_vs_non_158_in_evaluator(monkeypatch: pytest.MonkeyPatch) -> None:
    import re
    from types import SimpleNamespace

    import httpx

    from backend.config import ClickHouseConfig
    from backend.core.clickhouse.client import ClickHouseClient, ClickHouseError

    def _make_client(status_code: int, *, headers: dict[str, str] | None = None, text: str = "") -> ClickHouseClient:
        transport = httpx.MockTransport(lambda _request: httpx.Response(status_code, headers=headers or {}, text=text))
        cfg = ClickHouseConfig(
            host="localhost",
            port=8123,
            database="default",
            user="default",
            password="",
            secure=False,
        )
        return ClickHouseClient(cfg, transport=transport)

    class _DelegatingClient(_FakeCompressionClient):
        def __init__(self, ch_client: ClickHouseClient) -> None:
            super().__init__([])
            self._ch_client = ch_client

        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if "insight:compression_snapshot" in sql:
                return self._ch_client.execute("SELECT 1")
            return super().execute(sql, params, settings)

    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: False)

    # 1. HTTP 500 with X-ClickHouse-Exception-Code: 158 header
    ch_header = _make_client(
        500,
        headers={"X-ClickHouse-Exception-Code": "158"},
        text="Secret internal path /var/lib/clickhouse/detail",
    )
    with pytest.raises(ClickHouseError) as exc_info_header:
        ch_header.execute("SELECT 1")
    exc_header = exc_info_header.value
    assert exc_header.ch_code == 158
    assert re.fullmatch(r"ClickHouse server error \(HTTP 500\); query_id=[0-9a-f-]+", str(exc_header))

    # 2. HTTP 500 with Code: 158 in body (no header)
    ch_body = _make_client(
        500,
        text="Code: 158. DB::Exception: Limit for rows (2000000) exceeded. (TOO_MANY_ROWS)",
    )
    with pytest.raises(ClickHouseError) as exc_info_body:
        ch_body.execute("SELECT 1")
    exc_body = exc_info_body.value
    assert exc_body.ch_code == 158
    assert re.fullmatch(r"ClickHouse server error \(HTTP 500\); query_id=[0-9a-f-]+", str(exc_body))

    for ch_client in (ch_header, ch_body):
        service = SimpleNamespace(service_id="svc-comp", client=_DelegatingClient(ch_client))
        envelope, has_error = evaluator._evaluate(
            service,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
        assert not has_error
        card = {c["id"]: c for c in envelope["insights"]}["payload_compression_regression"]
        assert card["not_evaluated"] == {"reason": "source_coverage"}
        assert card["severity"] == "info"

    # 3. Non-158 HTTP 500 -> ch_code != 158, sanitized message, and evaluator returns error card
    ch_other = _make_client(
        500,
        headers={"X-ClickHouse-Exception-Code": "47"},
        text="Code: 47. DB::Exception: Unknown identifier",
    )
    with pytest.raises(ClickHouseError) as exc_info_other:
        ch_other.execute("SELECT 1")
    exc_other = exc_info_other.value
    assert exc_other.ch_code == 47
    assert re.fullmatch(r"ClickHouse server error \(HTTP 500\); query_id=[0-9a-f-]+", str(exc_other))

    service_other = SimpleNamespace(service_id="svc-comp", client=_DelegatingClient(ch_other))
    envelope_other, has_error_other = evaluator._evaluate(
        service_other,  # type: ignore[arg-type]
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=None,
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
    )
    assert has_error_other
    card_other = {c["id"]: c for c in envelope_other["insights"]}["payload_compression_regression"]
    assert "not_evaluated" not in card_other
    assert card_other["severity"] == "error"
    assert card_other["summary"].startswith("Query failed: ClickHouse server error (HTTP 500); query_id=")


@pytest.mark.no_postgres
def test_compression_preflight_shrinks_pending_inflated_slices(monkeypatch: pytest.MonkeyPatch) -> None:
    import re
    from types import SimpleNamespace

    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS

    now = datetime(2026, 12, 30, 1, 50, 14, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    hours = [
        int((baseline_start.replace(minute=0, second=0, microsecond=0) + timedelta(hours=i)).timestamp())
        for i in range(26)
    ]
    hour_rows = [250_000] * 26
    hour_rows[4] = 59_453_602
    hour_rows[17] = 58_536_412
    # Visible rows under-report physical rows when pending batches sit in request_facts.
    hour_rows[24] = 102_842
    hour_rows[25] = 141_226
    est_calls: list[str] = []
    snap_calls: list[tuple[str, dict[str, str] | None]] = []

    def _slice_span_sum(sql: str) -> int:
        pairs = re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            sql,
        )
        return sum(int(hi) - int(lo) for lo, hi in pairs)

    class _PendingInflatedClient:
        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith("/* insight:compression_estimate */ EXPLAIN ESTIMATE "):
                est_calls.append(sql)
                if "FROM high_scale_batch_publications" in sql:
                    return [{"table": "high_scale_batch_publications", "rows": 270_704, "marks": 34}]
                span_s = _slice_span_sum(sql)
                # First slice plan reflects live incident: 1.74M physical rows (> 1.70M with hbp).
                est = 1_742_686 if span_s >= 4000 else max(300_000, span_s * 220)
                return [{"table": "request_facts", "rows": est, "marks": max(1, est // 8192)}]
            if "insight:compression_snapshot" in sql:
                snap_calls.append((sql, dict(settings) if settings else None))
                assert _slice_span_sum(sql) < 4000
                return [
                    {
                        "proof": 1,
                        "url": "",
                        "scanned": 520_000,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 0.0,
                        "b_total": 0.0,
                        "w_rate": None,
                        "b_rate": None,
                    },
                    {
                        "proof": 0,
                        "url": "/bundle.js",
                        "scanned": 520_000,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 100.0,
                        "b_total": 200.0,
                        "w_rate": 0.85,
                        "b_rate": 0.05,
                    },
                ]
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=2),
                        "has_prior": 1,
                        "window_total": 244_068,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": hours,
                        "hour_rows": hour_rows,
                        "hour_checksums": [0] * len(hours),
                    }
                ]
            return []

    with monkeypatch.context() as mp:
        mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
        mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
        mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})
        svc = SimpleNamespace(service_id="svc-pending", client=_PendingInflatedClient())
        env, has_err = evaluator._evaluate(
            svc,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
    assert not has_err
    assert len(snap_calls) == 1
    assert len(est_calls) >= 3
    assert int(snap_calls[0][1]["max_rows_to_read"]) <= COMPRESSION_SCAN_MAX_ROWS * 2
    assert snap_calls[0][1]["read_overflow_mode"] == "throw"
    card = {c["id"]: c for c in env["insights"]}["payload_compression_regression"]
    assert "not_evaluated" not in card
    assert card["items"][0]["label"] == "/bundle.js"
    assert card["_approx"] is True
    stride_match = re.search(r"~1/(\d+) time-block sample", card["_approx_note"])
    assert stride_match is not None and int(stride_match.group(1)) >= 2
    assert env["_approx"] is True


@pytest.mark.no_postgres
def test_compression_preflight_switches_exact_scan_to_sampled_on_pending_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    now = datetime(2026, 12, 30, 1, 50, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    hours = [int((baseline_start + timedelta(hours=i)).timestamp()) for i in range(25)]
    hour_rows = [20_000] * 25  # 500K visible rows (<= 1M), so unsampled without EXPLAIN ESTIMATE.
    snap_sqls: list[str] = []

    class _ExactToSampledClient:
        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith("/* insight:compression_estimate */ EXPLAIN ESTIMATE "):
                if "FROM high_scale_batch_publications" in sql:
                    return [{"table": "high_scale_batch_publications", "rows": 270_000, "marks": 33}]
                # Unsampled full range has 1.9M physical rows due to pending batches.
                return [{"table": "request_facts", "rows": 1_900_000 if "toDateTime(" not in sql else 450_000}]
            if "insight:compression_snapshot" in sql:
                snap_sqls.append(sql)
                return [
                    {
                        "proof": 1,
                        "url": "",
                        "scanned": 300_000,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 0.0,
                        "b_total": 0.0,
                        "w_rate": None,
                        "b_rate": None,
                    }
                ]
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "has_prior": 1,
                        "window_total": 20_000,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": hours,
                        "hour_rows": hour_rows,
                        "hour_checksums": [0] * len(hours),
                    }
                ]
            return []

    with monkeypatch.context() as mp:
        mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
        mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
        mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})
        svc = SimpleNamespace(service_id="svc-exact-to-sampled", client=_ExactToSampledClient())
        env, has_err = evaluator._evaluate(
            svc,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
    assert not has_err
    assert len(snap_sqls) == 1
    assert "toDateTime(" in snap_sqls[0]
    card = {c["id"]: c for c in env["insights"]}["payload_compression_regression"]
    assert "not_evaluated" not in card
    assert card["_approx"] is True
    assert "physical scan exceeds" in card["_approx_note"]
    assert "~1/" in card["_approx_note"]
    assert env["_approx"] is True


@pytest.mark.no_postgres
def test_compression_preflight_returns_not_evaluated_when_unshrinkable(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    now = datetime(2026, 12, 30, 1, 50, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    hours = [int((baseline_start + timedelta(hours=i)).timestamp()) for i in range(25)]
    snap_executed: list[str] = []

    class _AlwaysOverBudgetClient:
        def __init__(self, hbp_rows: int, rf_rows: int) -> None:
            self._hbp_rows = hbp_rows
            self._rf_rows = rf_rows

        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith("/* insight:compression_estimate */ EXPLAIN ESTIMATE "):
                if "FROM high_scale_batch_publications" in sql:
                    return [{"table": "high_scale_batch_publications", "rows": self._hbp_rows}]
                return [{"table": "request_facts", "rows": self._rf_rows}]
            if "insight:compression_snapshot" in sql:
                snap_executed.append(sql)
                return []
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "has_prior": 1,
                        "window_total": 500_000,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": hours,
                        "hour_rows": [200_000] * 25,
                        "hour_checksums": [0] * len(hours),
                    }
                ]
            return []

    for hbp_rows, rf_rows in ((2_100_000, 100_000), (270_000, 1_900_000)):
        snap_executed.clear()
        with monkeypatch.context() as mp:
            mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
            mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
            mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})
            svc = SimpleNamespace(
                service_id=f"svc-unshrinkable-{hbp_rows}",
                client=_AlwaysOverBudgetClient(hbp_rows, rf_rows),
            )
            env, has_err = evaluator._evaluate(
                svc,  # type: ignore[arg-type]
                window_hours=1.0,
                baseline_hours=24.0,
                clamp_start=None,
                clamp_end=None,
                mask_ips=False,
                filter_clause="",
                filter_params={},
                enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
            )
        assert not has_err
        assert snap_executed == []
        card = {c["id"]: c for c in env["insights"]}["payload_compression_regression"]
        assert card["not_evaluated"] == {"reason": "source_coverage"}
        assert card["severity"] == "info"


@pytest.mark.no_postgres
def test_compression_preflight_estimate_error_falls_back_to_bounded_query(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.core.clickhouse.client import ClickHouseError
    from backend.high_scale.insights.sql_queries import COMPRESSION_SCAN_MAX_ROWS

    now = datetime(2026, 12, 30, 1, 50, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    snap_settings: list[dict[str, str] | None] = []

    class _EstimateFailClient:
        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith("/* insight:compression_estimate */ EXPLAIN ESTIMATE "):
                raise ClickHouseError("unsupported explain", ch_code=62, query_id="q-est")
            if "insight:compression_snapshot" in sql:
                snap_settings.append(dict(settings) if settings else None)
                return [
                    {
                        "proof": 1,
                        "url": "",
                        "scanned": 100,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 0.0,
                        "b_total": 0.0,
                        "w_rate": None,
                        "b_rate": None,
                    }
                ]
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "has_prior": 1,
                        "window_total": 100,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            return []

    with monkeypatch.context() as mp:
        mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
        mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
        mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})
        svc = SimpleNamespace(service_id="svc-est-fail", client=_EstimateFailClient())
        env, has_err = evaluator._evaluate(
            svc,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
    assert not has_err
    assert len(snap_settings) == 1
    assert int(snap_settings[0]["max_rows_to_read"]) <= COMPRESSION_SCAN_MAX_ROWS * 2
    assert snap_settings[0]["read_overflow_mode"] == "throw"
    assert "not_evaluated" not in {c["id"]: c for c in env["insights"]}["payload_compression_regression"]


@pytest.mark.no_postgres
def test_compression_preflight_fallback_stride_and_v2_table(monkeypatch: pytest.MonkeyPatch) -> None:
    import re
    from types import SimpleNamespace

    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE
    from backend.high_scale._common import visible_fact_clauses
    from backend.high_scale.insights.sql_queries import compression_snapshot_sql

    v2_scope = " AND ".join(visible_fact_clauses("request", table=REQUEST_FACTS_V2_TABLE))
    v2_sql = rewrite_materialized_cf(
        compression_snapshot_sql(v2_scope, table=REQUEST_FACTS_V2_TABLE),
        {},
        use_cf=True,
        table=REQUEST_FACTS_V2_TABLE,
    )
    assert "toString(`_cf__fla_encoding_captured_v1`)" in v2_sql
    assert "`_cf_resp_header_content_encoding`" in v2_sql
    assert "toInt32(`_cf_status`)" in v2_sql
    assert "toInt64(`_cf_resp_bytes`)" in v2_sql
    assert "publication_state='visible'" not in v2_sql

    now = datetime(2026, 12, 30, 1, 50, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=24)
    est_rf_sqls: list[str] = []
    snap_sqls: list[str] = []

    class _V2FallbackClient:
        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith("/* insight:compression_estimate */ EXPLAIN ESTIMATE "):
                if "FROM high_scale_batch_publications" in sql:
                    return [{"table": "high_scale_batch_publications", "rows": 150_000}]
                est_rf_sqls.append(sql)
                pairs = re.findall(
                    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
                    sql,
                )
                span_s = sum(int(hi) - int(lo) for lo, hi in pairs)
                return [
                    {"table": REQUEST_FACTS_V2_TABLE, "rows": 1_800_000 if (not pairs or span_s > 6000) else 500_000}
                ]
            if "insight:compression_snapshot" in sql:
                snap_sqls.append(sql)
                return [
                    {
                        "proof": 1,
                        "url": "",
                        "scanned": 200_000,
                        "missing_encoding": 0,
                        "invalid_values": 0,
                        "invalid_sampling": 0,
                        "min_sample_prob": 1.0,
                        "w_total": 0.0,
                        "b_total": 0.0,
                        "w_rate": None,
                        "b_rate": None,
                    }
                ]
            if "hour_rows" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "has_prior": 1,
                        "window_total": 100_000,
                        "min_sample_prob": 1.0,
                        "captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "window_captured": capture_mask("url", "resp_bytes", "resp_header_content_encoding"),
                        "insight_mask": 0,
                        "window_mask": 0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            return []

    with monkeypatch.context() as mp:
        mp.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        mp.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
        mp.setattr(evaluator, "_window", lambda *_a, **_kw: (baseline_start, window_start, now))
        mp.setattr(evaluator, "_INSIGHTS_HISTORY_CACHE", {})
        svc = SimpleNamespace(service_id="svc-v2-fallback", client=_V2FallbackClient())
        env, has_err = evaluator._evaluate(
            svc,  # type: ignore[arg-type]
            window_hours=1.0,
            baseline_hours=24.0,
            clamp_start=None,
            clamp_end=None,
            mask_ips=False,
            filter_clause="",
            filter_params={},
            enabled_fields=frozenset({"url", "status", "resp_bytes", "resp_header_content_encoding"}),
        )
    assert not has_err
    assert len(est_rf_sqls) >= 2
    assert all(f"FROM {REQUEST_FACTS_V2_TABLE}" in s and "publication_state" not in s for s in est_rf_sqls)
    assert len(snap_sqls) == 1
    assert f"FROM {REQUEST_FACTS_V2_TABLE}" in snap_sqls[0]
    card = {c["id"]: c for c in env["insights"]}["payload_compression_regression"]
    assert "not_evaluated" not in card
    assert card["_approx"] is True
    stride_match = re.search(r"~1/(\d+) time-block sample", card["_approx_note"])
    assert stride_match is not None and int(stride_match.group(1)) >= 2
    assert env["_approx"] is True
