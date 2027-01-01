"""Real chDB verification for R44 ClickHouse DDL hygiene and online-safe ALTERs."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale.archive import clickhouse_batch
from backend.high_scale.archive.clickhouse_batch import (
    ClickHouseBatchAdapter,
    install_clickhouse_schema,
    prepare_schema_sql,
)

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
TARGET_FILES = (
    "request_schema.sql",
    "request_facts_v2_schema.sql",
    "rum_schema.sql",
    "network_schema.sql",
)
TTL_DROP_TABLES = (
    "request_facts",
    "request_aggregates",
    "request_aggregates_v2",
    "request_insight_hourly_v2",
    "request_insight_hourly_v2_repair",
    "request_insight_hourly_v2_repair_marker",
    "request_facts_v2",
    "rum_vitals_facts",
    "rum_error_facts",
    "network_minute_dimensions",
)
EXPECTED_NETWORK_COLUMNS = (
    "service_id",
    "bucket_start",
    "dimension",
    "value",
    "c_speed",
    "requests",
    "errors",
    "tcp_rtt_count",
    "tcp_rtt_sum",
    "tcp_rtt_p50_us",
    "tcp_rtt_p95_us",
    "tcp_rtt_p99_us",
    "ploss_sum",
    "ploss_count",
    "ttfb_p50_us",
    "ttfb_p95_us",
    "batch_id",
    "publication_state",
    "bytes",
    "cache_hits",
    "cache_cacheable",
    "delivery_rate_sum",
    "delivery_rate_count",
    "non_tq_count",
    "retrans_pos_count",
    "retrans_unverified_count",
    "tcp_count",
    "lat",
    "lon",
    "ttfb_count",
    "tcp_rtt_sk_v",
    "tcp_rtt_sk_w",
    "ttfb_sk_v",
    "ttfb_sk_w",
    "rtt_min_sk_v",
    "rtt_min_sk_w",
    "rtt_cong_sk_v",
    "rtt_cong_sk_w",
    "rtt_var_sk_v",
    "rtt_var_sk_w",
    "throughput_sk_v",
    "throughput_sk_w",
    "semantic_version",
    "w_requests",
    "w_errors",
    "w_tcp_rtt_count",
    "w_ploss_count",
    "w_bytes",
    "w_cache_hits",
    "w_cache_cacheable",
    "w_delivery_rate_sum",
    "w_delivery_rate_count",
    "w_non_tq_count",
    "w_retrans_pos_count",
    "w_retrans_unverified_count",
    "w_tcp_count",
    "w_ttfb_count",
    "w_tcp_rtt_sum",
    "w_ploss_sum",
    "tcp_rtt_sk_wf",
    "ttfb_sk_wf",
    "rtt_min_sk_wf",
    "rtt_cong_sk_wf",
    "rtt_var_sk_wf",
    "throughput_sk_wf",
)
ONLINE_SAFE_ALTERS = (
    "ALTER TABLE request_facts MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_facts DROP INDEX idx_publication_state",
    "ALTER TABLE request_facts DROP INDEX idx_mat_cf_rid",
    "ALTER TABLE request_facts ADD INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE request_facts DROP INDEX idx_mat_cf_edge_sid",
    "ALTER TABLE request_facts ADD INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE request_facts DROP INDEX idx_client_ip",
    "ALTER TABLE request_facts ADD INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE request_facts MODIFY COLUMN event_timestamp DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1))",
    "ALTER TABLE request_facts MODIFY COLUMN ingest_timestamp DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1))",
    "ALTER TABLE request_facts MODIFY COLUMN line_ordinal UInt64 CODEC(Delta, ZSTD(1))",
    "ALTER TABLE request_aggregates MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_aggregates_v2 MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_insight_hourly_v2 MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_insight_hourly_v2_repair MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_insight_hourly_v2_repair_marker MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE request_facts_v2 DROP INDEX idx_mat_cf_rid",
    "ALTER TABLE request_facts_v2 ADD INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE request_facts_v2 DROP INDEX idx_mat_cf_edge_sid",
    "ALTER TABLE request_facts_v2 ADD INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE request_facts_v2 DROP INDEX idx_client_ip",
    "ALTER TABLE request_facts_v2 ADD INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4",
    "ALTER TABLE rum_vitals_facts DROP INDEX idx_publication_state",
    "ALTER TABLE rum_vitals_facts MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE rum_error_facts DROP INDEX idx_publication_state",
    "ALTER TABLE rum_error_facts MODIFY SETTING ttl_only_drop_parts = 1",
    "ALTER TABLE network_minute_dimensions MODIFY COLUMN bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1))",
    "ALTER TABLE network_minute_dimensions ADD INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1",
    "ALTER TABLE network_minute_dimensions MODIFY SETTING ttl_only_drop_parts = 1",
)


@contextmanager
def _isolated_chdb() -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r44_ddl_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            yield db, db_name
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _query_json(db: Any, sql: str) -> list[dict[str, Any]]:
    return json.loads(str(db.query(sql, "JSON")))["data"]


def _statements(filename: str) -> list[str]:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def _indices_by_table(db: Any, db_name: str) -> dict[str, dict[str, tuple[str, int]]]:
    rows = _query_json(
        db,
        f"SELECT table, name, type_full, granularity FROM system.data_skipping_indices WHERE database = '{db_name}'",
    )
    out: dict[str, dict[str, tuple[str, int]]] = {}
    for row in rows:
        out.setdefault(row["table"], {})[row["name"]] = (row["type_full"], int(row["granularity"]))
    return out


def _codecs_for_table(db: Any, db_name: str, table: str) -> dict[str, str]:
    rows = _query_json(
        db,
        f"SELECT name, compression_codec FROM system.columns WHERE database = '{db_name}' AND table = '{table}'",
    )
    return {row["name"]: row["compression_codec"] for row in rows}


def _create_queries(db: Any, db_name: str) -> dict[str, str]:
    rows = _query_json(db, f"SELECT name, create_table_query FROM system.tables WHERE database = '{db_name}'")
    return {row["name"]: row["create_table_query"] for row in rows}


def test_r44_schema_files_static_invariants() -> None:
    for filename in TARGET_FILES:
        text = (SQL_ROOT / filename).read_text("utf-8")
        assert "idx_publication_state" not in text, filename
        assert "ALTER TABLE" not in text, filename

    req_sql = (SQL_ROOT / "request_schema.sql").read_text("utf-8")
    assert "publication_state Enum8('pending' = 1, 'visible' = 2)," in req_sql
    assert "CODEC(DoubleDelta, ZSTD(1))" in req_sql
    assert "line_ordinal UInt64 CODEC(Delta, ZSTD(1))," in req_sql
    # Keep hot _cf_* columns unforced in v1 until benchmarked.
    rf_cf_block = re.search(r"-- CF_MATERIALIZED_BEGIN(.*?)-- CF_MATERIALIZED_END", req_sql, re.S)
    assert rf_cf_block is not None
    assert "CODEC(" not in rf_cf_block.group(1)


def test_r44_all_four_sql_files_execute_in_chdb() -> None:
    with _isolated_chdb() as (db, db_name):
        for filename in TARGET_FILES:
            for stmt in _statements(filename):
                db.query(stmt)

        indices = _indices_by_table(db, db_name)
        for table_indices in indices.values():
            assert "idx_publication_state" not in table_indices

        for table in ("request_facts", "request_facts_v2"):
            assert indices[table]["idx_mat_cf_rid"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_mat_cf_edge_sid"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_mat_cf_trace_id"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_client_ip"] == ("bloom_filter(0.01)", 4)
        assert indices["request_facts"]["idx_batch_id"] == ("bloom_filter(0.01)", 1)
        assert indices["request_facts_v2"]["idx_batch_id"] == ("bloom_filter(0.01)", 4)

        for table in ("rum_vitals_facts", "rum_error_facts"):
            for idx_name in (
                "idx_rum_req_id",
                "idx_rum_client_id",
                "idx_rum_edge_sid",
                "idx_rum_trace_id",
                "idx_batch_id",
            ):
                assert indices[table][idx_name] == ("bloom_filter(0.01)", 4), (table, idx_name)
        for table in ("request_aggregates_v2", "network_minute_dimensions"):
            assert indices[table]["idx_batch_id"] == ("bloom_filter(0.01)", 4)

        rf_codecs = _codecs_for_table(db, db_name, "request_facts")
        assert rf_codecs["event_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert rf_codecs["ingest_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert rf_codecs["line_ordinal"] == "CODEC(Delta(8), ZSTD(1))"
        assert "publication_state" in rf_codecs

        rf_v2_codecs = _codecs_for_table(db, db_name, "request_facts_v2")
        assert rf_v2_codecs["custom_fields"] == "CODEC(ZSTD(1))"
        assert rf_v2_codecs["url"] == "CODEC(ZSTD(1))"
        for col in ("source_object_key", "source_object_version", "batch_id"):
            assert rf_v2_codecs[col] == "", col

        net_codecs = _codecs_for_table(db, db_name, "network_minute_dimensions")
        assert tuple(net_codecs) == EXPECTED_NETWORK_COLUMNS
        assert net_codecs["bucket_start"] == "CODEC(Delta(4), ZSTD(1))"

        queries = _create_queries(db, db_name)
        for table in TTL_DROP_TABLES:
            assert "ttl_only_drop_parts = 1" in queries[table], table
        for table in ("request_aggregates_1h_v2", "request_aggregates_1h_v2_marker", "request_aggregates_1h_v2_dirty"):
            assert "ttl_only_drop_parts" not in queries[table], table


def test_r44_online_safe_alters_apply_cleanly_in_chdb() -> None:
    for stmt in ONLINE_SAFE_ALTERS:
        upper = stmt.upper()
        assert "MATERIALIZE INDEX" not in upper
        assert "OPTIMIZE " not in upper

    pre_r44_request = """
    CREATE TABLE request_facts (
        service_id LowCardinality(String),
        event_timestamp DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
        ingest_timestamp DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
        line_ordinal UInt64,
        batch_id UUID,
        publication_state Enum8('pending' = 1, 'visible' = 2),
        client_ip String,
        _cf_rid String DEFAULT '',
        _cf_edge_sid LowCardinality(String) DEFAULT '',
        INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_publication_state publication_state TYPE minmax GRANULARITY 1,
        INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 1
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(event_timestamp)
    ORDER BY (service_id, event_timestamp)
    TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
    SETTINGS index_granularity = 8192
    """
    pre_r44_request_v2 = """
    CREATE TABLE request_facts_v2 (
        service_id LowCardinality(String),
        event_timestamp DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
        batch_id UUID,
        client_ip Nullable(IPv6) CODEC(ZSTD(1)),
        _cf_rid String CODEC(ZSTD(1)),
        _cf_edge_sid String CODEC(ZSTD(1)),
        INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 1
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(event_timestamp)
    ORDER BY (service_id, event_timestamp)
    TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
    SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1
    """
    pre_r44_daily_template = """
    CREATE TABLE {table} (
        service_id LowCardinality(String),
        bucket_start DateTime('UTC')
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(bucket_start)
    ORDER BY (service_id, bucket_start)
    TTL bucket_start + INTERVAL 30 DAY
    """
    pre_r44_rum_template = """
    CREATE TABLE {table} (
        service_id LowCardinality(String),
        event_timestamp DateTime64(3, 'UTC'),
        batch_id UUID,
        publication_state Enum8('pending' = 1, 'visible' = 2),
        INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_publication_state publication_state TYPE minmax GRANULARITY 1
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(event_timestamp)
    ORDER BY (service_id, event_timestamp)
    TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
    """
    pre_r44_network = """
    CREATE TABLE network_minute_dimensions (
        service_id LowCardinality(String),
        bucket_start DateTime('UTC'),
        batch_id UUID,
        publication_state Enum8('pending' = 1, 'visible' = 2)
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMMDD(bucket_start)
    ORDER BY (service_id, bucket_start, batch_id)
    TTL bucket_start + INTERVAL 30 DAY
    """

    with _isolated_chdb() as (db, db_name):
        db.query(pre_r44_request)
        db.query(pre_r44_request_v2)
        for table in (
            "request_aggregates",
            "request_aggregates_v2",
            "request_insight_hourly_v2",
            "request_insight_hourly_v2_repair",
            "request_insight_hourly_v2_repair_marker",
        ):
            db.query(pre_r44_daily_template.format(table=table))
        for table in ("rum_vitals_facts", "rum_error_facts"):
            db.query(pre_r44_rum_template.format(table=table))
        db.query(pre_r44_network)

        # Seed one row in request_facts and network_minute_dimensions so we also confirm zero mutations.
        db.query(
            "INSERT INTO request_facts (service_id, event_timestamp, ingest_timestamp, line_ordinal, batch_id, publication_state, client_ip) "
            "VALUES ('svc', toDateTime64('2026-12-25 12:00:00.123', 3, 'UTC'), toDateTime64('2026-12-25 12:00:01.000', 3, 'UTC'), 1, generateUUIDv4(), 'visible', '1.2.3.4')"
        )
        db.query(
            "INSERT INTO network_minute_dimensions (service_id, bucket_start, batch_id, publication_state) "
            "VALUES ('svc', toDateTime('2026-12-25 12:00:00', 'UTC'), generateUUIDv4(), 'visible')"
        )

        for stmt in ONLINE_SAFE_ALTERS:
            db.query(stmt)

        mutations = _query_json(db, f"SELECT table, command FROM system.mutations WHERE database = '{db_name}'")
        # ClickHouse emits lightweight DROP INDEX mutations to unlink index sidecar files; no column/index rewrites.
        assert sorted((m["table"], m["command"]) for m in mutations) == sorted(
            [
                ("request_facts", "(DROP INDEX idx_publication_state)"),
                ("request_facts", "(DROP INDEX idx_mat_cf_rid)"),
                ("request_facts", "(DROP INDEX idx_mat_cf_edge_sid)"),
                ("request_facts", "(DROP INDEX idx_client_ip)"),
                ("request_facts_v2", "(DROP INDEX idx_mat_cf_rid)"),
                ("request_facts_v2", "(DROP INDEX idx_mat_cf_edge_sid)"),
                ("request_facts_v2", "(DROP INDEX idx_client_ip)"),
                ("rum_vitals_facts", "(DROP INDEX idx_publication_state)"),
                ("rum_error_facts", "(DROP INDEX idx_publication_state)"),
            ]
        )

        indices = _indices_by_table(db, db_name)
        for table_indices in indices.values():
            assert "idx_publication_state" not in table_indices
        for table in ("request_facts", "request_facts_v2"):
            assert indices[table]["idx_mat_cf_rid"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_mat_cf_edge_sid"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_client_ip"] == ("bloom_filter(0.01)", 4)
            assert indices[table]["idx_batch_id"] == ("bloom_filter(0.01)", 1)
        assert indices["network_minute_dimensions"]["idx_batch_id"] == ("bloom_filter(0.01)", 1)

        rf_codecs = _codecs_for_table(db, db_name, "request_facts")
        assert rf_codecs["event_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert rf_codecs["ingest_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert rf_codecs["line_ordinal"] == "CODEC(Delta(8), ZSTD(1))"
        net_codecs = _codecs_for_table(db, db_name, "network_minute_dimensions")
        assert net_codecs["bucket_start"] == "CODEC(Delta(4), ZSTD(1))"

        queries = _create_queries(db, db_name)
        for table in TTL_DROP_TABLES:
            assert "ttl_only_drop_parts = 1" in queries[table], table


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self.statements: list[str] = []

    def execute(self, sql: str) -> list[dict[str, Any]]:
        self.statements.append(sql)
        raw = str(self._db.query(sql, "JSON")).strip()
        return json.loads(raw)["data"] if raw else []


def _with_only_its_storage_format_settings(stmt: str) -> str:
    head, _, clause = stmt.partition("\nSETTINGS ")
    kept = [s.strip() for s in clause.split(",") if s.strip().startswith(("index_granularity", "map_"))]
    return f"{head}\nSETTINGS {', '.join(kept)}" if kept else head


def test_daily_partitions_expire_whole_and_older_tables_catch_up_without_a_rewrite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    with _isolated_chdb() as (db, db_name):
        for path in sorted(SQL_ROOT.glob("*.sql")):
            for stmt in _statements(path.name):
                if stmt.startswith("CREATE TABLE"):
                    db.query(_with_only_its_storage_format_settings(stmt))
        assert not [t for t, ddl in _create_queries(db, db_name).items() if "ttl_only_drop_parts" in ddl]
        db.query(
            "INSERT INTO origin_minute_dimensions (service_id, bucket_start, dimension, value) "
            "VALUES ('svc', now(), 'origin', 'a')"
        )

        client = _ChdbClient(db)
        install_clickhouse_schema(client)  # type: ignore[arg-type]

        queries = _create_queries(db, db_name)
        daily = {t for t, ddl in queries.items() if "PARTITION BY toYYYYMMDD(" in ddl and " TTL " in ddl}
        assert len(daily) > 20
        assert [t for t in sorted(daily) if "ttl_only_drop_parts = 1" not in queries[t]] == []
        # Dropping only whole parts would keep a monthly or unpartitioned table's rows weeks past their TTL.
        assert [t for t in queries if t not in daily and "ttl_only_drop_parts" in queries[t]] == []
        assert _query_json(db, f"SELECT table FROM system.mutations WHERE database = '{db_name}'") == []

        client.statements.clear()
        install_clickhouse_schema(client)  # type: ignore[arg-type]
        assert not [s for s in client.statements if "ttl_only_drop_parts" in s and s.startswith("ALTER")]


def _table_settings(db: Any, db_name: str) -> dict[str, dict[str, str]]:
    return {
        table: dict(re.findall(r"(\w+) = ('[^']*'|[\w.]+)", ddl.rpartition(" SETTINGS ")[2]))
        for table, ddl in _create_queries(db, db_name).items()
        if " SETTINGS " in ddl
    }


def test_an_older_install_ends_up_with_the_table_settings_of_a_new_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    with _isolated_chdb() as (db, db_name):
        install_clickhouse_schema(_ChdbClient(db))  # type: ignore[arg-type]
        fresh = _table_settings(db, db_name)
    with _isolated_chdb() as (db, db_name):
        for path in sorted(SQL_ROOT.glob("*.sql")):
            for stmt in _statements(path.name):
                if stmt.startswith("CREATE TABLE"):
                    db.query(_with_only_its_storage_format_settings(stmt))
        assert _table_settings(db, db_name) != fresh
        install_clickhouse_schema(_ChdbClient(db))  # type: ignore[arg-type]
        assert _table_settings(db, db_name) == fresh


def test_r79_declared_merge_and_wide_part_settings_match_upgrade_map() -> None:
    declared = clickhouse_batch._declared_table_settings()
    merge_base_tables = (
        "high_scale_batch_publications",
        "request_aggregates",
        "origin_minute_summary",
        "performance_minute_dimensions",
        "performance_minute_summary",
        "performance_scatter_samples",
        "security_minute_dimensions",
        "value_minute_summary",
        "assets_minute_dims",
        "assets_minute_hotspots",
        "cmcd_minute_summary",
        "cmcd_minute_dims",
        "rum_vitals_facts",
        "rum_error_facts",
        "rum_vitals_aggregates",
        "rum_error_aggregates",
    )
    wide_part_tables = (
        "value_minute_summary",
        "network_minute_dimensions",
        "origin_minute_summary",
        "origin_minute_dimensions",
        "cmcd_session_minute",
        "cmcd_minute_summary",
        "performance_minute_summary",
        "performance_minute_dimensions_v2",
    )
    for table in merge_base_tables:
        assert declared[table]["merge_selector_base"] == "8", table
    assert "ttl_only_drop_parts" not in declared["high_scale_batch_publications"]
    for table in wide_part_tables:
        assert declared[table]["min_bytes_for_wide_part"] == "67108864", table


def test_a_whole_batch_of_facts_lands_as_one_compact_part_once_the_table_allows_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    monkeypatch.delenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", raising=False)
    with _isolated_chdb() as (db, db_name):
        for path in ("request_schema.sql", "request_facts_v2_schema.sql"):
            for stmt in _statements(path):
                if stmt.startswith("CREATE TABLE IF NOT EXISTS request_facts"):
                    db.query(re.sub(r",\s*min_bytes_for_wide_part\s*=\s*\d+", "", stmt))
        client = _ChdbClient(db)
        before_upgrade = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
        assert before_upgrade.request_facts_max_chunk_bytes() == int(8.5 * 1024 * 1024)

        install_clickhouse_schema(client)  # type: ignore[arg-type]
        chunk = ClickHouseBatchAdapter(client).request_facts_max_chunk_bytes()  # type: ignore[arg-type]
        assert chunk == 32 * 1024 * 1024

        later = clickhouse_batch._monotonic() + 31
        monkeypatch.setattr(clickhouse_batch, "_monotonic", lambda: later)
        assert before_upgrade.request_facts_max_chunk_bytes() == chunk

        rows = 30_000
        filler = chunk // rows - 60
        db.query(
            "INSERT INTO request_facts (service_id, event_id, event_timestamp, batch_id, url) "
            f"SELECT 'svc', generateUUIDv4(1), now64(3), generateUUIDv4(2), repeat('u', {filler}) FROM numbers({rows})"
        )
        assert _query_json(
            db,
            "SELECT part_type, toUInt32(rows) AS part_rows FROM system.parts "
            f"WHERE active AND database = '{db_name}' AND table = 'request_facts'",
        ) == [{"part_type": "Compact", "part_rows": rows}]


def test_live_map_and_r44_bloom_drift_heals_idempotently_and_warns_on_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    with _isolated_chdb() as (db, db_name):
        db.query("""
            CREATE TABLE request_facts (
                service_id LowCardinality(String),
                event_timestamp DateTime64(3, 'UTC'),
                batch_id UUID,
                client_ip String,
                custom_fields Map(String, String),
                cmcd Map(String, String),
                _cf_rid String DEFAULT '',
                _cf_edge_sid LowCardinality(String) DEFAULT '',
                _cf_trace_id String DEFAULT '',
                INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 1,
                INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 1,
                INDEX idx_mat_cf_trace_id _cf_trace_id TYPE bloom_filter(0.01) GRANULARITY 1,
                INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
                INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 1
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMMDD(event_timestamp)
            ORDER BY (service_id, event_timestamp)
            SETTINGS index_granularity = 8192,
                     map_serialization_version = 'with_buckets',
                     map_serialization_version_for_zero_level_parts = 'with_buckets',
                     map_buckets_strategy = 'constant',
                     max_buckets_in_map = 64,
                     map_buckets_min_avg_size = 0
        """)
        db.query(
            "INSERT INTO request_facts VALUES ('svc', toDateTime64('2026-12-25 12:00:00', 3, 'UTC'), "
            "generateUUIDv4(), '1.2.3.4', map('k', 'v'), map(), 'rid-1', 'esid-1', 'trace-1')"
        )
        client = _ChdbClient(db)
        clickhouse_batch._ensure_map_basic_settings(client, logging.getLogger("test.drift"))  # type: ignore[arg-type]
        clickhouse_batch._ensure_r44_bloom_index_granularity(client, logging.getLogger("test.drift"))  # type: ignore[arg-type]

        engine_full = _query_json(
            db, f"SELECT engine_full FROM system.tables WHERE database = '{db_name}' AND name = 'request_facts'"
        )[0]["engine_full"]
        assert "map_serialization_version = 'basic'" in engine_full
        assert "map_serialization_version_for_zero_level_parts = 'basic'" in engine_full
        for legacy in ("map_buckets_strategy", "max_buckets_in_map", "map_buckets_min_avg_size"):
            assert legacy not in engine_full

        indices = _indices_by_table(db, db_name)["request_facts"]
        assert indices["idx_mat_cf_rid"] == ("bloom_filter(0.01)", 4)
        assert indices["idx_mat_cf_edge_sid"] == ("bloom_filter(0.01)", 4)
        assert indices["idx_mat_cf_trace_id"] == ("bloom_filter(0.01)", 4)
        assert indices["idx_client_ip"] == ("bloom_filter(0.01)", 4)
        assert indices["idx_batch_id"] == ("bloom_filter(0.01)", 1)
        assert not any("MATERIALIZE INDEX" in s.upper() for s in client.statements)

        mutations = _query_json(db, f"SELECT command FROM system.mutations WHERE database = '{db_name}'")
        assert sorted(m["command"] for m in mutations) == [
            "(DROP INDEX idx_client_ip)",
            "(DROP INDEX idx_mat_cf_edge_sid)",
            "(DROP INDEX idx_mat_cf_rid)",
            "(DROP INDEX idx_mat_cf_trace_id)",
        ]

        client.statements.clear()
        clickhouse_batch._ensure_map_basic_settings(client, logging.getLogger("test.drift"))  # type: ignore[arg-type]
        clickhouse_batch._ensure_r44_bloom_index_granularity(client, logging.getLogger("test.drift"))  # type: ignore[arg-type]
        assert not [s for s in client.statements if s.startswith("ALTER")]

    class _FailingAlterClient:
        def execute(self, sql: str) -> list[dict[str, Any]]:
            if sql.startswith("SELECT"):
                return [
                    {
                        "name": "request_facts",
                        "engine_full": (
                            "MergeTree() SETTINGS map_serialization_version = 'with_buckets', "
                            "map_serialization_version_for_zero_level_parts = 'with_buckets', "
                            "map_buckets_strategy = 'constant', max_buckets_in_map = 64, "
                            "map_buckets_min_avg_size = 0"
                        ),
                    }
                ]
            raise RuntimeError("boom")

    caplog.set_level(logging.WARNING, logger="test.drift")
    clickhouse_batch._ensure_map_basic_settings(_FailingAlterClient(), logging.getLogger("test.drift"))  # type: ignore[arg-type]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("Failed to update map serialization settings on request_facts: boom" in m for m in warnings)
    assert any("Failed to reset legacy map bucket settings on request_facts: boom" in m for m in warnings)


def test_stale_publication_state_index_dropped_idempotently_and_warns_on_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    logger = logging.getLogger("test.pub_idx")
    tables = ("request_facts", "rum_vitals_facts", "rum_error_facts")
    with _isolated_chdb() as (db, db_name):
        for table in tables:
            db.query(f"""
                CREATE TABLE {table} (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    batch_id UUID,
                    publication_state Enum8('pending' = 1, 'visible' = 2),
                    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
                    INDEX idx_publication_state publication_state TYPE minmax GRANULARITY 1
                ) ENGINE = MergeTree()
                PARTITION BY toYYYYMMDD(event_timestamp)
                ORDER BY (service_id, event_timestamp)
            """)
            db.query(
                f"INSERT INTO {table} VALUES ('svc', toDateTime64('2026-12-25 12:00:00', 3, 'UTC'), "
                "generateUUIDv4(), 'visible')"
            )

        client = _ChdbClient(db)
        clickhouse_batch._ensure_stale_publication_state_index_dropped(client, logger)  # type: ignore[arg-type]

        drop_alters = [s for s in client.statements if s.startswith("ALTER")]
        assert sorted(drop_alters) == [
            f"ALTER TABLE {table} DROP INDEX IF EXISTS idx_publication_state" for table in sorted(tables)
        ]
        indices = _indices_by_table(db, db_name)
        for table in tables:
            assert "idx_publication_state" not in indices[table]
            assert indices[table]["idx_batch_id"] == ("bloom_filter(0.01)", 1)

        client.statements.clear()
        clickhouse_batch._ensure_stale_publication_state_index_dropped(client, logger)  # type: ignore[arg-type]
        assert not [s for s in client.statements if s.startswith("ALTER")]

    executed: list[str] = []

    class _AllowlistClient:
        def execute(self, sql: str) -> list[dict[str, Any]]:
            executed.append(sql)
            if "name = 'idx_publication_state'" in sql:
                return [{"table": "request_facts"}, {"table": "not_allowed"}]
            return []

    clickhouse_batch.promote_cf_columns_and_mvs(_AllowlistClient(), logger)  # type: ignore[arg-type]
    assert [s for s in executed if "DROP INDEX IF EXISTS idx_publication_state" in s] == [
        "ALTER TABLE request_facts DROP INDEX IF EXISTS idx_publication_state"
    ]

    class _FailingInspectClient:
        def execute(self, sql: str) -> list[dict[str, Any]]:
            raise RuntimeError("inspect boom")

    class _FailingDropClient:
        def execute(self, sql: str) -> list[dict[str, Any]]:
            if sql.startswith("SELECT"):
                return [{"table": "rum_error_facts"}]
            raise RuntimeError("drop boom")

    caplog.set_level(logging.WARNING, logger="test.pub_idx")
    clickhouse_batch._ensure_stale_publication_state_index_dropped(_FailingInspectClient(), logger)  # type: ignore[arg-type]
    clickhouse_batch._ensure_stale_publication_state_index_dropped(_FailingDropClient(), logger)  # type: ignore[arg-type]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("Failed to inspect stale idx_publication_state indexes: inspect boom" in m for m in warnings)
    assert any(
        "Failed to drop stale idx_publication_state index from rum_error_facts: drop boom" in m for m in warnings
    )


def test_r61_hot_tables_codecs_and_batch_id_granularity_in_chdb() -> None:
    files = (
        "request_facts_v2_schema.sql",
        "cmcd_schema.sql",
        "cmcd_rollup_schema.sql",
        "request_schema.sql",
        "session_rollup_schema.sql",
        "network_schema.sql",
    )
    hot_tables = (
        "request_facts_v2",
        "cmcd_projection_facts",
        "cmcd_session_minute",
        "request_aggregates_v2",
        "session_gap_buckets",
        "network_minute_dimensions",
    )
    with _isolated_chdb() as (db, db_name):
        for filename in files:
            for stmt in _statements(filename):
                db.query(stmt)

        indices = _indices_by_table(db, db_name)
        for table in hot_tables:
            assert indices[table]["idx_batch_id"] == ("bloom_filter(0.01)", 4), table
        assert indices["request_facts_v2"]["idx_capture_v1"] == ("minmax", 1)

        v2_codecs = _codecs_for_table(db, db_name, "request_facts_v2")
        assert v2_codecs["event_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert v2_codecs["ingest_timestamp"] == "CODEC(DoubleDelta, ZSTD(1))"
        assert v2_codecs["line_ordinal"] == "CODEC(Delta(8), ZSTD(1))"
        for col in ("url", "custom_fields", "_cf_cid", "_cf_digest", "_cf_edge_sid", "_cf_rid", "_cf_waf_sig"):
            assert v2_codecs[col] == "CODEC(ZSTD(1))", col
        for col in (
            "event_id",
            "batch_id",
            "source_object_key",
            "source_object_version",
            "client_ip",
            "url_is_probe",
            "capture_v1",
            "_cf__fla_encoding_captured_v1",
            "_cf__fla_insight_capture_v1",
            "_cf_status",
            "_cf_bytes",
            "_cf_ttfb",
            "_cf_is_bot",
            "_cf_edge_score_exec_us",
            "_cf_ja3",
            "_cf_ja4",
            "_cf_referer",
            "_cf_tls_ciphers_sha",
            "_cf_ua",
        ):
            assert v2_codecs[col] == "", col

        req_v2_codecs = _codecs_for_table(db, db_name, "request_aggregates_v2")
        assert req_v2_codecs["bucket_start"] == "CODEC(Delta(4), ZSTD(1))"
        assert req_v2_codecs["value"] == ""

        sess_codecs = _codecs_for_table(db, db_name, "session_gap_buckets")
        assert sess_codecs["gap_bucket"] == "CODEC(Delta(4), ZSTD(1))"
        assert sess_codecs["client_ip"] == ""
        assert sess_codecs["ja4"] == ""

        cmcd_sess_codecs = _codecs_for_table(db, db_name, "cmcd_session_minute")
        assert cmcd_sess_codecs["mtp_hist_v"] == "CODEC(ZSTD(1))"
        assert cmcd_sess_codecs["w_mtp_hist_all"] == "CODEC(ZSTD(1))"

        net_codecs = _codecs_for_table(db, db_name, "network_minute_dimensions")
        assert net_codecs["requests"] == ""
        assert net_codecs["tcp_rtt_sk_v"] == "CODEC(ZSTD(1))"
        assert net_codecs["tcp_rtt_sk_wf"] == "CODEC(ZSTD(1))"
