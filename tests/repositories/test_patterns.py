import pytest

from backend.repositories.patterns import Drain, matches_template, pre_mask_url

pytestmark = pytest.mark.no_postgres


def test_pre_mask_url():
    tokens = pre_mask_url("/api/v1/users/123/profile?action=view")
    assert tokens == ["api", "v1", "users", "<NUM>", "profile", "?action=<QS>"]

    tokens2 = pre_mask_url("/auth/token/0a1b2c3d-4e5f-6a7b-8c9d-0a1b2c3d4e5f")
    assert tokens2 == ["auth", "token", "<UUID>"]


def test_drain_clustering():
    urls = ["/api/v1/items/1/a", "/api/v1/items/2/a", "/api/v1/items/3/a", "/api/v1/checkout/fail"]
    drain = Drain(depth=4, sim_threshold=0.4)
    all_tokens = [pre_mask_url(url) for url in urls]

    for tokens in all_tokens:
        drain.train(tokens)

    templates = [c["template"] for c in drain.clusters]
    assert ["api", "v1", "checkout", "fail"] in templates


def test_critical_denoise_semantic_rule():

    templates = [["api", "v1", "<*>", "<*>"], ["api", "v1", "checkout", "fail"]]

    templates.sort(key=lambda t: (sum(1 for x in t if x == "<*>"), -len(t)))

    assert templates[0] == ["api", "v1", "checkout", "fail"]
    assert templates[1] == ["api", "v1", "<*>", "<*>"]

    tokens = ["api", "v1", "checkout", "fail"]
    match_idx = None
    for i, t in enumerate(templates):
        if matches_template(tokens, t):
            match_idx = i
            break

    assert match_idx == 0


def test_get_patterns_orders_by_count_desc_and_sets_capped():
    from datetime import UTC, datetime
    from unittest.mock import MagicMock

    from backend.high_scale.patterns import get_patterns
    from backend.repositories.patterns import PatternsRequest

    client = MagicMock()
    client.execute.return_value = [
        {
            "url": f"/item/{i}",
            "sample_req_ids": ["r1"],
            "sample_timestamps": [int(datetime.now(UTC).timestamp())],
            "w_count": 1,
            "b_count": 0,
        }
        for i in range(50000)
    ]
    svc = MagicMock()
    svc.service_id = "svc-test"
    svc.client = client

    res = get_patterns(svc, PatternsRequest(window_size_hrs=1, baseline_hours=24))
    executed_sql = client.execute.call_args.args[0]
    assert "ORDER BY count() DESC" in executed_sql
    assert "LIMIT 50000" in executed_sql
    assert res.capped is True


def test_drain_handles_multiple_empty_token_urls_without_zero_division():
    drain = Drain(depth=4, sim_threshold=0.4)
    for url in ("/", "/?", "//"):
        drain.train(pre_mask_url(url))
    assert drain.seq_dist([], []) == 1.0
    assert len(drain.clusters) == 1


def test_get_patterns_respects_request_facts_v2_read_flag_and_runs_on_chdb(monkeypatch):
    import json
    from datetime import UTC, datetime, timedelta
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    from uuid import uuid4

    from backend.core.clickhouse.params import _date_value
    from backend.high_scale import request_facts_v2_migration as mig
    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
    from backend.high_scale.patterns import get_patterns
    from backend.repositories.patterns import PatternsRequest

    # Flag OFF targets request_facts with row-level publication_state='visible'.
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    mock_client = MagicMock()
    mock_client.execute.return_value = []
    mock_client._has_materialized_cf_columns.return_value = False
    get_patterns(
        SimpleNamespace(service_id="svc-pat", client=mock_client),
        PatternsRequest(window_size_hrs=1, baseline_hours=24),
    )
    v1_sql = mock_client.execute.call_args.args[0]
    assert "FROM request_facts\n" in v1_sql
    assert "publication_state='visible'" in v1_sql

    # Flag ON targets request_facts_v2 without publication_state and executes cleanly in chDB (both with and without _cf_rid rewrite).
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    sql_root = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
    now = datetime.now(UTC).replace(microsecond=0)
    ts = (now - timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.123")
    b_vis = "11111111-1111-4111-8111-111111111111"
    b_pend = "22222222-2222-4222-8222-222222222222"
    db_name = f"pat_v2_{uuid4().hex[:12]}"

    class _ChdbPatternClient:
        def __init__(self, db, *, use_cf: bool) -> None:
            self.db = db
            self.use_cf = use_cf
            self.executed: list[str] = []

        def _has_materialized_cf_columns(self) -> bool:
            return self.use_cf

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            self.executed.append(sql)
            bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
            raw = str(self.db.query(sql, "JSON", params=bound)).strip()
            return json.loads(raw)["data"] if raw else []

    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        db.query("SET session_timezone='UTC'")
        try:
            for filename, table_name in (
                ("request_facts_v2_schema.sql", mig.TARGET_TABLE),
                ("publication_schema.sql", "high_scale_batch_publications"),
            ):
                ddl = prepare_schema_sql((sql_root / filename).read_text("utf-8"), replicated=False)
                for stmt in ddl.split(";"):
                    cleaned = "\n".join(ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")).strip()
                    if cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {table_name}"):
                        db.query(cleaned)
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                f"('{b_vis}', 'svc-pat', 'request', 'g1', 'd1', 2, 2, 1, 'visible', 1, toDateTime64('{ts}', 3, 'UTC')), "
                f"('{b_pend}', 'svc-pat', 'request', 'g1', 'd2', 1, 0, 0, 'pending', 1, toDateTime64('{ts}', 3, 'UTC'))"
            )
            db.query(
                "INSERT INTO request_facts_v2 "
                "(service_id, event_id, event_timestamp, ingest_timestamp, batch_id, country, url, custom_fields, `_cf_rid`) VALUES "
                f"('svc-pat', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1', toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), toUUID('{b_vis}'), 'US', '/api/items/1', map('rid', 'req-1'), 'req-1'), "
                f"('svc-pat', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2', toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), toUUID('{b_vis}'), 'US', '/api/items/2', map('rid', 'req-2'), 'req-2'), "
                f"('svc-pat', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3', toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), toUUID('{b_pend}'), 'US', '/secret/pending', map('rid', 'req-pend'), 'req-pend')"
            )
            for use_cf in (False, True):
                c = _ChdbPatternClient(db, use_cf=use_cf)
                resp = get_patterns(
                    SimpleNamespace(service_id="svc-pat", client=c),
                    PatternsRequest(window_size_hrs=1, baseline_hours=24, clamp_end=now.isoformat()),
                )
                sql = c.executed[0]
                assert "FROM request_facts_v2\n" in sql
                assert "publication_state='visible'" not in sql
                assert ("`_cf_rid`" in sql) is use_cf
                assert sum(cl.count for cl in resp.clusters) == 2
                sample_ids = {rid for cl in resp.clusters for rid in cl.sample_req_ids}
                assert sample_ids == {"req-1", "req-2"}
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")
