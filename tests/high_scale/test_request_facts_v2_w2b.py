"""End-to-end chDB parity tests for R44 Track T2 (``request_facts_v2`` Wave 2b: sessions, cmcd, rum)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_STRING_CF_KEYS
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale import rum as hs_rum
from backend.high_scale import sessions as hs_sessions
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import CmcdRequest, SessionDetailRequest, SessionsRequest
from tests.high_scale.test_request_facts_v2_migration import (
    _B1,
    _B2,
    _base_v1_row,
    _EmbeddedMigrationClient,
    _exec_ddl_file,
    _has_row_pub_state,
    _insert_v1_rows,
    _isolated_chdb,
    _seed_publication,
    _sql_map,
    _sql_str,
    _strip_test_timings,
    _strip_v2_typed_custom_fields,
)

pytestmark = pytest.mark.no_postgres

_TYPED_CF_BANNED = tuple(
    f"custom_fields['{k}']"
    for k in (
        "asn",
        "edge",
        "elapsed",
        "ottfb",
        "ottlb",
        "resp_bytes",
        "status",
        "tcp_rtt",
        "ts_ms",
        "ttfb",
    )
)
assert not any(k.split("'")[1] in REQUEST_FACTS_V2_STRING_CF_KEYS for k in _TYPED_CF_BANNED)


def _seed_domain_publication(db: Any, service_id: str, domain: str, batch_id: str, state: str = "visible") -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{batch_id}', '{service_id}', '{domain}', 'g1', 'd1', 1, 1, 1, '{state}', 1, "
        "toDateTime64('2026-12-25 13:00:00.000', 3, 'UTC'))"
    )


def _make_service(client: Any, service_id: str, start_dt: datetime, end_dt: datetime) -> HighScaleService:
    wm = ServingWatermark(
        service_id=service_id,
        domain="request",
        owner_epoch=1,
        coverage_start=start_dt,
        coverage_end=end_dt,
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )
    return HighScaleService(service_id=service_id, client=client, cursor_secret=b"k" * 32, request_watermark=wm)


def _strip_subquery_matching(sql: str, prefix: str) -> str:
    while (start := sql.find(prefix)) != -1:
        open_idx = sql.index("(", start)
        depth = 0
        end_idx = len(sql)
        for idx in range(open_idx, len(sql)):
            if sql[idx] == "(":
                depth += 1
            elif sql[idx] == ")":
                depth -= 1
                if depth == 0:
                    end_idx = idx + 1
                    break
        sql = sql[:open_idx] + "()" + sql[end_idx:]
    return sql


def _assert_v2_queries(queries: list[str], *, require_fact_query: bool = True) -> list[str]:
    fact_queries = [q for q in queries if "request_facts" in q]
    if require_fact_query:
        assert fact_queries, f"expected request_facts_v2 queries, got: {queries}"
    for q in fact_queries:
        assert "FROM request_facts\n" not in q and "FROM request_facts " not in q, q
        assert "request_facts_v2" in q, q
        # Strip non-request_facts_v2 branches and rum_vitals_facts CTE/subqueries before checking row-level publication_state.
        for branch in q.split(" UNION ALL "):
            if "request_facts_v2" not in branch:
                continue
            scoped = _strip_subquery_matching(branch, "ttlb_rows AS (SELECT ")
            scoped = _strip_subquery_matching(scoped, "IN (SELECT req_id FROM rum_vitals_facts")
            assert not _has_row_pub_state(scoped), scoped
        for bad in _TYPED_CF_BANNED:
            assert bad not in q, f"typed key leaked into v2 SQL: {bad} in {q}"
    return fact_queries


def _request_row(
    service_id: str,
    event_id: str,
    ts: str,
    batch_id: str,
    *,
    pub: str = "visible",
    client_ip: str = "1.2.3.4",
    country: str = "US",
    url: str = "/index.html",
    cf: dict[str, str],
    cmcd: dict[str, str] | None = None,
) -> dict[str, Any]:
    overrides: dict[str, Any] = {
        "publication_state": pub,
        "client_ip": client_ip,
        "country": country,
        "url": url,
        "custom_fields": cf,
        "cmcd": cmcd or {},
    }
    for k, v in cf.items():
        if f"_cf_{k}" in mig.REQUEST_FACTS_V2_COLUMNS:
            overrides[f"_cf_{k}"] = v
    return _base_v1_row(service_id, event_id, ts, batch_id, **overrides)


def test_wave2b_v1_sql_unchanged_when_flag_false(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    for allow_ipv6 in (False, True):
        packed = hs_sessions._build_packed_sessions_page_sql(
            "service_id = {service_id:String} AND publication_state='visible'",
            ja4_values=["", "t13d1516h2_abc"],
            base_s=1_766_667_600,
            end_s=1_766_671_200,
            sort_by="req_count",
            sort_dir="DESC",
            allow_ipv6=allow_ipv6,
        )
        assert packed is not None
        sql, _ = packed
        assert "FROM request_facts\n" in sql
        assert "request_facts_v2" not in sql
        if allow_ipv6:
            assert "IPv6StringToNumOrDefault(client_ip)" in sql
            assert "position(client_ip, ':') = 0" in sql
        else:
            assert "IPv4StringToNumOrDefault(client_ip)" in sql
    assert hs_sessions._rewrite_sessions_sql_for_table(hs_sessions._SESSIONS_CTE, "request_facts") == (
        hs_sessions._SESSIONS_CTE
    )

    pre, where, _, use_rf = hs_cmcd._filter_clauses(
        {"cache": {"values": ["HIT"]}, "asn": {"values": ["64500"]}}, service_id="svc-1"
    )
    assert use_rf is True
    assert not pre
    assert any("toInt32OrNull(nullIf(custom_fields['asn'], '')) IN" in c for c in where)

    start_dt = datetime(2026, 12, 25, 13, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    dummy_svc = _make_service(_EmbeddedMigrationClient(None), "svc-1", start_dt, end_dt)
    from_table, asn_expr, prewhere, _, _ = hs_cmcd._cmcd_scope(
        dummy_svc, CmcdRequest(filters={"cache": {"values": ["HIT"]}}), start_dt, end_dt
    )
    assert from_table == "request_facts"
    assert asn_expr == "toInt32OrNull(nullIf(custom_fields['asn'], '')) AS asn"
    assert "publication_state='visible'" in prewhere

    captured: list[str] = []

    class _CaptureClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            captured.append(sql)
            if "rum_analytics_counts" in sql:
                return [{"beacons": 0, "pageviews": 0, "interactions": 0, "errors": 0, "sampled": 0}]
            if "rum_analytics_any_data" in sql:
                return [{"has_data": 0}]
            return []

    cap_svc = _make_service(_CaptureClient(), "svc-1", start_dt, end_dt)
    hs_rum.rum_request_log(cap_svc, "rid-1", start_time=start_dt.isoformat(), end_time=end_dt.isoformat())
    assert "FROM request_facts " in captured[-1]
    assert "publication_state='visible'" in captured[-1]
    assert "toInt64OrNull(nullIf(_cf_status, ''))" in captured[-1]

    hs_rum.hs_rum_waterfall(cap_svc, rid="rid-1", start_time=start_dt.isoformat(), end_time=end_dt.isoformat())
    wf_sql = next(q for q in captured if "rum_waterfall_req" in q)
    assert "FROM request_facts " in wf_sql
    assert "publication_state='visible'" in wf_sql
    assert "custom_fields['ottfb']" in wf_sql
    assert "custom_fields['ottlb']" in wf_sql

    captured.clear()
    hs_rum.rum_analytics(cap_svc, start_dt.isoformat(), end_dt.isoformat())
    slow_sql = next(q for q in captured if "req_edge AS" in q)
    assert "FROM request_facts " in slow_sql
    assert "publication_state='visible'" in slow_sql
    assert "any(toFloat64OrNull(nullIf(_cf_elapsed, '')))" in slow_sql
    assert "any(_cf_asn) AS req_asn" in slow_sql


def _seed_sessions_data(
    db: Any,
    seed_client: _EmbeddedMigrationClient,
    *,
    service_id: str,
    vis_batch: str,
    pend_batch: str,
    include_ipv6: bool,
    include_fallback_ip: bool = False,
) -> tuple[str, str, datetime, datetime]:
    start_dt = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = [
        _request_row(
            service_id,
            "cccccccc-cccc-4ccc-8ccc-000000000001",
            "2026-12-25 12:05:00.000",
            vis_batch,
            client_ip="1.2.3.4",
            country="US",
            url="/home",
            cf={
                "ja4": "t13d1516h2_abc",
                "host": "app.example.test",
                "method": "GET",
                "proto": "HTTP/2",
                "status": "200",
                "resp_bytes": "4096",
                "elapsed": "12000",
                "tcp_rtt": "25000",
                "cache": "HIT",
                "pop": "SJC",
                "edge": "true",
                "edge_sid": "esid-1",
                "ua": "Agent/1.0",
                "asn": "64500",
                "ts_ms": str(int(datetime(2026, 12, 25, 12, 5, 0, 450_000, tzinfo=UTC).timestamp() * 1000)),
            },
            cmcd={"sid": "csid-1", "ot": "v", "br": "2000", "bl": "3000"},
        ),
        _request_row(
            service_id,
            "cccccccc-cccc-4ccc-8ccc-000000000002",
            "2026-12-25 12:12:00.250",
            vis_batch,
            client_ip="1.2.3.4",
            country="US",
            url="/api/items",
            cf={
                "ja4": "t13d1516h2_abc",
                "host": "app.example.test",
                "method": "POST",
                "proto": "HTTP/2",
                "status": "404",
                "resp_bytes": "512",
                "elapsed": "45000",
                "tcp_rtt": "35000",
                "cache": "MISS",
                "pop": "SJC",
                "edge": "false",
                "edge_sid": "esid-1",
                "ua": "Agent/1.0",
                "asn": "64500",
            },
        ),
        # Second session for 1.2.3.4 after >30 min gap with NULL typed fields.
        _request_row(
            service_id,
            "cccccccc-cccc-4ccc-8ccc-000000000003",
            "2026-12-25 13:10:00.100",
            vis_batch,
            client_ip="1.2.3.4",
            country="US",
            url="/checkout",
            cf={
                "ja4": "t13d1516h2_abc",
                "host": "app.example.test",
                "method": "GET",
                "proto": "HTTP/2",
                "cache": "PASS",
                "pop": "IAD",
                "edge_sid": "",
                "ua": "Agent/1.0",
            },
        ),
        _request_row(
            service_id,
            "cccccccc-cccc-4ccc-8ccc-000000000004",
            "2026-12-25 12:20:00.500",
            vis_batch,
            client_ip="5.6.7.8",
            country="CA",
            url="/health",
            cf={
                "ja4": "",
                "host": "app.example.test",
                "method": "GET",
                "proto": "HTTP/1.1",
                "status": "500",
                "resp_bytes": "128",
                "elapsed": "9000",
                "tcp_rtt": "15000",
                "cache": "MISS",
                "pop": "IAD",
                "edge": "true",
                "edge_sid": "esid-2",
                "ua": "Probe/1.0",
                "asn": "64501",
            },
        ),
        # Unpublished batch must stay hidden on both v1 and v2.
        _request_row(
            service_id,
            "cccccccc-cccc-4ccc-8ccc-000000000099",
            "2026-12-25 12:25:00.000",
            pend_batch,
            pub="pending",
            client_ip="9.9.9.9",
            country="DE",
            url="/secret",
            cf={"ja4": "t13d1516h2_hidden", "status": "503", "edge": "true", "tcp_rtt": "999000"},
        ),
    ]
    if include_ipv6:
        rows.append(
            _request_row(
                service_id,
                "cccccccc-cccc-4ccc-8ccc-000000000005",
                "2026-12-25 12:30:00.200",
                vis_batch,
                client_ip="2001:db8::1",
                country="GB",
                url="/ipv6-page",
                cf={
                    "ja4": "t13d1516h2_abc",
                    "host": "app.example.test",
                    "method": "GET",
                    "proto": "HTTP/3",
                    "status": "200",
                    "resp_bytes": "2048",
                    "elapsed": "8000",
                    "tcp_rtt": "19000",
                    "cache": "HIT",
                    "pop": "LHR",
                    "edge": "true",
                    "edge_sid": "esid-v6",
                    "ua": "IPv6Agent/1.0",
                    "asn": "64502",
                },
                cmcd={"sid": "csid-v6", "ot": "v", "br": "1500", "bl": "2000"},
            )
        )
    if include_fallback_ip:
        rows.append(
            _request_row(
                service_id,
                "cccccccc-cccc-4ccc-8ccc-000000000006",
                "2026-12-25 12:35:00.000",
                vis_batch,
                client_ip="",
                country="FR",
                url="/missing-ip",
                cf={"ja4": "", "status": "200", "edge": "true", "asn": "64503"},
            )
        )
    _insert_v1_rows(db, rows)
    _seed_publication(db, service_id, vis_batch, "visible")
    _seed_publication(db, service_id, pend_batch, "pending")
    agg_rows = [
        f"('{service_id}', toDateTime('2026-12-25 12:00:00', 'UTC'), 'ja4', 't13d1516h2_abc', 3, '{vis_batch}', 'visible')",
    ]
    if include_ipv6:
        agg_rows.append(
            f"('{service_id}', toDateTime('2026-12-25 12:00:00', 'UTC'), 'is_ipv6', 'true', 1, '{vis_batch}', 'visible')"
        )
    db.query(
        "INSERT INTO request_aggregates "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        + ", ".join(agg_rows)
    )
    _seed_domain_publication(db, service_id, "request_aggregate", vis_batch, "visible")
    report = mig.backfill_request_facts_v2(seed_client, start=start_dt, end=end_dt, now=end_dt, apply=True)
    assert report.ok is True
    _strip_v2_typed_custom_fields(db)
    return start_dt.isoformat(), end_dt.isoformat(), start_dt, end_dt


def test_sessions_wave2b_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    for idx, (svc_id, include_ipv6, include_fb) in enumerate(
        (
            ("svc-w2b-sess-v4", False, False),
            ("svc-w2b-sess-v6", True, False),
            ("svc-w2b-sess-fb", True, True),
        ),
        start=1,
    ):
        with _isolated_chdb() as db:
            _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
            _exec_ddl_file(db, "request_schema.sql", only_table="request_aggregates")
            _exec_ddl_file(db, "cmcd_schema.sql", only_table="cmcd_projection_facts")
            seed_client = _EmbeddedMigrationClient(db)
            vis_batch = f"11111111-1111-4111-8111-00000000010{idx}"
            pend_batch = f"22222222-2222-4222-8222-00000000010{idx}"
            start_iso, end_iso, start_dt, end_dt = _seed_sessions_data(
                db,
                seed_client,
                service_id=svc_id,
                vis_batch=vis_batch,
                pend_batch=pend_batch,
                include_ipv6=include_ipv6,
                include_fallback_ip=include_fb,
            )
            client = _EmbeddedMigrationClient(db)
            service = _make_service(client, svc_id, start_dt, end_dt)
            requests = [
                SessionsRequest(sort_by="req_count", sort_dir="desc", page=1, limit=25),
                SessionsRequest(
                    sort_by="req_count",
                    sort_dir="desc",
                    filters={"status": {"values": ["200", "404"]}, "edge": {"values": ["true", "false"]}},
                ),
                SessionsRequest(sort_by="req_count", sort_dir="desc", flagged_only=True, min_reqs_flag=2),
                SessionsRequest(sort_by="req_count", sort_dir="desc", streaming_only=True),
                SessionsRequest(sort_by="median_rtt_ms", sort_dir="desc"),
                SessionsRequest(sort_by="unique_urls", sort_dir="desc"),
            ]
            for real_ch_mode in (False, True):
                monkeypatch.setattr(hs_sessions, "is_real_clickhouse_client", lambda _c, m=real_ch_mode: m)
                hs_sessions._sessions_memo.cache.clear()
                hs_sessions._ja4_dict_cache.clear()
                if real_ch_mode:
                    # Exercise the production slim-index + packed IPv4/IPv6 path (delta fence has no non-pub subquery).
                    def _rewrite_fence(sql: str, params: dict[str, Any] | None = None) -> str:
                        marker = (
                            "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
                            "WHERE service_id={service_id:String} AND domain='request' "
                            "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
                        )
                        delta = (
                            "(batch_id NOT IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications "
                            "PREWHERE updated_at >= toDateTime64('2026-12-25 12:00:00.000', 3, 'UTC') "
                            "WHERE service_id = {service_id:String} AND domain = 'request' "
                            "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) != 'visible'))"
                        )
                        return sql.replace(marker, delta)

                    client.rewrite_publication_fence = _rewrite_fence  # type: ignore[attr-defined]
                elif hasattr(client, "rewrite_publication_fence"):
                    delattr(client, "rewrite_publication_fence")
                for req in requests:
                    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
                    v1_res = _strip_test_timings(hs_sessions.sessions_endpoint(service, req, start_iso, end_iso))

                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
                    client.executed.clear()
                    v2_res = _strip_test_timings(hs_sessions.sessions_endpoint(service, req, start_iso, end_iso))
                    fact_queries = _assert_v2_queries(client.executed)
                    if real_ch_mode:
                        # On real_ch=True without sub-second bounds, v1 reads raw event_timestamp (dropping ts_ms=.450),
                        # while v2's event_timestamp already carries the folded sub-second precision.
                        v1_norm = {**v1_res, "sessions": [dict(s) for s in v1_res["sessions"]]}
                        v2_norm = {**v2_res, "sessions": [dict(s) for s in v2_res["sessions"]]}
                        for s1, s2 in zip(v1_norm["sessions"], v2_norm["sessions"], strict=True):
                            if (
                                s1["ip"] == "1.2.3.4"
                                and s1["session_start"] == "2026-12-25T12:05:00.000Z"
                                and s2["session_start"] == "2026-12-25T12:05:00.450Z"
                            ):
                                s2["session_start"] = s1["session_start"]
                        assert v2_norm == v1_norm, f"{svc_id} real_ch={real_ch_mode} req={req}"
                    else:
                        assert v2_res == v1_res, f"{svc_id} real_ch={real_ch_mode} req={req}"
                    if real_ch_mode and include_ipv6 and not include_fb and req.sort_by == "req_count":
                        if not req.filters and not req.flagged_only and not req.streaming_only:
                            assert any("ip128" in q and "AS jg" in q for q in fact_queries), fact_queries

                # Detail parity for IPv4 (including sub-second ts_ms) and IPv6.
                detail_targets = [("1.2.3.4", "t13d1516h2_abc")]
                if include_ipv6:
                    detail_targets.append(("2001:db8::1", "t13d1516h2_abc"))
                for ip_val, ja4_val in detail_targets:
                    d_req = SessionDetailRequest(session_token="tok")
                    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
                    v1_det = _strip_test_timings(
                        hs_sessions.sessions_detail(service, d_req, start_iso, end_iso, ip_val, ja4_val)
                    )
                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
                    client.executed.clear()
                    v2_det = _strip_test_timings(
                        hs_sessions.sessions_detail(service, d_req, start_iso, end_iso, ip_val, ja4_val)
                    )
                    _assert_v2_queries(client.executed)
                    assert v2_det == v1_det
                    assert len(v2_det["data"]) >= 1
                    if ip_val == "1.2.3.4":
                        assert any("12:05:00.450" in r["timestamp"] for r in v2_det["data"])


def test_cmcd_wave2b_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "cmcd_schema.sql", only_table="cmcd_projection_facts")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w2b-cmcd"
        start_dt = datetime(2026, 12, 25, 13, 0, tzinfo=UTC)
        end_dt = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()

        rows = [
            _request_row(
                svc_id,
                "dddddddd-dddd-4ddd-8ddd-000000000001",
                "2026-12-25 13:05:00.000",
                _B1,
                country="US",
                cf={"cache": "HIT", "status": "200", "asn": "64500", "edge": "true"},
                cmcd={
                    "sid": "s1",
                    "cid": "c1",
                    "ot": "v",
                    "sf": "h",
                    "st": "v",
                    "bl": "4000",
                    "br": "3000",
                    "mtp": "5000",
                    "tb": "6000",
                    "bs": "false",
                    "su": "true",
                },
            ),
            _request_row(
                svc_id,
                "dddddddd-dddd-4ddd-8ddd-000000000002",
                "2026-12-25 13:10:00.000",
                _B1,
                country="US",
                cf={"cache": "MISS", "status": "200", "asn": "64500", "edge": "true"},
                cmcd={
                    "sid": "s1",
                    "cid": "c1",
                    "ot": "v",
                    "sf": "h",
                    "st": "v",
                    "bl": "1000",
                    "br": "2000",
                    "mtp": "2500",
                    "tb": "6000",
                    "bs": "true",
                    "su": "false",
                },
            ),
            _request_row(
                svc_id,
                "dddddddd-dddd-4ddd-8ddd-000000000003",
                "2026-12-25 13:15:00.000",
                _B1,
                country="CA",
                cf={"cache": "HIT", "status": "200", "asn": "64501", "edge": "true"},
                cmcd={
                    "sid": "s2",
                    "cid": "c2",
                    "ot": "a",
                    "sf": "d",
                    "st": "l",
                    "bl": "8000",
                    "br": "800",
                    "mtp": "9000",
                    "tb": "1000",
                    "bs": "false",
                    "su": "false",
                },
            ),
            # Row with NULL asn and non-200 status.
            _request_row(
                svc_id,
                "dddddddd-dddd-4ddd-8ddd-000000000004",
                "2026-12-25 13:20:00.000",
                _B1,
                country="CA",
                cf={"cache": "HIT", "status": "206", "edge": "true"},
                cmcd={"sid": "s3", "cid": "c2", "ot": "v", "bl": "3500", "br": "1500", "mtp": "4000", "tb": "3000"},
            ),
            # Unpublished batch row must stay excluded.
            _request_row(
                svc_id,
                "dddddddd-dddd-4ddd-8ddd-000000000099",
                "2026-12-25 13:25:00.000",
                _B2,
                pub="pending",
                country="DE",
                cf={"cache": "HIT", "status": "200", "asn": "64599"},
                cmcd={"sid": "s-hidden", "cid": "c-hidden", "ot": "v", "bl": "100", "br": "9999", "bs": "true"},
            ),
        ]
        _insert_v1_rows(db, rows)
        _seed_publication(db, svc_id, _B1, "visible")
        _seed_publication(db, svc_id, _B2, "pending")
        db.query(
            "INSERT INTO cmcd_projection_facts "
            "(service_id, projection_key, request_event_id, event_timestamp, batch_id, publication_state, "
            "cmcd, country, asn) VALUES "
            f"('{svc_id}', toUUID('eeeeeeee-eeee-4eee-8eee-000000000001'), "
            f"toUUID('dddddddd-dddd-4ddd-8ddd-000000000001'), "
            f"toDateTime64('2026-12-25 13:05:00.000', 3, 'UTC'), toUUID('{_B1}'), 'visible', "
            f"{_sql_map(rows[0]['cmcd'])}, 'US', 64500)"
        )
        _seed_domain_publication(db, svc_id, "cmcd", _B1, "visible")
        report = mig.backfill_request_facts_v2(seed_client, start=start_dt, end=end_dt, now=end_dt, apply=True)
        assert report.ok is True
        _strip_v2_typed_custom_fields(db)

        client = _EmbeddedMigrationClient(db)
        service = _make_service(client, svc_id, start_dt, end_dt)
        monkeypatch.setattr(hs_cmcd, "_HS_CMCD_CACHE_TTL", 60.0)
        monkeypatch.setattr(hs_cmcd, "_asn_names", lambda _sid, asns: {a: f"Net{a}" for a in asns})

        for live_mode in (False, True):
            monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _c, m=live_mode: m)
            hs_cmcd._memo.cache.clear()
            for flt in (
                {"cache": {"values": ["HIT", "MISS"]}},
                {"asn": {"values": ["64500"]}, "status": {"values": ["200"]}},
            ):
                req = CmcdRequest(bucket_seconds=300, top_n=10, filters=flt)
                monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
                v1_res = _strip_test_timings(hs_cmcd.cmcd_aggregates(service, req, start_iso, end_iso, None, False))

                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
                client.executed.clear()
                v2_res = _strip_test_timings(hs_cmcd.cmcd_aggregates(service, req, start_iso, end_iso, None, False))
                _assert_v2_queries(client.executed)
                assert v2_res == v1_res
                assert v2_res["has_data"] is True
                assert v2_res["overview"]["active_sessions"] >= 1
                assert len(v2_res["rebuffer_by_asn"]) >= 1

        # Unfiltered query still reads cmcd_projection_facts with row-level publication_state.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        hs_cmcd._memo.cache.clear()
        client.executed.clear()
        unflt = hs_cmcd.cmcd_aggregates(service, CmcdRequest(bucket_seconds=300), start_iso, end_iso, None, False)
        assert unflt["has_data"] is True
        assert all("cmcd_projection_facts" in q and "publication_state='visible'" in q for q in client.executed)


def test_rum_wave2b_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "rum_schema.sql")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w2b-rum"
        start_dt = datetime(2026, 12, 25, 13, 0, tzinfo=UTC)
        end_dt = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()

        ts_ms_val = str(int(datetime(2026, 12, 25, 13, 10, 0, 350_000, tzinfo=UTC).timestamp() * 1000))
        req_rows = [
            _request_row(
                svc_id,
                "ffffffff-ffff-4fff-8fff-000000000001",
                "2026-12-25 13:10:00.000",
                _B1,
                client_ip="1.2.3.4",
                country="US",
                url="/app.js",
                cf={
                    "rid": "rid-v4",
                    "trace_id": "trace-1",
                    "edge_sid": "esid-1",
                    "method": "GET",
                    "host": "cdn.example.test",
                    "status": "200",
                    "cache": "MISS",
                    "pop": "SJC",
                    "city": "San Jose",
                    "region": "California",
                    "asn": "64500",
                    "elapsed": "120000",
                    "ttfb": "0.045",
                    "ottfb": "30000",
                    "ottlb": "85000",
                    "resp_bytes": "8192",
                    "ua": "Browser/1.0",
                    "proto": "HTTP/2",
                    "tls": "TLSv1.3",
                    "ts_ms": ts_ms_val,
                },
                cmcd={"bl": "2500", "br": "1800", "ot": "v", "sf": "h"},
            ),
            _request_row(
                svc_id,
                "ffffffff-ffff-4fff-8fff-000000000002",
                "2026-12-25 13:12:00.200",
                _B1,
                client_ip="2001:db8::1",
                country="GB",
                url="/hero.png",
                cf={
                    "rid": "rid-v6",
                    "trace_id": "trace-2",
                    "edge_sid": "esid-2",
                    "method": "GET",
                    "host": "cdn.example.test",
                    "cache": "HIT",
                    "pop": "LHR",
                    "ua": "Browser/2.0",
                    "proto": "HTTP/3",
                    "tls": "TLSv1.3",
                },
            ),
            _request_row(
                svc_id,
                "ffffffff-ffff-4fff-8fff-000000000099",
                "2026-12-25 13:15:00.000",
                _B2,
                pub="pending",
                client_ip="9.9.9.9",
                url="/hidden",
                cf={"rid": "rid-v4", "status": "503", "elapsed": "999000", "asn": "64599"},
            ),
        ]
        _insert_v1_rows(db, req_rows)
        _seed_publication(db, svc_id, _B1, "visible")
        _seed_publication(db, svc_id, _B2, "pending")
        db.query(
            "INSERT INTO rum_vitals_facts "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, client_id, request_event_id, req_id, "
            "metric_name, metric_value, metric_rating, pathname, country, browser, os, device, city, region, pop, "
            "tls, ttfb, edge_sid, trace_id, resource_url, asn, sample_rate) VALUES "
            f"('{svc_id}', toUUID('10000000-0000-4000-8000-000000000001'), "
            "toDateTime64('2026-12-25 13:10:01.000', 3, 'UTC'), toDateTime64('2026-12-25 13:10:01.000', 3, 'UTC'), "
            f"'k', 'v', 1, 't', toUUID('{_B1}'), 'visible', 'c1', NULL, 'rid-v4', "
            "'ttlb', 150.0, 'good', '/page', 'US', 'Chrome', 'macOS', 'desktop', 'San Jose', 'California', 'SJC', "
            "'TLSv1.3', 45.0, 'esid-1', 'trace-1', 'https://cdn.example.test/app.js', '', 1.0), "
            f"('{svc_id}', toUUID('10000000-0000-4000-8000-000000000002'), "
            "toDateTime64('2026-12-25 13:12:01.000', 3, 'UTC'), toDateTime64('2026-12-25 13:12:01.000', 3, 'UTC'), "
            f"'k', 'v', 2, 't', toUUID('{_B1}'), 'visible', 'c2', NULL, 'rid-v6', "
            "'ttlb', 80.0, 'good', '/page', 'GB', 'Safari', 'iOS', 'mobile', 'London', 'England', 'LHR', "
            "'TLSv1.3', 20.0, 'esid-2', 'trace-2', 'https://cdn.example.test/hero.png', '', 1.0), "
            f"('{svc_id}', toUUID('10000000-0000-4000-8000-000000000003'), "
            "toDateTime64('2026-12-25 13:10:02.000', 3, 'UTC'), toDateTime64('2026-12-25 13:10:02.000', 3, 'UTC'), "
            f"'k', 'v', 3, 't', toUUID('{_B1}'), 'visible', 'c1', NULL, 'rid-v4', "
            "'lcp', 1200.0, 'good', '/page', 'US', 'Chrome', 'macOS', 'desktop', 'San Jose', 'California', 'SJC', "
            "'TLSv1.3', 45.0, 'esid-1', 'trace-1', '', '64500', 1.0)"
        )
        db.query(
            "INSERT INTO rum_error_facts "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, client_id, request_event_id, req_id, "
            "error_message, error_file, pathname, country, error_line, error_col, browser, os, device, city, "
            "region, pop, tls, ttfb, edge_sid, trace_id, resource_url, asn, sample_rate) VALUES "
            f"('{svc_id}', toUUID('20000000-0000-4000-8000-000000000001'), "
            "toDateTime64('2026-12-25 13:10:03.000', 3, 'UTC'), toDateTime64('2026-12-25 13:10:03.000', 3, 'UTC'), "
            f"'k', 'v', 1, 't', toUUID('{_B1}'), 'visible', 'c1', NULL, 'rid-v4', "
            "'boom', 'app.js', '/page', 'US', 10, 2, 'Chrome', 'macOS', 'desktop', 'San Jose', 'California', 'SJC', "
            "'TLSv1.3', 45.0, 'esid-1', 'trace-1', 'https://cdn.example.test/app.js', '64500', 1.0)"
        )
        _seed_domain_publication(db, svc_id, "rum_vitals", _B1, "visible")
        _seed_domain_publication(db, svc_id, "rum_errors", _B1, "visible")
        report = mig.backfill_request_facts_v2(seed_client, start=start_dt, end=end_dt, now=end_dt, apply=True)
        assert report.ok is True
        _strip_v2_typed_custom_fields(db)

        client = _EmbeddedMigrationClient(db)
        service = _make_service(client, svc_id, start_dt, end_dt)
        subsec_start = "2026-12-25T13:10:00.200Z"
        subsec_end = "2026-12-25T13:10:00.500Z"

        for real_ch_mode in (False, True):
            monkeypatch.setattr(hs_rum, "is_real_clickhouse_client", lambda _c, m=real_ch_mode: m)
            hs_rum._rum_memo.cache.clear()

            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            v1_analytics = _strip_test_timings(hs_rum.rum_analytics(service, start_iso, end_iso))
            v1_log_v4 = hs_rum.rum_request_log(service, "rid-v4", start_time=subsec_start, end_time=subsec_end)
            v1_log_v6 = hs_rum.rum_request_log(service, "rid-v6", start_time=start_iso, end_time=end_iso)
            v1_wf_rid = hs_rum.hs_rum_waterfall(service, rid="rid-v4", start_time=subsec_start, end_time=subsec_end)
            v1_wf_trace = hs_rum.hs_rum_waterfall(service, trace_id="trace-1", start_time=start_iso, end_time=end_iso)
            v1_wf_esid = hs_rum.hs_rum_waterfall(service, edge_sid="esid-2", start_time=start_iso, end_time=end_iso)

            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            client.executed.clear()
            v2_analytics = _strip_test_timings(hs_rum.rum_analytics(service, start_iso, end_iso))
            _assert_v2_queries(client.executed)
            assert v2_analytics == v1_analytics
            assert v2_analytics["slowest_networks"][0]["asn"] == "AS64500"
            assert v2_analytics["slowest_urls"][0]["edge_avg"] == 120.0

            client.executed.clear()
            v2_log_v4 = hs_rum.rum_request_log(service, "rid-v4", start_time=subsec_start, end_time=subsec_end)
            _assert_v2_queries(client.executed)
            assert v2_log_v4 == v1_log_v4
            assert v2_log_v4["found"] is True
            assert v2_log_v4["request"]["timestamp"] == "2026-12-25T13:10:00.350Z"
            assert v2_log_v4["request"]["client_ip"] == "1.2.3.4"
            assert v2_log_v4["request"]["asn"] == "64500"

            client.executed.clear()
            v2_log_v6 = hs_rum.rum_request_log(service, "rid-v6", start_time=start_iso, end_time=end_iso)
            _assert_v2_queries(client.executed)
            assert v2_log_v6 == v1_log_v6
            assert v2_log_v6["request"]["client_ip"] == "2001:db8::1"
            assert v2_log_v6["request"]["status"] is None

            for v1_wf, wf_kwargs in (
                (v1_wf_rid, {"rid": "rid-v4", "start_time": subsec_start, "end_time": subsec_end}),
                (v1_wf_trace, {"trace_id": "trace-1", "start_time": start_iso, "end_time": end_iso}),
                (v1_wf_esid, {"edge_sid": "esid-2", "start_time": start_iso, "end_time": end_iso}),
            ):
                client.executed.clear()
                v2_wf = hs_rum.hs_rum_waterfall(service, **wf_kwargs)
                _assert_v2_queries(client.executed)
                assert v2_wf == v1_wf
                assert v2_wf["found"] is True

        # Confirm zero stale custom_fields in sql helper checks (sanity check against empty map).
        assert json.loads(
            str(
                db.query(
                    f"SELECT count() AS n FROM request_facts_v2 WHERE service_id = {_sql_str(svc_id)} "
                    "AND mapContains(custom_fields, 'ottfb')",
                    "JSON",
                )
            )
        )["data"][0]["n"] in (0, "0")
