"""chDB parity and SQL-gating tests for ``request_facts_v2`` Wave 2a (security, breakdowns, bubbleup)."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_STRING_CF_KEYS
from backend.high_scale import _common
from backend.high_scale import breakdowns as hs_breakdowns
from backend.high_scale import bubbleup as hs_bubbleup
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale import security as hs_security
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics.bubbleup import BubbleUpRequest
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
    _strip_test_timings,
    _strip_v2_typed_custom_fields,
)

pytestmark = pytest.mark.no_postgres

_TYPED_CF_PATTERNS = tuple(
    re.compile(rf"custom_fields\[(?:'{re.escape(k)}'|\"?{re.escape(k)}\"?)\]")
    for k in sorted(_common._V2_TYPED_CF_KEYS)
)
_TYPED_CF_PARAM_KEYS = _common._V2_TYPED_CF_KEYS


def _clear_security_memo() -> None:
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()


def _assert_v2_sql_clean(sql: str, params: dict[str, Any] | None = None) -> None:
    assert "FROM request_facts " not in sql, sql
    assert "request_facts_v2" in sql, sql
    for branch in sql.split(" UNION ALL "):
        if "request_facts_v2" in branch:
            assert not _has_row_pub_state(branch), branch
    for pat in _TYPED_CF_PATTERNS:
        assert not pat.search(sql), f"typed key accessed via custom_fields in {sql}"
    if params:
        for pk, pv in params.items():
            if pk.startswith("dim_") and pv in _TYPED_CF_PARAM_KEYS:
                raise AssertionError(f"typed key {pv!r} passed via Map param {pk} in {sql}")


def _assert_v2_queries_clean(queries: list[str]) -> None:
    fact_queries = [q for q in queries if "request_facts" in q]
    assert fact_queries, f"expected request_facts_v2 queries, got: {queries}"
    for q in fact_queries:
        _assert_v2_sql_clean(q)


def _seed_v1_and_backfill_wave2a(
    db: Any,
    client: _EmbeddedMigrationClient,
    *,
    service_id: str,
) -> tuple[str, str, datetime, datetime]:
    now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=1)
    h2 = now - timedelta(hours=2)

    def _row(
        idx: int,
        ts: str,
        bid: str,
        *,
        pub: str = "visible",
        ip: str = "1.2.3.4",
        country: str = "US",
        url: str = "/api/v1?a=1",
        cf: dict[str, str],
        capture_v1: int = 0xFFFFFFFF,
    ) -> dict[str, Any]:
        eid = f"cccccccc-cccc-4ccc-8ccc-{idx:012d}"
        overrides: dict[str, Any] = {
            "publication_state": pub,
            "client_ip": ip,
            "country": country,
            "url": url,
            "capture_v1": capture_v1,
            "custom_fields": cf,
        }
        for k, v in cf.items():
            if f"_cf_{k}" in mig.REQUEST_FACTS_V2_COLUMNS:
                overrides[f"_cf_{k}"] = v
        return _base_v1_row(service_id, eid, ts, bid, **overrides)

    rows: list[dict[str, Any]] = []
    # 12 baseline rows in h2 (for bubbleup comparison) + 18 selection rows in h1 (security, breakdowns, bubbleup).
    for i in range(1, 13):
        ts = h2.strftime(f"%Y-%m-%d %H:{10 + i:02d}:00.250")
        cf = {
            "cache": "HIT",
            "pop": "SJC",
            "city": "San Jose",
            "country": "US",
            "method": "GET",
            "proto": "HTTP/2",
            "host": "example.com",
            "resp_header_content_encoding": "gzip",
            "edge_sid": "sid-base",
            "status": "200",
            "asn": "64500",
            "edge": "true",
            "ttl": "120.4",
            "waf_sig": "SQLI",
            "ua": "Mozilla/5.0 Baseline",
        }
        rows.append(_row(100 + i, ts, _B1, ip="203.0.113.10", country="US", url="/home?x=1", cf=cf))

    for i in range(1, 19):
        # Spread across 3 buckets within h1: minutes 05..22.
        # Rows 1..6: IPv6 observed (mixed true/false); 7..12: IPv4 only (false); 13..18: unobserved is_ipv6.
        minute = 5 + i
        ts = h1.strftime(f"%Y-%m-%d %H:{minute:02d}:{(i * 3) % 60:02d}.250")
        ip = (
            ""
            if i == 18
            else ("2001:db8::1" if i % 6 == 0 else ("2001:db8::2" if i % 6 == 3 else f"198.51.100.{(i % 5) + 1}"))
        )
        country = "US" if i % 3 != 0 else "CA"
        pop = "SJC" if i % 2 == 1 else ("IAD" if i % 4 == 2 else "ORD")
        status = "500" if i <= 7 else ("404" if i <= 10 else "200")
        is_bot_val = "true" if i <= 4 else ("false" if i <= 8 else ("invalid" if i == 9 else ""))
        ja3 = "ja3-a" if i <= 6 else ("ja3-b" if i <= 10 else ("ja3-c" if i <= 14 else ""))
        ja4 = "ja4-fallback" if i > 14 else ""
        is_ipv6_val = (
            ("true" if i % 2 == 0 else "false") if i <= 6 else ("0" if i <= 12 else ("maybe" if i == 13 else ""))
        )
        waf_sig = (
            "SQLI, VERIFIED-BOT.search-engine, VERIFIED-BOT.ai"
            if i in (1, 2, 3)
            else ("VERIFIED-BOT.monitor" if i in (4, 5) else ("XSS" if i in (6, 7) else ""))
        )
        ngwaf_bot = "goodbot" if i in (1, 2, 3, 4) else ""
        ua = (
            "Mozilla/5.0 (compatible; Googlebot/2.1)"
            if i in (1, 2, 3, 4)
            else (
                "Acme-User/1.0"
                if i in (5, 6)
                else ("Mozilla/5.0 Chrome/120.0" if i in (7, 8, 9, 10) else "CustomAgent/1.0")
            )
        )
        referer = "https://www.example.org/page" if i in (7, 8) else ("-" if i == 9 else "")
        rtt_min = (
            "5000"
            if i in (1, 2)  # tunnel: 5000 / 100000 = 0.05 < 0.1
            else (
                "30000"
                if i in (3, 4)  # wifi: 30000 / 100000 = 0.3 < 0.7
                else (
                    "90000"
                    if i in (5, 6)  # direct: 90000 / 100000 = 0.9 >= 0.7
                    else ("1000" if i == 7 else ("0" if i == 8 else ""))  # i=7 impossible dist, i=8 zero, rest NULL
                )
            )
        )
        tcp_rtt = "100000" if i <= 6 else ("20000" if i == 7 else "")
        # SJC is ~37.34, -121.89; placing i=7 in Sydney gives impossible distance for rtt_min=1ms.
        lat = "-33.8688" if i == 7 else ("37.3382" if i <= 6 else "")
        lon = "151.2093" if i == 7 else ("-121.8863" if i <= 6 else "")
        asn = "" if i in (2, 16, 17, 18) else ("64500" if i % 2 == 1 else "64501")
        cf = {
            "cache": "MISS" if i % 2 == 1 else "HIT",
            "pop": pop,
            "city": "San Jose" if pop == "SJC" else ("Ashburn" if pop == "IAD" else "Chicago"),
            "method": "POST" if i <= 7 else "GET",
            "proto": "HTTP/3" if i % 3 == 0 else "HTTP/2",
            "host": "api.example.com" if i <= 8 else "example.com",
            "resp_header_content_encoding": "br" if i % 2 == 0 else "gzip",
            "edge_sid": f"sid-{i % 3}",
            "status": status,
            "asn": asn,
            "edge": "true" if i % 2 == 0 else "false",
            "ttl": "60.6" if i % 3 == 0 else ("30.2" if i % 3 == 1 else ""),
            "tls_ciphers_sha": f"sha-{(i % 3) + 1}" if i <= 15 else "",
            "tls_cipher": "TLS_AES_128_GCM_SHA256" if i % 2 == 0 else "TLS_AES_256_GCM_SHA384",
            "req_header_bytes": "" if i == 17 else ("0" if i == 16 else str(100 + i * 250)),
            "conn_requests": "" if i == 17 else ("0" if i == 16 else str([1, 2, 5, 10, 50][i % 5])),
            "is_ipv6": is_ipv6_val,
            "p_type": "H" if i in (1, 2, 3) else ("A" if i in (4, 5) else ("vpn" if i == 6 else "")),
            "waf_sig": waf_sig,
            "waf_req_id": f"wreq-{i}" if i in (5, 6) else "",
            "ngwaf_bot": ngwaf_bot,
            "ngwaf_wellknown_bot": "Googlebot" if i in (1, 2) else "",
            "ngwaf_bot_category": "search" if ngwaf_bot else "",
            "ua": ua,
            "referer": referer,
            "resp_bytes": "" if i == 17 else str(1000 * i),
            "rtt_min": rtt_min,
            "tcp_rtt": tcp_rtt,
            "lat": lat,
            "lon": lon,
            "ja3": ja3,
            "ja4": ja4,
            "waf_logged_rules": "r1" if i in (1, 2) else "",
            "waf_blocked_rules": "b1" if i == 3 else "",
            "is_bot": is_bot_val,
            "_fla_insight_capture_v1": "15" if i <= 10 else "",
        }
        # Strip empty keys on row 18 to exercise absent Map keys vs NULL typed columns.
        if i == 18:
            cf = {k: v for k, v in cf.items() if v != ""}
        rows.append(
            _row(
                i,
                ts,
                _B1,
                ip=ip,
                country=country,
                url="/api/v1?tok=abc" if i <= 8 else "/static/app.js",
                cf=cf,
                capture_v1=0 if i in (11, 12) else 0xFFFFFFFF,
            )
        )

    # Unpublished batch row that must remain invisible on both v1 and v2.
    rows.append(
        _row(
            999,
            h1.strftime("%Y-%m-%d %H:12:00.000"),
            _B2,
            pub="pending",
            ip="9.9.9.9",
            country="ZZ",
            url="/hidden",
            cf={
                "cache": "MISS",
                "pop": "FRA",
                "status": "503",
                "asn": "64599",
                "tls_ciphers_sha": "sha-hidden",
                "tls_cipher": "HIDDEN_CIPHER",
                "req_header_bytes": "999999",
                "conn_requests": "999",
                "is_ipv6": "true",
                "p_type": "tor",
                "waf_sig": "VERIFIED-BOT.hidden",
                "ngwaf_bot": "hiddenbot",
                "ua": "Googlebot/hidden",
                "rtt_min": "100",
                "tcp_rtt": "50000",
                "ja3": "ja3-hidden",
                "is_bot": "true",
            },
        )
    )

    _insert_v1_rows(db, rows)
    _seed_publication(db, service_id, _B1, "visible")
    _seed_publication(db, service_id, _B2, "pending")
    report = mig.backfill_request_facts_v2(client, start=h2, end=now, now=now, apply=True)
    assert report.ok is True
    _strip_v2_typed_custom_fields(db)
    return h1.isoformat(), now.isoformat(), h1, now


def _make_service(
    client: _EmbeddedMigrationClient, svc_id: str, start_dt: datetime, end_dt: datetime
) -> HighScaleService:
    wm = ServingWatermark(
        service_id=svc_id,
        domain="request",
        owner_epoch=1,
        coverage_start=start_dt - timedelta(hours=1),
        coverage_end=end_dt,
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )
    return HighScaleService(
        service_id=svc_id, client=client, cursor_secret=b"w2a-test-secret-32-bytes-000000!", request_watermark=wm
    )


def test_wave2a_v1_sql_unchanged_when_flag_false(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    spec_fp = hs_security.SECURITY_BREAKDOWN_SPECS["tls_fingerprints"]
    spec_cipher = hs_security.SECURITY_BREAKDOWN_SPECS["tls_ciphers"]
    spec_status = hs_breakdowns.DimensionBreakdownSpec("status", "status", "status", "st")
    spec_ip = hs_breakdowns.DimensionBreakdownSpec("ip", "client_ip", "ip", "ip")
    spec_csv = hs_breakdowns.DimensionBreakdownSpec("waf", "waf_sig_ind", "sig", "w")

    for spec in (spec_fp, spec_cipher, spec_status, spec_ip, spec_csv):
        s_sql = hs_breakdowns.build_standalone_breakdown_sql(spec, is_real_ch=False)
        c_sql = hs_breakdowns.build_coalesced_breakdown_branch(spec, pk_sample="", include_v3_col=True)
        assert "FROM request_facts " in s_sql
        assert "FROM request_facts " in c_sql
        assert "request_facts_v2" not in s_sql and "request_facts_v2" not in c_sql
        assert "`_cf_" not in s_sql and "`_cf_" not in c_sql
        assert "IPv6NumToString" not in s_sql and "IPv6NumToString" not in c_sql

    assert hs_security._is_ipv6_expr() == hs_security._IS_IPV6
    assert hs_security._ipv6_observed_expr() == hs_security._IPV6_OBSERVED
    assert hs_security._is_bot_expr() == hs_security._IS_BOT
    assert hs_security._bot_observed_expr() == hs_security._BOT_OBSERVED
    assert hs_security._req_header_bytes_expr() == "toUInt64OrNull(custom_fields['req_header_bytes'])"
    assert hs_security._conn_requests_expr() == "toUInt64OrNull(custom_fields['conn_requests'])"
    assert hs_security._proxy_source() == hs_security._PROXY_SOURCE

    class _StubClient:
        def __init__(self) -> None:
            self.sqls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            self.sqls.append(sql)
            return [{"sel_total": 10, "base_total": 10}] if "sel_total" in sql else []

    stub = _StubClient()
    ctx = SimpleNamespace(analyst_session=SimpleNamespace(role="admin"))
    hs_bubbleup.bubbleup(
        SimpleNamespace(service_id="svc-v1", client=stub),
        BubbleUpRequest(dimensions=["status", "client_ip"]),
        ctx,
        "2026-12-25T13:00:00Z",
        "2026-12-25T14:00:00Z",
    )
    assert len(stub.sqls) == 2
    for q in stub.sqls:
        assert "FROM request_facts" in q
        assert "request_facts_v2" not in q
        assert "publication_state='visible'" in q
        assert "`_cf_" not in q

    # Explicit table="request_facts" keeps v1 SQL even while HIGH_SCALE_REQUEST_FACTS_V2_READ=1.
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    explicit_v1 = hs_breakdowns.build_standalone_breakdown_sql(spec_status, is_real_ch=False, table="request_facts")
    assert "FROM request_facts " in explicit_v1
    assert "`_cf_" not in explicit_v1


def test_breakdowns_wave2a_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    specs = (
        hs_security.SECURITY_BREAKDOWN_SPECS["tls_fingerprints"],
        hs_security.SECURITY_BREAKDOWN_SPECS["tls_ciphers"],
        hs_breakdowns.DimensionBreakdownSpec(
            "status", "status", "status", "st", include_share_pct=True, tie_break_asc=True
        ),
        hs_breakdowns.DimensionBreakdownSpec("edge", "edge", "edge", "ed", tie_break_asc=True),
        hs_breakdowns.DimensionBreakdownSpec("ttl", "ttl", "ttl", "tl", tie_break_asc=True),
        hs_breakdowns.DimensionBreakdownSpec(
            "client_ip", "client_ip", "ip", "ip", include_uniq_ip=False, tie_break_asc=True
        ),
        hs_breakdowns.DimensionBreakdownSpec("waf_sig_ind", "waf_sig_ind", "sig", "ws", tie_break_asc=True),
    )

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w2a-brk"
        start_iso, end_iso, start_dt, end_dt = _seed_v1_and_backfill_wave2a(db, seed_client, service_id=svc_id)
        client = _EmbeddedMigrationClient(db)
        params = {"service_id": svc_id, "start": start_dt, "end": end_dt}

        def _where(table: str) -> str:
            fence = _common.visible_publication_fence_sql("request", table=table)
            return (
                f"service_id={{service_id:String}} AND {fence} "
                "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)}"
            )

        for spec in specs:
            for real_ch in (False, True):
                monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
                v1_sql = hs_breakdowns.build_standalone_breakdown_sql(spec, is_real_ch=real_ch).replace(
                    "__WHERE__", _where("request_facts")
                )
                v1_rows = hs_breakdowns.shape_standalone_breakdown_rows(spec, client.execute(v1_sql, params))

                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
                v2_sql = hs_breakdowns.build_standalone_breakdown_sql(spec, is_real_ch=real_ch).replace(
                    "__WHERE__", _where("request_facts_v2")
                )
                _assert_v2_sql_clean(v2_sql)
                v2_rows = hs_breakdowns.shape_standalone_breakdown_rows(spec, client.execute(v2_sql, params))
                assert v2_rows == v1_rows, f"standalone mismatch for {spec.section} real_ch={real_ch}"
                assert v2_rows, f"expected rows for {spec.section}"

        # Coalesced UNION ALL branch parity.
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        v1_union = " UNION ALL ".join(
            hs_breakdowns.build_coalesced_breakdown_branch(spec, pk_sample="", include_v3_col=True).replace(
                "__WHERE__", _where("request_facts")
            )
            for spec in specs
        )
        v1_union_rows = client.execute(v1_union, params)

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        v2_union = " UNION ALL ".join(
            hs_breakdowns.build_coalesced_breakdown_branch(spec, pk_sample="", include_v3_col=True).replace(
                "__WHERE__", _where("request_facts_v2")
            )
            for spec in specs
        )
        _assert_v2_sql_clean(v2_union)
        v2_union_rows = client.execute(v2_union, params)

        for spec in specs:
            assert hs_breakdowns.shape_coalesced_breakdown_rows(
                spec, v2_union_rows, stride=1
            ) == hs_breakdowns.shape_coalesced_breakdown_rows(spec, v1_union_rows, stride=1), (
                f"coalesced mismatch for {spec.section}"
            )


def _canonical_bubbleup(res: dict[str, Any]) -> dict[str, Any]:
    dims = [
        {
            **d,
            "values": sorted(d["values"], key=lambda v: (-v["delta"], v["value"])),
        }
        for d in res["dimensions"]
    ]
    dims.sort(key=lambda d: (-(d["unique_ratio"] <= 0.90), -d["divergence"], d["dimension"]))
    return {**res, "dimensions": dims}


def _strip_proxies_timings(obj: dict[str, Any]) -> Any:
    return _strip_test_timings({k: v for k, v in obj.items() if k != "_section_timings"})


def _canonical_security(res: dict[str, Any]) -> dict[str, Any]:
    out = dict(res)
    if "tls_fingerprints" in out and isinstance(out["tls_fingerprints"], list):
        out["tls_fingerprints"] = sorted(
            out["tls_fingerprints"], key=lambda r: (-r["request_count"], str(r["fingerprint"]))
        )
    if "tls_fp" in out and isinstance(out["tls_fp"], list):
        out["tls_fp"] = sorted(out["tls_fp"], key=lambda r: (-r["request_count"], str(r["fingerprint"])))
    if "proxy_dist" in out and isinstance(out["proxy_dist"], list):
        out["proxy_dist"] = sorted(out["proxy_dist"], key=lambda r: (-r["count"], str(r["type"])))
    if "top_ips_header" in out and isinstance(out["top_ips_header"], list):
        out["top_ips_header"] = sorted(out["top_ips_header"], key=lambda r: (-r["max_header"], str(r["ip"])))
    if "top_ips" in out and isinstance(out["top_ips"], list):
        out["top_ips"] = sorted(out["top_ips"], key=lambda r: (-r["max_header"], str(r["ip"])))
    if "traffic_quality" in out and isinstance(out["traffic_quality"], list):
        out["traffic_quality"] = sorted(out["traffic_quality"], key=lambda r: (-r["value"], str(r["label"])))
    return out


def _dump_if_model(obj: Any) -> Any:
    return obj.model_dump() if hasattr(obj, "model_dump") else obj


def test_bubbleup_wave2a_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w2a-bub"
        start_iso, end_iso, start_dt, end_dt = _seed_v1_and_backfill_wave2a(db, seed_client, service_id=svc_id)
        client = _EmbeddedMigrationClient(db)
        service = _make_service(client, svc_id, start_dt, end_dt)

        class _RewritingMigrationClient(_EmbeddedMigrationClient):
            def __init__(self, inner_db: Any) -> None:
                super().__init__(inner_db)
                self.raw_executed: list[str] = []

            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                self.raw_executed.append(sql)
                tbl = "request_facts_v2" if "request_facts_v2" in sql else "request_facts"
                return super().execute(rewrite_materialized_cf_sql(sql, params, table=tbl), params)

        rw_client = _RewritingMigrationClient(db)
        rw_service = _make_service(rw_client, svc_id, start_dt, end_dt)
        base_start = (start_dt - timedelta(hours=1)).isoformat()
        base_end = start_dt.isoformat()

        cases = [
            (
                "admin",
                BubbleUpRequest(baseline_start_time=base_start, baseline_end_time=base_end),
            ),
            (
                "admin",
                BubbleUpRequest(
                    baseline_start_time=base_start,
                    baseline_end_time=base_end,
                    dimensions=["status", "asn", "edge", "ttl", "client_ip", "waf_sig_ind", "pop"],
                    filters={
                        "status": {"mode": ">=", "values": [200]},
                        "client_ip": {"mode": "!~", "values": [r"^9\.9\."]},
                    },
                ),
            ),
            (
                "analyst_masked",
                BubbleUpRequest(
                    baseline_start_time=base_start,
                    baseline_end_time=base_end,
                    dimensions=["status", "asn", "waf_sig_ind", "url"],
                    filters={"edge": {"values": ["true", "false"]}},
                ),
            ),
        ]

        for role, req in cases:
            ctx = SimpleNamespace(analyst_session=SimpleNamespace(role=role))
            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            client.executed.clear()
            v1_res = hs_bubbleup.bubbleup(service, req, ctx, start_iso, end_iso).model_dump()
            assert all("request_facts_v2" not in q for q in client.executed)

            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            client.executed.clear()
            v2_res = hs_bubbleup.bubbleup(service, req, ctx, start_iso, end_iso).model_dump()
            _assert_v2_queries_clean(client.executed)
            assert _canonical_bubbleup(v2_res) == _canonical_bubbleup(v1_res)
            assert v2_res["dimensions"], f"expected dimensions for role={role} req={req}"


def test_security_wave2a_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    monkeypatch.setattr(
        "backend.utils.bot_sources.build_well_known_bots_matcher",
        lambda: (
            lambda ua: [{"id": "googlebot", "name": "Googlebot", "category": "search"}] if "Googlebot" in ua else []
        ),
    )
    monkeypatch.setattr("backend.utils.bot_sources.get_bot_regex_pattern", lambda _n: "(?i)googlebot")
    monkeypatch.setattr("backend.utils.bot_sources.get_hostnames", lambda _ips: {})
    monkeypatch.setattr("backend.utils.bot_sources.enqueue", lambda *_a, **_kw: None)

    assert not (_common._V2_TYPED_CF_KEYS & REQUEST_FACTS_V2_STRING_CF_KEYS)

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "security_schema.sql")
        _exec_ddl_file(db, "request_schema.sql", only_table="request_aggregates")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w2a-sec"
        start_iso, end_iso, start_dt, end_dt = _seed_v1_and_backfill_wave2a(db, seed_client, service_id=svc_id)

        # Seed request_aggregates dimensions + receipt so unfiltered real-CH queries exercise both
        # the interior aggregate path and the partial-minute raw edge branches on v2.
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
            f"('{_B1}', '{svc_id}', 'request_aggregate', 'g1', 'd-agg', 1, 1, 1, 'visible', 1, "
            "toDateTime64('2026-12-25 13:00:00.000', 3, 'UTC'))"
        )
        agg_ts = start_dt.strftime("%Y-%m-%d %H:10:00.000")
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'ua', 'Mozilla/5.0 (compatible; Googlebot/2.1)', 4, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'cache', 'HIT', 18, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'tls_ciphers_sha', 'sha-1', 15, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'is_ipv6', 'true', 3, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'is_ipv6', 'false', 9, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'p_type', 'H', 3, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'p_type', 'A', 2, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'waf_sig_ind', 'VERIFIED-BOT.search-engine', 3, toUUID('{_B1}'), 'visible'), "
            f"('{svc_id}', toDateTime64('{agg_ts}', 3, 'UTC'), 'waf_sig_ind', 'VERIFIED-BOT.ai', 3, toUUID('{_B1}'), 'visible')"
        )
        # Partial-minute bounds exercise raw edge branches alongside interior request_aggregates
        # (while filtered_req and real_ch=False exercise pure fact paths).
        fact_start = (start_dt + timedelta(seconds=1)).isoformat()
        fact_end = (end_dt - timedelta(seconds=1)).isoformat()

        client = _EmbeddedMigrationClient(db)
        service = _make_service(client, svc_id, start_dt, end_dt)

        class _RewritingMigrationClient(_EmbeddedMigrationClient):
            def __init__(self, inner_db: Any) -> None:
                super().__init__(inner_db)
                self.raw_executed: list[str] = []

            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                self.raw_executed.append(sql)
                tbl = "request_facts_v2" if "request_facts_v2" in sql else "request_facts"
                return super().execute(rewrite_materialized_cf_sql(sql, params, table=tbl), params)

        rw_client = _RewritingMigrationClient(db)
        rw_service = _make_service(rw_client, svc_id, start_dt, end_dt)
        all_sections = {
            "tls_fingerprints",
            "tls_ciphers",
            "fingerprint_coverage",
            "req_size_dist",
            "top_ips_header",
            "ipv6_adoption",
            "proxy_dist",
            "conn_reuse_dist",
            "verified_bots_ts",
            "ngwaf_verified_bots",
            "ngwaf_verified_bots_ts",
            "wellknown_bots",
            "bot_efficiency",
            "top_bots",
            "proxies",
        }
        filtered_req = SimpleNamespace(filters={"country": {"values": ["US", "CA"]}}, bucket_seconds=300)
        unfiltered_req = SimpleNamespace(filters={}, bucket_seconds=300)

        for real_ch in (False, True):
            monkeypatch.setattr(hs_security, "is_real_clickhouse_client", lambda _c, m=real_ch: m)
            active_client = rw_client if real_ch else client
            active_service = rw_service if real_ch else service
            raw_log = rw_client.raw_executed if real_ch else client.executed

            for req in (filtered_req, unfiltered_req):
                _clear_security_memo()
                monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
                raw_log.clear()
                active_client.executed.clear()
                v1_agg = _strip_test_timings(
                    hs_security.security_aggregates(
                        active_service, req, fact_start, fact_end, sections=all_sections
                    ).model_dump()
                )
                assert all("request_facts_v2" not in q for q in raw_log)

                # Flip flag ON WITHOUT clearing memo: "rt" key must force fresh v2 queries.
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
                raw_log.clear()
                active_client.executed.clear()
                v2_agg = _strip_test_timings(
                    hs_security.security_aggregates(
                        active_service, req, fact_start, fact_end, sections=all_sections
                    ).model_dump()
                )
                _assert_v2_queries_clean(raw_log)
                assert _canonical_security(v2_agg) == _canonical_security(v1_agg), (
                    f"security_aggregates mismatch real_ch={real_ch} filters={req.filters}"
                )
                assert v2_agg["tls_fingerprints"]
                assert v2_agg["tls_ciphers"]
                assert v2_agg["req_size_dist"]
                assert v2_agg["top_ips_header"]
                assert v2_agg["conn_reuse_dist"]
                assert v2_agg["ipv6_adoption"]
                assert v2_agg["proxy_dist"]
                assert v2_agg["verified_bots_ts"]
                assert v2_agg["wellknown_bots"]
                assert v2_agg["bot_efficiency"]
                assert v2_agg["active_proxies_count"] > 0

            # Direct calls: standalone functions, top_bots (memo isolation), get_proxies_data, get_security_threat_intel.
            _clear_security_memo()
            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            v1_scope = hs_security._scope(active_service, filtered_req, fact_start, fact_end)
            v1_standalone = {
                "fp_cov": hs_security._fingerprint_coverage(active_service, v1_scope),
                "req_size": hs_security._req_size_dist(active_service, v1_scope),
                "top_ips": hs_security._top_ips_header(active_service, v1_scope, False),
                "conn_reuse": hs_security._conn_reuse_dist(active_service, v1_scope),
                "ipv6": hs_security._ipv6_adoption(active_service, v1_scope),
                "proxy_dist": hs_security._proxy_dist(active_service, v1_scope),
                "vb_ts": hs_security._verified_bots_ts(active_service, v1_scope, 300),
                "ngwaf_bots": hs_security._ngwaf_verified_bots(active_service, v1_scope),
                "ngwaf_ts": hs_security._ngwaf_verified_bots_ts(active_service, v1_scope, 300),
                "tls_fp": hs_security._tls_fingerprints(active_service, v1_scope),
                "tls_cipher": hs_security._tls_ciphers(active_service, v1_scope),
                "top_bots": _strip_test_timings(
                    hs_security.top_bots(active_service, filtered_req, fact_start, fact_end).model_dump()
                ),
                "proxies": _strip_proxies_timings(
                    hs_security.get_proxies_data(active_service, filtered_req, fact_start, fact_end)
                ),
                "threat_intel": _strip_test_timings(
                    _dump_if_model(
                        hs_security.get_security_threat_intel(
                            active_service, fact_start, fact_end, filters={"country": {"values": ["US", "CA"]}}
                        )
                    )
                ),
            }

            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            raw_log.clear()
            active_client.executed.clear()
            v2_scope = hs_security._scope(active_service, filtered_req, fact_start, fact_end)
            v2_standalone = {
                "fp_cov": hs_security._fingerprint_coverage(active_service, v2_scope),
                "req_size": hs_security._req_size_dist(active_service, v2_scope),
                "top_ips": hs_security._top_ips_header(active_service, v2_scope, False),
                "conn_reuse": hs_security._conn_reuse_dist(active_service, v2_scope),
                "ipv6": hs_security._ipv6_adoption(active_service, v2_scope),
                "proxy_dist": hs_security._proxy_dist(active_service, v2_scope),
                "vb_ts": hs_security._verified_bots_ts(active_service, v2_scope, 300),
                "ngwaf_bots": hs_security._ngwaf_verified_bots(active_service, v2_scope),
                "ngwaf_ts": hs_security._ngwaf_verified_bots_ts(active_service, v2_scope, 300),
                "tls_fp": hs_security._tls_fingerprints(active_service, v2_scope),
                "tls_cipher": hs_security._tls_ciphers(active_service, v2_scope),
                "top_bots": _strip_test_timings(
                    hs_security.top_bots(active_service, filtered_req, fact_start, fact_end).model_dump()
                ),
                "proxies": _strip_proxies_timings(
                    hs_security.get_proxies_data(active_service, filtered_req, fact_start, fact_end)
                ),
                "threat_intel": _strip_test_timings(
                    _dump_if_model(
                        hs_security.get_security_threat_intel(
                            active_service, fact_start, fact_end, filters={"country": {"values": ["US", "CA"]}}
                        )
                    )
                ),
            }
            _assert_v2_queries_clean(raw_log)
            assert _canonical_security(v2_standalone) == _canonical_security(v1_standalone), (
                f"standalone mismatch real_ch={real_ch}"
            )
            assert v2_standalone["threat_intel"]["data"]

        # Verify v2 proxies_combined also executes cleanly without rewrite_materialized_cf_sql.
        _clear_security_memo()
        monkeypatch.setattr(hs_security, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        client.executed.clear()
        v2_proxies_raw = _strip_proxies_timings(
            hs_security.get_proxies_data(service, filtered_req, fact_start, fact_end)
        )
        _assert_v2_queries_clean(client.executed)
        assert v2_proxies_raw["active_proxies_count"] > 0

        # Exercise _resolve_unenriched_ngwaf_bots and _run_breakdown(stride>1) on v2 directly.
        monkeypatch.setattr(hs_security, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "ws-1")
        monkeypatch.setattr(
            "backend.core.metadata.base.get_pg_readonly_connection",
            lambda: (_ for _ in ()).throw(RuntimeError("no pg")),
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        v2_scope = hs_security._scope(service, unfiltered_req, fact_start, fact_end)
        client.executed.clear()
        hs_security._resolve_unenriched_ngwaf_bots(service, v2_scope, 300)
        _assert_v2_queries_clean(client.executed)

        monkeypatch.setattr(hs_security, "_security_pk_sample_clause", lambda _sc, _st: " AND line_ordinal >= 0")
        client.executed.clear()
        sampled_rows = hs_security._run_breakdown(
            service, v2_scope, hs_security.SECURITY_BREAKDOWN_SPECS["tls_fingerprints"], stride=2
        )
        _assert_v2_queries_clean(client.executed)
        assert sampled_rows
        assert "PREWHERE " in client.executed[0]
