"""chDB parity and SQL-shape tests for R47 High-Scale /security optimizations."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_CLIENT_IP_SQL, REQUEST_FACTS_V2_TABLE
from backend.high_scale import aggregate_query as aq
from backend.high_scale import security as hs_security
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from tests.high_scale._ch_test_helpers import ALL_FIELDS
from tests.high_scale.test_r57_sec_rum_parity import _bind_params, _isolated_chdb

pytestmark = pytest.mark.no_postgres

_BASE_DAY = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
_V2_DDL = (
    "CREATE TABLE request_facts_v2 ("
    "service_id LowCardinality(String), "
    "event_timestamp DateTime64(3, 'UTC'), "
    "line_ordinal UInt64, "
    "client_ip Nullable(IPv6), "
    "country LowCardinality(String) DEFAULT 'US', "
    "batch_id UUID, "
    "custom_fields Map(String, String) DEFAULT map(), "
    "`_cf_ua` LowCardinality(String) DEFAULT '', "
    "`_cf_referer` LowCardinality(String) DEFAULT '', "
    "`_cf_resp_bytes` Nullable(UInt64), "
    "`_cf_req_header_bytes` Nullable(UInt32), "
    "`_cf_conn_requests` Nullable(UInt32), "
    "`_cf_tls_ciphers_sha` LowCardinality(String) DEFAULT '', "
    "`_cf_tls_cipher` LowCardinality(String) DEFAULT '', "
    "`_cf_ngwaf_bot` LowCardinality(String) DEFAULT '', "
    "`_cf_waf_sig` String DEFAULT '', "
    "`_cf_sample_prob` Nullable(Float64)"
    ") ENGINE = MergeTree ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
)
_PUB_DDL = (
    "CREATE TABLE high_scale_batch_publications ("
    "batch_id UUID, service_id String, domain String, generation String, "
    "publication_state String, manifest_version UInt64"
    ") ENGINE = MergeTree ORDER BY tuple()"
)


class _ChdbV2Client:
    """chDB wrapper emulating real ClickHouse v2 execution with materialized _cf_* rewrites."""

    def __init__(self, session: Any, *, enable_analyzer: int = 1, real_ch: bool = True) -> None:
        self._db = session
        if real_ch:
            self._http = SimpleNamespace(_transport=object())
        self._enable_analyzer = enable_analyzer
        self.enable_hourly_rollups = True
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        bound = dict(params or {})
        rewritten = rewrite_materialized_cf_sql(sql, bound, table=REQUEST_FACTS_V2_TABLE)
        self.calls.append((rewritten, bound))
        rendered = _bind_params(rewritten, bound)
        raw = str(self._db.query(f"{rendered} SETTINGS enable_analyzer = {self._enable_analyzer}", "JSON"))
        if not raw.strip():
            return []
        return list(json.loads(raw).get("data", []))


def _service(client: Any, sid: str = "svc-r47-sec") -> HighScaleService:
    wm = ServingWatermark(sid, "request", 0, None, None, None, None, None, True)
    return HighScaleService(sid, client, b"r47-test-secret-32-bytes-long-00", wm)


@pytest.fixture(autouse=True)
def _reset_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "tls_cipher"])
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    aq._agg_hourly_plan_cache.clear()


def _sql_str(val: str) -> str:
    return "'" + val.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _ip_sql(val: str | None) -> str:
    return "CAST(NULL, 'Nullable(IPv6)')" if val is None else f"toIPv6({_sql_str(val)})"


def _num_sql(val: int | float | None, ch_type: str) -> str:
    return f"CAST(NULL, 'Nullable({ch_type})')" if val is None else str(val)


def _v2_row(
    ordinal: int,
    *,
    vis: str,
    sid: str = "svc-r47-sec",
    ts: str = "2026-12-20 10:05:00",
    ip: str | None = "::ffff:203.0.113.1",
    ua: str = "",
    referer: str = "",
    resp_bytes: int | None = 100,
    req_header_bytes: int | None = 200,
    conn_requests: int | None = 1,
    fp: str = "",
    cipher: str = "",
    ngwaf_bot: str = "",
    waf_sig: str = "",
    sample_prob: float | None = None,
) -> str:
    return (
        f"({_sql_str(sid)}, toDateTime64({_sql_str(ts)}, 3, 'UTC'), {ordinal}, {_ip_sql(ip)}, 'US', '{vis}', map(), "
        f"{_sql_str(ua)}, {_sql_str(referer)}, {_num_sql(resp_bytes, 'UInt64')}, "
        f"{_num_sql(req_header_bytes, 'UInt32')}, {_num_sql(conn_requests, 'UInt32')}, "
        f"{_sql_str(fp)}, {_sql_str(cipher)}, {_sql_str(ngwaf_bot)}, {_sql_str(waf_sig)}, "
        f"{_num_sql(sample_prob, 'Float64')})"
    )


def _seed_tls_rows(db: Any, vis: str) -> None:
    rows = [
        # 12 distinct IPs (IPv4-mapped + pure IPv6 + unspecified ::) with unique req_header_bytes to test top-10.
        *[
            _v2_row(
                i + 1,
                vis=vis,
                ip=f"::ffff:198.51.100.{i + 1}",
                req_header_bytes=100 + i * 100,
                conn_requests=1 + (i % 4),
                fp="fp-top",
                cipher="TLS_AES_128_GCM_SHA256",
            )
            for i in range(8)
        ],
        _v2_row(
            9,
            vis=vis,
            ip="2001:db8::1",
            req_header_bytes=2500,
            conn_requests=2,
            fp="fp-top",
            cipher="TLS_AES_256_GCM_SHA384",
        ),
        _v2_row(
            10,
            vis=vis,
            ip="2001:db8:abcd::42",
            req_header_bytes=3500,
            conn_requests=6,
            fp="fp-v6",
            cipher="TLS_AES_256_GCM_SHA384",
        ),
        _v2_row(
            11,
            vis=vis,
            ip="::1",
            req_header_bytes=1900,
            conn_requests=25,
            fp="fp-v6",
            cipher="TLS_CHACHA20_POLY1305_SHA256",
        ),
        # Real :: unspecified address AND NULL client_ip on the same fingerprint must count as 2 distinct IPs.
        _v2_row(
            12,
            vis=vis,
            ip="::",
            req_header_bytes=4500,
            conn_requests=1,
            fp="fp-null-and-zero",
            cipher="TLS_AES_128_GCM_SHA256",
            waf_sig="VERIFIED-BOT.search",
        ),
        _v2_row(
            13,
            vis=vis,
            ip=None,
            req_header_bytes=9999,
            conn_requests=3,
            fp="fp-null-and-zero",
            cipher="TLS_AES_128_GCM_SHA256",
            waf_sig="VERIFIED-BOT.ai",
        ),
        # Fingerprint with only NULL client_ip counts as 1 (matches ifNull(IPv6NumToString(client_ip), '') = '').
        _v2_row(
            14,
            vis=vis,
            ip=None,
            req_header_bytes=None,
            conn_requests=0,
            fp="fp-null-only",
            cipher="TLS_CHACHA20_POLY1305_SHA256",
        ),
        # Higher header size on an already-seen IP updates that IP's max_header.
        _v2_row(
            15,
            vis=vis,
            ip="::ffff:198.51.100.1",
            req_header_bytes=5500,
            conn_requests=None,
            fp="fp-top",
            cipher="TLS_AES_128_GCM_SHA256",
        ),
        # Sampled weight row with unique req_header_bytes for deterministic top-10 ordering.
        _v2_row(
            16,
            vis=vis,
            ip="::ffff:203.0.113.99",
            req_header_bytes=650,
            conn_requests=2,
            fp="fp-weighted",
            cipher="TLS_AES_128_GCM_SHA256",
            sample_prob=0.5,
        ),
    ]
    db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(rows))


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_v2_tls_ips_native_ipv6_and_split_grouping_sets_parity(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
) -> None:
    vis = str(UUID(int=101))
    start = _BASE_DAY
    end = start + timedelta(hours=1)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a, **_kw: None)

    with _isolated_chdb() as db:
        db.query(_PUB_DDL)
        db.query(_V2_DDL)
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{vis}', 'svc-r47-sec', 'request', '1', 'visible', 1)"
        )
        _seed_tls_rows(db, vis)

        client = _ChdbV2Client(db, enable_analyzer=enable_analyzer)
        svc = _service(client)
        scope = hs_security._scope(
            svc, SimpleNamespace(filters={}, bucket_seconds=3600), start.isoformat(), end.isoformat()
        )
        assert scope.table == REQUEST_FACTS_V2_TABLE

        folded = hs_security._sec_combined_tls_ips(
            svc,
            scope,
            False,
            None,
            stride=1,
            breakdown_sections=("tls_fingerprints", "tls_ciphers"),
            fold_overview=True,
            include_unenriched_vb=True,
        )
        folded_sql = client.calls[-1][0]
        assert "UNION ALL" in folded_sql
        dims_part, ip_part = folded_sql.split(" UNION ALL ", 1)
        assert "GROUP BY GROUPING SETS" in dims_part
        assert "(_ip_k)" not in dims_part
        assert "GROUP BY _ip_k ORDER BY v1 DESC LIMIT 10" in ip_part
        ip_outer, ip_inner = ip_part.split("FROM (", 1)
        assert "IPv6NumToString" not in ip_inner
        assert "replaceRegexpOne" not in ip_inner
        assert "replaceRegexpOne(ifNull(IPv6NumToString(_ip_k)" in ip_outer

        unfolded = hs_security._sec_combined_tls_ips(
            svc,
            scope,
            False,
            None,
            stride=1,
            breakdown_sections=("tls_fingerprints", "tls_ciphers"),
            fold_overview=False,
        )
        unfolded_sql = client.calls[-1][0]
        assert "GROUP BY _ip_k ORDER BY v1 DESC LIMIT 10" in unfolded_sql

        unfolded_ov = hs_security._sec_combined_overview(
            svc,
            scope,
            None,
            include_agg_metrics=False,
            include_verified_bots=False,
            include_unenriched_vb=True,
            stride=1,
        )

        # Single-spec call (no share_pct / v3 column).
        fp_only = hs_security._sec_combined_tls_ips(
            svc,
            scope,
            False,
            None,
            stride=1,
            breakdown_sections=("tls_fingerprints",),
            fold_overview=True,
        )

        # Exact top-10 ordering with IPv4 un-mapping, pure IPv6, unspecified ::, and NULL excluded.
        assert folded["top_ips_header"] == [
            {"ip": "198.51.100.1", "max_header": 5500},
            {"ip": "::", "max_header": 4500},
            {"ip": "2001:db8:abcd::42", "max_header": 3500},
            {"ip": "2001:db8::1", "max_header": 2500},
            {"ip": "::1", "max_header": 1900},
            {"ip": "198.51.100.8", "max_header": 800},
            {"ip": "198.51.100.7", "max_header": 700},
            {"ip": "203.0.113.99", "max_header": 650},
            {"ip": "198.51.100.6", "max_header": 600},
            {"ip": "198.51.100.5", "max_header": 500},
        ]
        assert [r["max_header"] for r in folded["top_ips_header"]] == [
            r["max_header"] for r in unfolded["top_ips_header"]
        ]
        assert folded["tls_fingerprints"] == unfolded["tls_fingerprints"]
        assert folded["tls_ciphers"] == unfolded["tls_ciphers"]
        assert folded["req_size_dist"] == unfolded_ov["req_size_dist"]
        assert folded["conn_reuse_dist"] == unfolded_ov["conn_reuse_dist"]
        assert folded["_unenriched_vb"] == unfolded_ov["_unenriched_vb"] == 2
        assert fp_only["tls_fingerprints"] == folded["tls_fingerprints"]
        assert fp_only["top_ips_header"] == folded["top_ips_header"]

        fp_by_key = {r["fingerprint"]: r for r in folded["tls_fingerprints"]}
        # :: and NULL must NOT collide.
        assert fp_by_key["fp-null-and-zero"]["ip_count"] == 2
        assert fp_by_key["fp-null-only"]["ip_count"] == 1
        assert fp_by_key["fp-weighted"]["request_count"] == 2


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("real_ch", [True, False])
def test_v2_bot_efficiency_native_ipv6_and_gated_regex_parity(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
    real_ch: bool,
) -> None:
    vis = str(UUID(int=102))
    start = _BASE_DAY
    end = start + timedelta(hours=3)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setattr(hs_security, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")

    with _isolated_chdb() as db:
        db.query(_PUB_DDL)
        db.query(_V2_DDL)
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{vis}', 'svc-r47-sec', 'request', '1', 'visible', 1)"
        )
        rows = [
            _v2_row(
                1, vis=vis, ip="::ffff:198.51.100.10", ua="", referer="https://www.openai.com/chat", resp_bytes=999999
            ),
            _v2_row(
                2, vis=vis, ip="::ffff:198.51.100.10", ua="Mozilla/5.0", referer="https://openai.com/x", resp_bytes=50
            ),
            _v2_row(3, vis=vis, ip="2001:db8::10", ua="Mozilla/5.0", referer="HTTP://WWW.OpenAI.com/y", resp_bytes=50),
            _v2_row(4, vis=vis, ip="::", ua="Mozilla/5.0", referer="https://www.openai.com/z", resp_bytes=50),
            _v2_row(5, vis=vis, ip=None, ua="Perplexity-User/1.0", referer="https://www.noip.org/p", resp_bytes=150000),
            _v2_row(
                6,
                vis=vis,
                ip="::ffff:198.51.100.12",
                ua="GPTBot/1.0",
                referer="https://www.ignoredbot.com/",
                resp_bytes=500000,
            ),
            _v2_row(
                7,
                vis=vis,
                ip="::ffff:198.51.100.13",
                ua="MyBot-User/1.0",
                referer="https://www.ignoredbot2.com/",
                resp_bytes=120000,
            ),
            _v2_row(
                8,
                vis=vis,
                ip="2001:db8::14",
                ua="ChatGPT-USER/1.0",
                referer="https://www.other.com/x",
                resp_bytes=300000,
                sample_prob=0.5,
            ),
            _v2_row(
                9, vis=vis, ip="::ffff:198.51.100.15", ua="Claude-ExternalFetcher/1.0", referer="-", resp_bytes=250000
            ),
            _v2_row(
                10,
                vis=vis,
                ip="::ffff:198.51.100.16",
                ua="Mozilla/5.0 -user",
                referer="https://www.fallback.org/p",
                resp_bytes=200000,
            ),
            _v2_row(11, vis=vis, ip="::ffff:198.51.100.17", ua="Mozilla/5.0 BadRef", referer="-", resp_bytes=None),
            _v2_row(12, vis=vis, ip="::ffff:198.51.100.18", ua="Mozilla/5.0 BadUrl", referer="not-a-url", resp_bytes=0),
            *[
                _v2_row(100 + i, vis=vis, ip=f"::ffff:203.0.113.{i % 250}", ua=f"TailClient/{i}", resp_bytes=1001 + i)
                for i in range(2005)
            ],
        ]
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(rows))

        client = _ChdbV2Client(db, enable_analyzer=enable_analyzer, real_ch=real_ch)
        svc = _service(client)
        scope = hs_security._scope(svc, SimpleNamespace(filters={}), start.isoformat(), end.isoformat())
        actual_summary = hs_security._bot_efficiency(svc, scope)
        bot_sql, bot_params = client.calls[-1]

        assert "IPv6NumToString" not in bot_sql
        assert "replaceRegexpOne" not in bot_sql
        assert "UNION ALL" in bot_sql
        assert "`_cf_ua` AS ua" in bot_sql
        assert "`_cf_referer` AS referer" in bot_sql
        if real_ch:
            assert "GROUP BY GROUPING SETS" not in bot_sql
            assert "WHERE isNotNull(client_ip)" in bot_sql
            assert "multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher'])" in bot_sql
            assert "if(is_ref_cand AND has_ref_ua, extract(lower(ua)," in bot_sql
            assert "if(is_ref_cand AND has_ref, extract(lower(referer)," in bot_sql
            assert "uniqCombined64(ip)" in bot_sql
            assert "WHERE ref_stem != ''" in bot_sql

        rendered_actual = _bind_params(bot_sql, bot_params)
        actual_rows = json.loads(
            str(db.query(f"{rendered_actual} SETTINGS enable_analyzer = {enable_analyzer}", "JSON"))
        )["data"]

        # Legacy baseline using REQUEST_FACTS_V2_CLIENT_IP_SQL and single-pass GROUPING SETS.
        w = hs_security._request_weight_expr(REQUEST_FACTS_V2_TABLE)
        uniq_fn = "uniqCombined64" if real_ch else "uniqExact"
        legacy_sql = _bind_params(
            rewrite_materialized_cf_sql(
                f"""
                SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes
                FROM (
                    SELECT
                        if(g_ua = 0, 'ua', 'ref') AS kind,
                        if(g_ua = 0, toString(ua), ref_stem) AS key,
                        if(g_ua = 0, raw_cnt, ref_ips) AS cnt,
                        if(g_ua = 0, raw_resp_bytes, 0.0) AS resp_bytes,
                        if(g_ua = 0, sumIf(raw_cnt, g_ua = 0) OVER (), 0.0) AS site_cnt,
                        if(g_ua = 0, ifNull(sumIf(raw_resp_bytes, g_ua = 0) OVER (), 0.0), 0.0) AS site_resp_bytes,
                        row_number() OVER (PARTITION BY g_ua = 0, if(g_ua = 0, toString(ua), ref_stem) != '' ORDER BY raw_resp_bytes DESC, raw_cnt DESC) AS rn
                    FROM (
                        SELECT grouping(ua) AS g_ua, grouping(ref_stem) AS g_ref, ua, ref_stem,
                               sum(_w) AS raw_cnt, ifNull(sum(rb * _w), 0.0) AS raw_resp_bytes,
                               toFloat64({uniq_fn}If(ip, ref_stem != '')) AS ref_ips
                        FROM (
                            SELECT ua, rb, ip, _w,
                                   if(has_ip AND (ua = '' OR NOT multiSearchAnyCaseInsensitive(ua, ['bot', 'crawler', 'spider', 'slurp', 'archiver', 'scraper', 'externalagent', 'extended', 'headless'])),
                                      if(ua_stem != '', ua_stem, ref_stem_raw), '') AS ref_stem
                            FROM (
                                SELECT custom_fields['ua'] AS ua, ifNull(toInt64(`_cf_resp_bytes`), 0) AS rb,
                                       {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip, {w} AS _w,
                                       isNotNull(client_ip) AS has_ip,
                                       extract(lower(custom_fields['ua']), '([a-z0-9]+)-(?:user|externalfetcher)') AS ua_stem,
                                       extract(lower(custom_fields['referer']), 'https?://(?:www\\\\.)?([^/.:;\\\\s]+)') AS ref_stem_raw
                                FROM request_facts_v2 WHERE {scope.where}
                            )
                        )
                        GROUP BY GROUPING SETS ((ua), (ref_stem))
                        HAVING g_ua = 0 OR (g_ref = 0 AND ref_stem != '')
                    )
                )
                WHERE kind = 'ref' OR (key != '' AND rn <= 2000)
                """,
                scope.params,
                table=REQUEST_FACTS_V2_TABLE,
            ),
            scope.params,
        )
        legacy_rows = json.loads(str(db.query(f"{legacy_sql} SETTINGS enable_analyzer = {enable_analyzer}", "JSON")))[
            "data"
        ]

        def _norm(data: list[dict[str, Any]]) -> tuple[list[tuple[Any, ...]], dict[str, int]]:
            uas = sorted(
                (
                    str(r["key"]),
                    int(round(float(r["cnt"]))),
                    int(round(float(r["resp_bytes"]))),
                    int(round(float(r["site_cnt"]))),
                    int(round(float(r["site_resp_bytes"]))),
                )
                for r in data
                if r["kind"] == "ua"
            )
            refs = {str(r["key"]): int(round(float(r["cnt"]))) for r in data if r["kind"] == "ref"}
            return uas, refs

        assert _norm(actual_rows) == _norm(legacy_rows)
        refs = _norm(actual_rows)[1]
        assert refs == {"openai": 3, "chatgpt": 1, "claude": 1, "fallback": 1}
        assert actual_summary


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("clean_hours", [3, 50])
def test_v2_wellknown_bots_pins_hourly_plan_and_formats_ip_outer_only(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
    clean_hours: int,
) -> None:
    vis_agg = str(UUID(int=201))
    vis_req = str(UUID(int=202))
    start = datetime(2026, 12, 18, 0, 0, tzinfo=UTC)
    total_hours = clean_hours + 1
    end = start + timedelta(hours=total_hours, minutes=15)
    h_start = start
    h_end = start + timedelta(hours=total_hours)
    dirty_hour = start + timedelta(hours=clean_hours)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setattr(
        "backend.utils.bot_sources.build_well_known_bots_matcher",
        lambda: (
            lambda ua: [{"id": "googlebot", "name": "Googlebot", "categories": ["search"]}] if "Googlebot" in ua else []
        ),
    )
    monkeypatch.setattr("backend.utils.bot_sources.get_bot_regex_pattern", lambda _n: "(?i)googlebot")
    monkeypatch.setattr("backend.utils.bot_sources.get_hostnames", lambda _ips: {})
    monkeypatch.setattr("backend.utils.bot_sources.enqueue", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        "backend.high_scale.aggregate_query.can_use_hourly_rollup",
        lambda *_a, **_kw: (h_start, h_end),
    )
    aq._agg_hourly_plan_cache.clear()

    with _isolated_chdb() as db:
        db.query(_PUB_DDL)
        db.query(_V2_DDL)
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dimension String, "
            "value String, request_count UInt64, w_request_count Float64 DEFAULT 0, generation UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_marker ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), generation UInt64, built_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_dirty ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dirty_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dimension String, "
            "value String, request_count UInt64, w_request_count Float64 DEFAULT 0, "
            "batch_id UUID, publication_state String"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{vis_agg}', 'svc-r47-sec', 'request_aggregate', '1', 'visible', 1), "
            f"('{vis_req}', 'svc-r47-sec', 'request', '1', 'visible', 1)"
        )
        sealed_vals = []
        marker_vals = []
        for h in range(clean_hours):
            ts = (start + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")
            gen = 1 if clean_hours <= 48 else (1 if h % 2 == 0 else 2)
            sealed_vals.append(f"('svc-r47-sec', toDateTime64('{ts}', 3, 'UTC'), 'ua', 'Googlebot/2.1', 5, 0, {gen})")
            marker_vals.append(f"('svc-r47-sec', toDateTime64('{ts}', 3, 'UTC'), {gen}, 200)")
        dirty_ts = dirty_hour.strftime("%Y-%m-%d %H:%M:%S")
        marker_vals.append(f"('svc-r47-sec', toDateTime64('{dirty_ts}', 3, 'UTC'), 1, 200)")
        db.query("INSERT INTO request_aggregates_1h_v2 VALUES " + ", ".join(sealed_vals))
        db.query("INSERT INTO request_aggregates_1h_v2_marker VALUES " + ", ".join(marker_vals))
        db.query(
            "INSERT INTO request_aggregates_1h_v2_dirty VALUES "
            f"('svc-r47-sec', toDateTime64('{dirty_ts}', 3, 'UTC'), 300)"
        )
        edge_ts = (h_end + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
        db.query(
            "INSERT INTO request_aggregates VALUES "
            f"('svc-r47-sec', toDateTime64('{dirty_ts}', 3, 'UTC'), 'ua', 'Googlebot/2.1', 7, 0, '{vis_agg}', 'visible'), "
            f"('svc-r47-sec', toDateTime64('{edge_ts}', 3, 'UTC'), 'ua', 'Googlebot/2.1', 2, 0, '{vis_agg}', 'visible')"
        )
        req_ts = (start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")
        db.query(
            "INSERT INTO request_facts_v2 VALUES "
            + ", ".join(
                [
                    _v2_row(1, vis=vis_req, ts=req_ts, ip="::ffff:66.249.66.1", ua="Googlebot/2.1"),
                    _v2_row(2, vis=vis_req, ts=req_ts, ip="2001:4860:4801:10::1", ua="Googlebot/2.1"),
                    _v2_row(3, vis=vis_req, ts=req_ts, ip=None, ua="Googlebot/2.1"),
                ]
            )
        )

        client = _ChdbV2Client(db, enable_analyzer=enable_analyzer)
        svc = _service(client)
        scope = hs_security._scope(svc, SimpleNamespace(filters={}), start.isoformat(), end.isoformat())
        res_rollup = hs_security._wellknown_bots(svc, scope)

        ua_sql = next(q for q, _ in client.calls if "/* hs_security:wellknown_bots_uas */" in q)
        assert "request_aggregates_1h_v2_marker" not in ua_sql
        assert "request_aggregates_1h_v2_dirty" not in ua_sql
        if clean_hours <= 48:
            assert "WITH _clean_pairs AS" not in ua_sql
            assert "generation = toUInt64(1)" in ua_sql
        else:
            assert "WITH _clean_pairs AS (SELECT toDateTime(tupleElement(p, 1)" in ua_sql

        wkb_sql = next(q for q, _ in client.calls if "/* hs_security:wellknown_bots */" in q)
        assert "SELECT ua, replaceRegexpOne(ifNull(IPv6NumToString(_ip_k)" in wkb_sql
        inner_sql = re.search(r"FROM \((.+)\) ORDER BY cnt DESC$", wkb_sql)
        assert inner_sql is not None
        assert "IPv6NumToString" not in inner_sql.group(1)
        assert "GROUP BY ua, _ip_k" in inner_sql.group(1)
        prewhere_part, where_part = inner_sql.group(1).rsplit(" WHERE ", 1)
        assert "isNotNull(client_ip)" not in prewhere_part
        assert "isNotNull(client_ip)" in where_part

        assert res_rollup == [
            {
                "id": "googlebot",
                "name": "Googlebot",
                "category": "search",
                "request_count": 2,
                "verified_count": 0,
                "impersonator_count": 0,
                "unverified_count": 2,
                "pending_count": 0,
                "verification_coverage": 0.0,
            }
        ]

        # Regex fallback branch (filtered scope) also formats client_ip only on outer rows.
        client.calls.clear()
        fb_scope = hs_security._scope(
            svc, SimpleNamespace(filters={"country": ["US"]}), start.isoformat(), end.isoformat()
        )
        res_fb = hs_security._wellknown_bots(svc, fb_scope)
        fb_sql = next(q for q, _ in client.calls if "/* hs_security:wellknown_bots */" in q)
        assert "SELECT ua, replaceRegexpOne(ifNull(IPv6NumToString(_ip_k)" in fb_sql
        fb_inner = re.search(r"FROM \((.+)\) ORDER BY cnt DESC$", fb_sql)
        assert fb_inner is not None
        assert "IPv6NumToString" not in fb_inner.group(1)
        assert "GROUP BY ua, _ip_k" in fb_inner.group(1)
        assert res_fb == res_rollup


def test_top_bots_pins_hourly_rollup_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = start + timedelta(hours=4)
    calls: list[tuple[str, dict[str, Any]]] = []

    class _PlanClient:
        _http = SimpleNamespace(_transport=object())
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
            p = dict(params or {})
            calls.append((sql, p))
            if "/* hs_security:top_bots_ua_plan */" in sql:
                return [
                    {"hour_ts": int((start + timedelta(hours=h)).timestamp()), "max_generation": 1} for h in range(4)
                ]
            if "/* hs_security:top_bots_ua */" in sql:
                return [{"ua": "Googlebot/2.1", "cnt": 42}]
            return []

    monkeypatch.setattr(hs_security, "_ngwaf_summary", lambda *_a, **_kw: [])
    svc = _service(_PlanClient())
    scope = hs_security._scope(svc, SimpleNamespace(filters={}), start.isoformat(), end.isoformat())
    out = hs_security._top_bots(svc, scope, 10)
    assert any("/* hs_security:top_bots_ua_plan */" in sql for sql, _ in calls)
    ua_sql = next(sql for sql, _ in calls if "/* hs_security:top_bots_ua */" in sql)
    assert "request_aggregates_1h_v2" in ua_sql
    assert "request_aggregates_1h_v2_marker" not in ua_sql
    assert "request_aggregates_1h_v2_dirty" not in ua_sql
    assert "generation = toUInt64(1)" in ua_sql
    assert out["bots"]


def test_v1_v2_security_ngwaf_and_waf_columns_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """All 6 hot paths read typed _cf_* columns directly on v2 and match v1 custom_fields parity."""
    vis_req = str(UUID(int=301))
    vis_sec = str(UUID(int=302))

    v1_ddl = (
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), "
        "event_timestamp DateTime64(3, 'UTC'), "
        "line_ordinal UInt64, "
        "client_ip String, "
        "country LowCardinality(String) DEFAULT 'US', "
        "batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), "
        "custom_fields Map(String, String) DEFAULT map()"
        ") ENGINE = MergeTree ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    v2_ddl = (
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), "
        "event_timestamp DateTime64(3, 'UTC'), "
        "line_ordinal UInt64, "
        "client_ip Nullable(IPv6), "
        "country LowCardinality(String) DEFAULT 'US', "
        "batch_id UUID, "
        "custom_fields Map(String, String) DEFAULT map(), "
        "`_cf_req_header_bytes` Nullable(UInt32), "
        "`_cf_conn_requests` Nullable(UInt32), "
        "`_cf_tls_ciphers_sha` LowCardinality(String) DEFAULT '', "
        "`_cf_ngwaf_bot` LowCardinality(String) DEFAULT '', "
        "`_cf_ngwaf_bot_category` LowCardinality(String) DEFAULT '', "
        "`_cf_ngwaf_wellknown_bot` LowCardinality(String) DEFAULT '', "
        "`_cf_waf_req_id` String, "
        "`_cf_waf_sig` String, "
        "`_cf_sample_prob` Nullable(Float64)"
        ") ENGINE = MergeTree ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    sec_dim_ddl = (
        "CREATE TABLE security_minute_dimensions ("
        "service_id LowCardinality(String), "
        "bucket_start DateTime('UTC'), "
        "dimension LowCardinality(String), "
        "value String, "
        "requests UInt64, "
        "wellknown_bot_name String, "
        "bot_category String, "
        "verified_count UInt64, "
        "impersonator_count UInt64, "
        "unverified_count UInt64, "
        "batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), "
        "w_requests Float64 DEFAULT 0, "
        "w_verified_count Float64 DEFAULT 0, "
        "w_impersonator_count Float64 DEFAULT 0, "
        "w_unverified_count Float64 DEFAULT 0"
        ") ENGINE = MergeTree ORDER BY (service_id, bucket_start, dimension, value, batch_id)"
    )

    class _RawChdbClient:
        """Executes SQL directly in chDB without rewrite_materialized_cf_sql."""

        def __init__(self, session: Any) -> None:
            self._db = session
            self._http = SimpleNamespace(_transport=object())
            self.enable_hourly_rollups = False
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
            bound = dict(params or {})
            self.calls.append((sql, bound))
            rendered = _bind_params(sql, bound)
            raw = str(self._db.query(f"{rendered} SETTINGS enable_analyzer = 1", "JSON"))
            if not raw.strip():
                return []
            return list(json.loads(raw).get("data", []))

    class _FakePgCursor:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def fetchall(self) -> list[dict[str, Any]]:
            return self._rows

    class _FakePgConn:
        def execute(self, sql: str, params: Any = None) -> _FakePgCursor:
            if "waf_req_id IN" in sql:
                req_ids = set(params or [])
                rows = [
                    {
                        "waf_req_id": "req-fb-1",
                        "bot_name": "fallback_bot",
                        "category": "ai",
                        "wellknown_bot_name": "FallbackBot",
                    }
                ]
                return _FakePgCursor([r for r in rows if r["waf_req_id"] in req_ids])
            return _FakePgCursor(
                [
                    {
                        "bot_name": "missing_rid_bot",
                        "category": "search",
                        "wellknown_bot_name": "MissingRidBot",
                        "ts_raw": "2026-12-20T10:00:20Z",
                        "waf_req_id": None,
                    }
                ]
            )

        def close(self) -> None:
            pass

    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "ws-r65")
    monkeypatch.setattr(
        "backend.core.metadata.base.get_pg_readonly_connection",
        lambda: _FakePgConn(),
    )

    records = [
        {
            "ordinal": 1,
            "ts": "2026-12-20 10:00:20",
            "ip": "198.51.100.1",
            "hdr": 300,
            "conn": 2,
            "fp": "fp-1",
            "ngwaf_bot": "googlebot",
            "ngwaf_cat": "search",
            "ngwaf_wk": "Google",
            "waf_req_id": "req-enriched",
            "waf_sig": "VERIFIED-BOT.search, SQLI",
        },
        {
            "ordinal": 2,
            "ts": "2026-12-20 10:00:25",
            "ip": "198.51.100.2",
            "hdr": 500,
            "conn": 1,
            "ngwaf_bot": "",
            "waf_req_id": "req-fb-1",
            "waf_sig": "VERIFIED-BOT.ai",
        },
        {
            "ordinal": 3,
            "ts": "2026-12-20 10:00:30",
            "ip": "198.51.100.3",
            "hdr": 700,
            "conn": 3,
            "omit_cf_keys": True,
            "waf_sig": "VERIFIED-BOT.search",
        },
        {
            "ordinal": 4,
            "ts": "2026-12-20 10:05:05",
            "ip": "198.51.100.4",
            "hdr": 900,
            "conn": 1,
            "fp": "fp-2",
            "ngwaf_bot": "bingbot",
            "ngwaf_cat": "",
            "ngwaf_wk": "Bing",
            "waf_req_id": "req-edge",
            "waf_sig": "verified-bot.search-engine",
        },
        {
            "ordinal": 5,
            "ts": "2026-12-20 10:05:06",
            "ip": "198.51.100.5",
            "hdr": 100,
            "conn": 1,
            "omit_cf_keys": True,
        },
    ]

    v1_vals = []
    v2_vals = []
    for rec in records:
        cf_items: dict[str, str] = {
            "req_header_bytes": str(rec["hdr"]),
            "conn_requests": str(rec["conn"]),
        }
        if rec.get("fp"):
            cf_items["tls_ciphers_sha"] = rec["fp"]
        if not rec.get("omit_cf_keys"):
            for k in ("ngwaf_bot", "ngwaf_cat", "ngwaf_wk", "waf_req_id", "waf_sig"):
                if k in rec:
                    cf_key = {"ngwaf_cat": "ngwaf_bot_category", "ngwaf_wk": "ngwaf_wellknown_bot"}.get(k, k)
                    cf_items[cf_key] = rec[k]
        elif rec.get("waf_sig"):
            cf_items["waf_sig"] = rec["waf_sig"]
        map_pairs = ", ".join(f"{_sql_str(k)}, {_sql_str(v)}" for k, v in cf_items.items())
        v1_vals.append(
            f"('svc-r47-sec', toDateTime64({_sql_str(rec['ts'])}, 3, 'UTC'), {rec['ordinal']}, "
            f"{_sql_str(rec['ip'])}, 'US', '{vis_req}', 'visible', map({map_pairs}))"
        )
        # Omit all 5 ngwaf_*/waf_* keys from v2 custom_fields so those reads must hit _cf_* directly.
        v2_cf = f"map('tls_ciphers_sha', {_sql_str(rec['fp'])})" if rec.get("fp") else "map()"
        v2_vals.append(
            f"('svc-r47-sec', toDateTime64({_sql_str(rec['ts'])}, 3, 'UTC'), {rec['ordinal']}, "
            f"toIPv6('::ffff:{rec['ip']}'), 'US', '{vis_req}', {v2_cf}, "
            f"{rec['hdr']}, {rec['conn']}, {_sql_str(rec.get('fp', ''))}, "
            f"{_sql_str(rec.get('ngwaf_bot', ''))}, {_sql_str(rec.get('ngwaf_cat', ''))}, "
            f"{_sql_str(rec.get('ngwaf_wk', ''))}, {_sql_str(rec.get('waf_req_id', ''))}, "
            f"{_sql_str(rec.get('waf_sig', ''))}, CAST(NULL, 'Nullable(Float64)'))"
        )

    def _run_suite(mode_v2: bool) -> tuple[dict[str, Any], dict[str, str]]:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1" if mode_v2 else "0")
        with _isolated_chdb() as db:
            db.query(_PUB_DDL)
            db.query(v2_ddl if mode_v2 else v1_ddl)
            db.query(sec_dim_ddl)
            db.query(
                "INSERT INTO high_scale_batch_publications VALUES "
                f"('{vis_req}', 'svc-r47-sec', 'request', '1', 'visible', 1), "
                f"('{vis_sec}', 'svc-r47-sec', 'security_dimensions', '1', 'visible', 1)"
            )
            if mode_v2:
                db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))
            else:
                db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
            db.query(
                "INSERT INTO security_minute_dimensions VALUES "
                f"('svc-r47-sec', toDateTime('2026-12-20 10:02:00', 'UTC'), 'ngwaf_bot', 'bingbot', "
                f"4, 'Bing', 'search', 4, 0, 0, '{vis_sec}', 'visible', 4, 4, 0, 0)"
            )

            client = _RawChdbClient(db)
            svc = _service(client)
            mixed_s, mixed_e = "2026-12-20T10:00:10Z", "2026-12-20T10:05:10Z"
            edge_s, edge_e = "2026-12-20T10:00:10Z", "2026-12-20T10:00:50Z"

            scope_flt = hs_security._scope(svc, SimpleNamespace(filters={"country": ["US"]}), mixed_s, mixed_e)
            scope_edge = hs_security._scope(svc, SimpleNamespace(filters={}), edge_s, edge_e)
            scope_mix = hs_security._scope(svc, SimpleNamespace(filters={}), mixed_s, mixed_e)

            sqls: dict[str, str] = {}
            out: dict[str, Any] = {}

            def _cap(name: str, fn: Any) -> Any:
                before = len(client.calls)
                res = fn()
                sqls[name] = " || ".join(sql for sql, _ in client.calls[before:])
                return res

            out["unenriched"] = _cap(
                "unenriched", lambda: hs_security._resolve_unenriched_ngwaf_bots(svc, scope_mix, 3600)
            )
            out["summary_flt"] = _cap("summary_flt", lambda: hs_security._ngwaf_summary(svc, scope_flt))
            out["summary_edge"] = _cap("summary_edge", lambda: hs_security._ngwaf_summary(svc, scope_edge))
            out["summary_mix"] = _cap("summary_mix", lambda: hs_security._ngwaf_summary(svc, scope_mix))
            out["ts_flt"] = _cap("ts_flt", lambda: hs_security._ngwaf_verified_bots_ts(svc, scope_flt, 3600))
            out["ts_edge"] = _cap("ts_edge", lambda: hs_security._ngwaf_verified_bots_ts(svc, scope_edge, 3600))
            out["ts_mix"] = _cap("ts_mix", lambda: hs_security._ngwaf_verified_bots_ts(svc, scope_mix, 3600))
            out["comb_ngwaf_flt"] = _cap(
                "comb_ngwaf_flt", lambda: hs_security._sec_combined_ngwaf(svc, scope_flt, 3600, None)
            )
            out["comb_ngwaf_edge"] = _cap(
                "comb_ngwaf_edge", lambda: hs_security._sec_combined_ngwaf(svc, scope_edge, 3600, None)
            )
            out["comb_ngwaf_mix"] = _cap(
                "comb_ngwaf_mix", lambda: hs_security._sec_combined_ngwaf(svc, scope_mix, 3600, None)
            )
            out["overview"] = _cap(
                "overview",
                lambda: hs_security._sec_combined_overview(
                    svc,
                    scope_mix,
                    None,
                    bucket_seconds=3600,
                    include_agg_metrics=False,
                    include_verified_bots=True,
                    include_unenriched_vb=True,
                ),
            )
            out["tls_ips"] = _cap(
                "tls_ips",
                lambda: hs_security._sec_combined_tls_ips(
                    svc,
                    scope_mix,
                    False,
                    None,
                    stride=1,
                    breakdown_sections=("tls_fingerprints",),
                    fold_overview=True,
                    include_unenriched_vb=True,
                ),
            )
            return out, sqls

    v1_out, v1_sqls = _run_suite(False)
    v2_out, v2_sqls = _run_suite(True)

    assert v2_out == v1_out
    # Partially-enriched window still merges late NGWAF fallback rows.
    assert {r["bot_name"]: r["request_count"] for r in v2_out["summary_mix"]} == {
        "bingbot": 5,
        "googlebot": 1,
        "fallback_bot": 1,
        "missing_rid_bot": 1,
    }
    assert v2_out["overview"]["_unenriched_vb"] == 2
    assert v2_out["tls_ips"]["_unenriched_vb"] == 2

    forbidden_v2 = (
        "custom_fields['ngwaf_bot']",
        "custom_fields['ngwaf_bot_category']",
        "custom_fields['ngwaf_wellknown_bot']",
        "custom_fields['waf_req_id']",
        "custom_fields['waf_sig']",
    )
    for name, sql in v2_sqls.items():
        for needle in forbidden_v2:
            assert needle not in sql, f"{name} leaked {needle} on v2: {sql}"
        assert "`_cf_" not in v1_sqls[name], f"{name} leaked _cf_* on v1: {v1_sqls[name]}"

    for name in ("summary_flt", "summary_edge", "summary_mix", "comb_ngwaf_flt", "comb_ngwaf_edge", "comb_ngwaf_mix"):
        for col in ("`_cf_ngwaf_bot`", "`_cf_ngwaf_wellknown_bot`", "`_cf_ngwaf_bot_category`"):
            assert col in v2_sqls[name], f"{name} missing {col}"
        for col in (
            "custom_fields['ngwaf_bot']",
            "custom_fields['ngwaf_wellknown_bot']",
            "custom_fields['ngwaf_bot_category']",
        ):
            assert col in v1_sqls[name], f"{name} missing {col}"
    for name in ("ts_flt", "ts_edge", "ts_mix"):
        assert "`_cf_ngwaf_bot`" in v2_sqls[name]
        assert "custom_fields['ngwaf_bot']" in v1_sqls[name]
    for col in ("`_cf_waf_req_id`", "`_cf_ngwaf_bot`", "`_cf_waf_sig`"):
        assert col in v2_sqls["unenriched"]
    for col in ("custom_fields['waf_req_id']", "custom_fields['ngwaf_bot']", "custom_fields['waf_sig']"):
        assert col in v1_sqls["unenriched"]
    for name in ("overview", "tls_ips"):
        assert "`_cf_ngwaf_bot`" in v2_sqls[name]
        assert "`_cf_waf_sig`" in v2_sqls[name]
        assert "custom_fields['ngwaf_bot']" in v1_sqls[name]
        assert "custom_fields['waf_sig']" in v1_sqls[name]


def test_resolve_unenriched_ngwaf_bots_splits_prewhere_and_fence_where(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import security as hs_security

    chdb = pytest.importorskip("chdb.session")
    session = chdb.Session()
    try:
        session.query("SET session_timezone='UTC'")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, domain, generation, batch_id, manifest_version)"
        )
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), "
            "publication_state LowCardinality(String), batch_id UUID, country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        session.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "country LowCardinality(String), `_cf_waf_sig` String, "
            "`_cf_ngwaf_bot` LowCardinality(String), `_cf_waf_req_id` String, "
            "`_cf_sample_prob` Nullable(Float64)"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        vis_bid = "00000000-0000-0000-0000-000000000010"
        hid_bid = "00000000-0000-0000-0000-000000000020"
        session.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-n', 'request', 1, '{vis_bid}', 'visible', 1), "
            f"('svc-n', 'request', 1, '{hid_bid}', 'pending', 1)"
        )
        session.query(
            f"INSERT INTO request_facts VALUES "
            f"('svc-n', '2026-12-20 10:05:00.000', 'visible', '{vis_bid}', 'US', "
            f"map('waf_sig','VERIFIED-BOT.google','ngwaf_bot','','waf_req_id','wr-vis')), "
            f"('svc-n', '2026-12-20 10:06:00.000', 'visible', '{vis_bid}', 'GB', "
            f"map('waf_sig','VERIFIED-BOT.bing','ngwaf_bot','','waf_req_id','wr-gb')), "
            f"('svc-n', '2026-12-20 10:07:00.000', 'visible', '{hid_bid}', 'US', "
            f"map('waf_sig','VERIFIED-BOT.hid','ngwaf_bot','','waf_req_id','wr-hid'))"
        )
        session.query(
            f"INSERT INTO request_facts_v2 VALUES "
            f"('svc-n', '2026-12-20 10:05:00.000', '{vis_bid}', 'US', 'VERIFIED-BOT.google', '', 'wr-vis', NULL), "
            f"('svc-n', '2026-12-20 10:06:00.000', '{vis_bid}', 'GB', 'VERIFIED-BOT.bing', '', 'wr-gb', NULL), "
            f"('svc-n', '2026-12-20 10:07:00.000', '{hid_bid}', 'US', 'VERIFIED-BOT.hid', '', 'wr-hid', NULL)"
        )

        class _PgFake:
            def execute(self, _sql: str, _params: Any = None) -> Any:
                return SimpleNamespace(
                    fetchall=lambda: [
                        ("wr-vis", "GoogleBot", "search", "google"),
                        ("wr-gb", "BingBot", "search", "bing"),
                        ("wr-hid", "HiddenBot", "search", "hid"),
                    ]
                )

            def close(self) -> None:
                pass

        monkeypatch.setattr(hs_security, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "ws-n")
        monkeypatch.setattr("backend.core.metadata.base.get_pg_readonly_connection", lambda: _PgFake())

        for use_v2 in (False, True):
            if use_v2:
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            else:
                monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            for filters, expected in (
                ({}, {"GoogleBot": 1, "BingBot": 1}),
                ({"country": {"mode": "include", "values": ["US"]}}, {"GoogleBot": 1}),
            ):
                seen: list[str] = []

                class _ChClient:
                    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                        seen.append(sql)
                        fmt_params = {
                            k: (
                                v.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                                if isinstance(v, datetime)
                                else v
                            )
                            for k, v in (params or {}).items()
                        }
                        return json.loads(str(session.query(sql, "JSON", params=fmt_params)))["data"]

                svc = SimpleNamespace(service_id="svc-n", client=_ChClient())
                scope = hs_security._scope(
                    svc,
                    SimpleNamespace(filters=filters),
                    "2026-12-20T10:00:00Z",
                    "2026-12-20T11:00:00Z",
                )
                totals, _, _, _ = hs_security._resolve_unenriched_ngwaf_bots(svc, scope, 3600)
                assert totals == expected, (use_v2, filters, totals)
                assert len(seen) == 1
                sql = seen[0]
                assert "PREWHERE service_id={service_id:String} AND event_timestamp >= {start:DateTime64(3)}" in sql
                pre_part, where_part = sql.split(" WHERE ", 1)
                assert "position(" in pre_part
                assert "high_scale_batch_publications" not in pre_part
                assert "batch_id IN (SELECT batch_id FROM high_scale_batch_publications" in where_part
                if filters:
                    assert "country IN (" in where_part
    finally:
        session.close()
