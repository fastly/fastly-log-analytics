from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale._common import visible_fact_clauses
from backend.high_scale.insights.sql_queries import (
    _CRAWLER_UA_NEEDLES,
    DETECTIONS,
    _base_sql,
    _column_expr,
    crawler_disparity_referrals_sql,
    rewrite_materialized_cf,
)

pytestmark = pytest.mark.no_postgres

_END = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
_W_START = _END - timedelta(hours=6)
_B_START = _W_START - timedelta(hours=24)
_BID = "11111111-1111-1111-1111-111111111111"
_BID_HIDDEN = "22222222-2222-2222-2222-222222222222"


def _old_crawler_disparity_referrals_sql(
    *,
    cand_bots_arr: str,
    cand_cons_arr: str,
    cand_doms_arr: str,
    cand_doms_non_empty_arr: str | None = None,
    cand_cons_ge3_arr: str | None = None,
    cand_bots_ge3_arr: str | None = None,
    use_cf: bool = False,
    params: dict[str, Any] | None = None,
    table: str = "request_facts",
) -> str:
    ua_col = _column_expr("ua", table)
    ref_col = _column_expr("referer", table)
    ip_col = _column_expr("ip", table)
    ip_non_empty = "isNotNull(client_ip)" if table == "request_facts_v2" else "client_ip != ''"
    scope = " AND ".join(visible_fact_clauses("request", table=table))
    match_clauses = [f"has({cand_bots_arr}, ref_stem)"]
    if cand_doms_non_empty_arr:
        match_clauses.append(f"has({cand_doms_non_empty_arr}, ref_stem)")
    if cand_cons_ge3_arr:
        match_clauses.append(f"has({cand_cons_ge3_arr}, ref_cons)")
    if cand_bots_ge3_arr:
        match_clauses.append(
            "(length(ref_stem) >= 3 AND "
            f"arrayExists(bs -> position(ref_stem, bs) > 0 OR position(bs, ref_stem) > 0, {cand_bots_ge3_arr}))"
        )
    match_expr = " OR ".join(match_clauses)
    sql = (
        "/* insight:crawler_disparity_referrals */ "
        "WITH ref_rows AS ("
        "SELECT ip, is_w, ref_stem, ref_cons FROM ("
        "SELECT ip, is_w, ref_stem, replaceRegexpAll(ref_stem, '[aeiou]', '') AS ref_cons FROM ("
        "SELECT ip, is_w, "
        "if(ua_ref_tok != '', ua_ref_tok, "
        "if(referer != '' AND referer != '-', splitByChar('.', domainWithoutWWW(lower(domain(referer))))[1], '')) AS ref_stem "
        "FROM ("
        f"SELECT {ip_col} AS ip, {ref_col} AS referer, "
        "event_timestamp >= {window_start:DateTime64(3)} AS is_w, "
        f"if(multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher']), "
        f"lower(extract({ua_col}, '(?i)([a-z0-9]+)-(?:user|externalfetcher)')), '') AS ua_ref_tok "
        f"FROM {table} PREWHERE {scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        "AND event_timestamp < {window_end:DateTime64(3)} "
        f"AND {ua_col} != '' AND {ip_non_empty} "
        f"AND (({ref_col} != '' AND {ref_col} != '-') "
        f"OR multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher'])) "
        f"WHERE NOT multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES})"
        ")) WHERE ref_stem != '') WHERE "
        f"({match_expr})), "
        "ref_grp AS ("
        "SELECT ref_stem, ref_cons, is_w, uniqCombinedState(ip) AS ip_state "
        "FROM ref_rows GROUP BY ref_stem, ref_cons, is_w), "
        "matched_bots AS ("
        "SELECT b.1 AS bot_stem, is_w, ip_state FROM ref_grp "
        f"ARRAY JOIN arrayZip({cand_bots_arr}, {cand_cons_arr}, {cand_doms_arr}) AS b "
        "WHERE b.1 = ref_stem "
        "OR (length(b.2) >= 3 AND b.2 = ref_cons) "
        "OR (length(b.1) >= 3 AND length(ref_stem) >= 3 AND (position(ref_stem, b.1) > 0 OR position(b.1, ref_stem) > 0)) "
        "OR (b.3 != '' AND b.3 = ref_stem)) "
        "SELECT bot_stem, "
        "uniqCombinedMergeIf(ip_state, is_w) AS w_referrals, "
        "uniqCombinedMergeIf(ip_state, NOT is_w) AS b_referrals "
        "FROM matched_bots GROUP BY bot_stem"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=table)


def _ch_sql_literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'").replace("\x00", "\\0") + "'"


def _build_session() -> Any:
    chdb_session = pytest.importorskip("chdb.session")
    sess = chdb_session.Session()
    sess.query("SET session_timezone = 'UTC'")
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{_BID}', 'visible', 1)")
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
        "custom_fields Map(String, String), _cf_ua String DEFAULT '', _cf_referer String DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    sess.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
        "_cf_ua LowCardinality(String) DEFAULT '', _cf_referer String DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )

    w_ts = "2026-12-26 09:00:00.000"
    w_ts2 = "2026-12-26 10:00:00.000"
    b_ts = "2026-12-25 18:00:00.000"
    # Rows exercise: exact bot, domain, consonant match, short (<3B) stem, ref substring of bot,
    # bot substring of ref (longer than max_bot_len), UTF-8 multi-byte stems, NUL-byte referrer,
    # -user/-externalfetcher priority & casing, excluded crawler UAs, empty IP, hidden batch.
    rows: list[tuple[str, str, str, str, str, str]] = [
        # (ts, batch_id, pub_state, ip, ua, referer)
        (w_ts, _BID, "visible", "192.0.2.1", "Mozilla/5.0 Chrome/131.0", "https://google.com/search"),
        (w_ts2, _BID, "visible", "192.0.2.1", "Mozilla/5.0 Chrome/131.0", "https://google.com/other"),
        (b_ts, _BID, "visible", "192.0.2.2", "Mozilla/5.0 Chrome/131.0", "https://google.com/old"),
        # Domain match where ua_dom != bot_stem (anthropic -> claudeai)
        (w_ts, _BID, "visible", "192.0.2.3", "Mozilla/5.0 Chrome/131.0", "https://claudeai.com/chat"),
        # Consonant match (google -> ggl; gaogelo -> ggl)
        (w_ts, _BID, "visible", "192.0.2.4", "Mozilla/5.0 Chrome/131.0", "https://gaogelo.example/x"),
        (b_ts, _BID, "visible", "192.0.2.5", "Mozilla/5.0 Chrome/131.0", "https://geeglu.example/y"),
        # ref_stem substring of bot (length(bs) > length(ref_stem), >= 3)
        (w_ts, _BID, "visible", "192.0.2.6", "Mozilla/5.0 Chrome/131.0", "https://plexity.example/p"),
        # bot substring of ref_stem with ref_stem longer than max_bot_len
        (
            w_ts,
            _BID,
            "visible",
            "192.0.2.7",
            "Mozilla/5.0 Chrome/131.0",
            "https://superlongperplexityreferraldomain.example/p",
        ),
        # Short (<3B) stem: exact matches 'ai', must NOT match substring/consonant of longer bots
        (w_ts, _BID, "visible", "192.0.2.8", "Mozilla/5.0 Chrome/131.0", "https://ai.example/"),
        (w_ts, _BID, "visible", "192.0.2.9", "Mozilla/5.0 Chrome/131.0", "https://go.example/"),
        # UTF-8 multi-byte referrer matching UTF-8 bot stem by byte position/length
        (w_ts, _BID, "visible", "192.0.2.10", "Mozilla/5.0 Chrome/131.0", "https://aé.example/"),
        (w_ts, _BID, "visible", "192.0.2.11", "Mozilla/5.0 Chrome/131.0", "https://cafébar.example/"),
        (w_ts, _BID, "visible", "192.0.2.12", "Mozilla/5.0 Chrome/131.0", "https://日本語aeiou.example/"),
        # Substring of UTF-8 bot whose byte length (18) exceeds all ASCII bots (11) while char length (6) does not
        (w_ts, _BID, "visible", "192.0.2.25", "Mozilla/5.0 Chrome/131.0", "https://本語テスト.example/"),
        # -User and -EXTERNALFETCHER variants with empty, '-', and non-empty referer (UA token wins)
        (w_ts, _BID, "visible", "192.0.2.13", "ChatGPT-User/1.0", ""),
        (w_ts, _BID, "visible", "192.0.2.14", "Claude-EXTERNALFETCHER/2.0", "-"),
        (w_ts, _BID, "visible", "192.0.2.15", "Google-User/1.0", "https://unrelated.example/"),
        (b_ts, _BID, "visible", "192.0.2.16", "Perplexity-User/1.0", ""),
        # Crawler UA must be excluded even with -user or matching referer
        (w_ts, _BID, "visible", "192.0.2.17", "Googlebot-User/1.0", "https://google.com/"),
        (w_ts, _BID, "visible", "192.0.2.18", "SomeCrawler/1.0", "https://google.com/"),
        # Non-matching referrer
        (w_ts, _BID, "visible", "192.0.2.19", "Mozilla/5.0 Chrome/131.0", "https://facebook.com/"),
        # Empty IP, empty referer, and non-visible row must be excluded
        (w_ts, _BID, "visible", "", "Mozilla/5.0 Chrome/131.0", "https://google.com/"),
        (w_ts, _BID, "visible", "192.0.2.26", "Mozilla/5.0 Chrome/131.0", ""),
        (w_ts, _BID, "visible", "192.0.2.27", "Mozilla/5.0 (-user)", "-"),
        (w_ts, _BID_HIDDEN, "pending", "192.0.2.20", "Mozilla/5.0 Chrome/131.0", "https://google.com/"),
        # NUL-byte token inside UA-extracted vs non-matching boundary across bots
        (w_ts, _BID, "visible", "192.0.2.21", "Mozilla/5.0 Chrome/131.0", "https://a\x00p.example/"),
        (w_ts, _BID, "visible", "192.0.2.22", "Mozilla/5.0 Chrome/131.0", "https://byte\x00sp.example/"),
        # UA contains -user / -externalfetcher marker but extract() returns '': must fall back to referer
        (w_ts, _BID, "visible", "192.0.2.23", "Mozilla/5.0 (-user)", "https://google.com/fallback"),
        (w_ts, _BID, "visible", "192.0.2.24", "Mozilla/5.0 (_-externalfetcher)", "https://claudeai.com/fallback"),
    ]
    v1_vals = []
    v2_vals = []
    for ts, bid, state, ip, ua, ref in rows:
        ua_lit = _ch_sql_literal(ua)
        ref_lit = _ch_sql_literal(ref)
        ip_lit = _ch_sql_literal(ip)
        v1_vals.append(
            f"('svc1', '{ts}', '{bid}', '{state}', {ip_lit}, "
            f"map('ua', {ua_lit}, 'referer', {ref_lit}), {ua_lit}, {ref_lit})"
        )
        v2_ip = f"toIPv6OrNull({ip_lit})" if ip else "NULL"
        v2_vals.append(f"('svc1', '{ts}', '{bid}', '{state}', {v2_ip}, {ua_lit}, {ref_lit})")
    sess.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
    sess.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))
    return sess


def _run_ch_sql(sess: Any, sql: str, params: dict[str, Any], *, enable_analyzer: int) -> list[tuple[str, int, int]]:
    out = str(
        sess.query(
            f"{sql} SETTINGS enable_analyzer={enable_analyzer}",
            "JSONEachRow",
            params=params,
        )
    ).strip()
    if not out:
        return []
    parsed = [json.loads(line) for line in out.splitlines() if line.strip()]
    return sorted((str(r["bot_stem"]), int(r["w_referrals"]), int(r["b_referrals"])) for r in parsed)


@pytest.mark.parametrize(
    "table,use_cf", [("request_facts", False), ("request_facts", True), ("request_facts_v2", True)]
)
@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize(
    "case",
    ["all_match_paths", "no_cons_ge3", "no_bots_ge3", "empty_runtime_arrays", "multi_chunk_bots"],
)
@pytest.mark.parametrize("use_precomputed_params", [False, True])
def test_crawler_disparity_referrals_chdb_parity(
    table: str,
    use_cf: bool,
    enable_analyzer: int,
    case: str,
    use_precomputed_params: bool,
) -> None:
    sess = _build_session()
    ordered_bots = [
        "google",
        "anthropic",
        "perplexity",
        "chatgpt",
        "claude",
        "ai",
        "café",
        "aébc",
        "日本語",
        "日本語テスト",
        "byte\x00spider",
    ]
    ordered_cons = [re.sub(r"[aeiou]", "", s) for s in ordered_bots]
    ordered_doms = [
        "",
        "claudeai",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]
    doms_non_empty = sorted({d for d in ordered_doms if d})
    cons_ge3 = sorted({c for c in ordered_cons if len(c) >= 3})
    bots_ge3 = sorted({s for s in ordered_bots if len(s) >= 3})

    params: dict[str, Any] = {
        "service_id": "svc1",
        "baseline_start": _B_START.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_start": _W_START.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_end": _END.strftime("%Y-%m-%d %H:%M:%S.000"),
        "cb": json.dumps(ordered_bots),
        "cc": json.dumps(ordered_cons),
        "cd": json.dumps(ordered_doms),
        "cdne": json.dumps(doms_non_empty),
        "cc3": json.dumps([] if case == "empty_runtime_arrays" else cons_ge3),
        "cb3": json.dumps([] if case == "empty_runtime_arrays" else bots_ge3),
    }

    cand_bots_arr = "JSONExtract({cb:String}, 'Array(String)')"
    cand_cons_arr = "JSONExtract({cc:String}, 'Array(String)')"
    cand_doms_arr = "JSONExtract({cd:String}, 'Array(String)')"
    cand_doms_ne_arr = "JSONExtract({cdne:String}, 'Array(String)')"

    cand_cons_ge3_arr: str | None = "JSONExtract({cc3:String}, 'Array(String)')"
    cand_bots_ge3_arr: str | None = "JSONExtract({cb3:String}, 'Array(String)')"
    if case == "no_cons_ge3":
        cand_cons_ge3_arr = None
    elif case == "no_bots_ge3":
        cand_bots_ge3_arr = None
    elif case == "multi_chunk_bots":
        mid = len(bots_ge3) // 2
        params["cb3_0"] = json.dumps(bots_ge3[:mid])
        params["cb3_1"] = json.dumps(bots_ge3[mid:])
        cand_bots_ge3_arr = (
            "arrayConcat(JSONExtract({cb3_0:String}, 'Array(String)'), JSONExtract({cb3_1:String}, 'Array(String)'))"
        )

    max_len_sql: str | None = None
    concat_sql: str | None = None
    if use_precomputed_params and cand_bots_ge3_arr is not None:
        effective_bots_ge3 = [] if case == "empty_runtime_arrays" else bots_ge3
        params["max_bot_len"] = max((len(s.encode("utf-8")) for s in effective_bots_ge3), default=0)
        params["concat_bots"] = "\x00".join(effective_bots_ge3)
        max_len_sql = "{max_bot_len:UInt32}"
        concat_sql = "{concat_bots:String}"

    old_sql = _old_crawler_disparity_referrals_sql(
        cand_bots_arr=cand_bots_arr,
        cand_cons_arr=cand_cons_arr,
        cand_doms_arr=cand_doms_arr,
        cand_doms_non_empty_arr=cand_doms_ne_arr,
        cand_cons_ge3_arr=cand_cons_ge3_arr,
        cand_bots_ge3_arr=cand_bots_ge3_arr,
        use_cf=use_cf,
        params=params,
        table=table,
    )
    new_sql = crawler_disparity_referrals_sql(
        cand_bots_arr=cand_bots_arr,
        cand_cons_arr=cand_cons_arr,
        cand_doms_arr=cand_doms_arr,
        cand_doms_non_empty_arr=cand_doms_ne_arr,
        cand_cons_ge3_arr=cand_cons_ge3_arr,
        cand_bots_ge3_arr=cand_bots_ge3_arr,
        cand_bots_ge3_max_len_sql=max_len_sql,
        cand_bots_ge3_concat_sql=concat_sql,
        use_cf=use_cf,
        params=params,
        table=table,
    )

    old_rows = _run_ch_sql(sess, old_sql, params, enable_analyzer=enable_analyzer)
    new_rows = _run_ch_sql(sess, new_sql, params, enable_analyzer=enable_analyzer)
    assert new_rows == old_rows
    if case == "all_match_paths":
        by_bot = {b: (w, bl) for b, w, bl in new_rows}
        # google: 192.0.2.1 (exact, deduped), 192.0.2.4 (cons), 192.0.2.15 (Google-User overrides referer), 192.0.2.23 (fallback when extract is ''); baseline: 192.0.2.2, 192.0.2.5
        assert by_bot["google"] == (4, 2)
        assert by_bot["anthropic"] == (2, 0)
        assert by_bot["chatgpt"] == (1, 0)
        assert by_bot["claude"] == (3, 0)
        assert by_bot["perplexity"] == (2, 1)
        assert by_bot["ai"] == (1, 0)
        assert by_bot["café"] == (1, 0)
        assert by_bot["aébc"] == (1, 0)
        assert by_bot["日本語"] == (1, 0)
        assert by_bot["日本語テスト"] == (1, 0)
        assert by_bot["byte\x00spider"] == (1, 0)


def test_crawler_disparity_referrals_structural_optimizations() -> None:
    sql_min = crawler_disparity_referrals_sql(
        cand_bots_arr="['google']",
        cand_cons_arr="['ggl']",
        cand_doms_arr="['']",
        cand_cons_ge3_arr=None,
        cand_bots_ge3_arr="[]",
        table="request_facts",
    )
    assert "replaceRegexpAll(" not in sql_min
    assert "GROUP BY bot_stem" in sql_min
    assert "ref_grp AS (" not in sql_min
    assert "ref_vals" not in sql_min
    assert "ua_vals" not in sql_min
    assert "INNER JOIN" not in sql_min
    assert "LEFT JOIN" not in sql_min
    assert sql_min.count("FROM request_facts ") == 1
    assert "GROUP BY ref_stem, is_w" in sql_min
    assert "uniqCombinedState(client_ip) AS ip_state" in sql_min
    assert "uniqCombinedMergeIf(ip_state, is_w) AS w_referrals" in sql_min
    assert "uniqCombinedMergeIf(ip_state, NOT is_w) AS b_referrals" in sql_min
    assert "['_ua_stem', '_ref_dom']" not in sql_min
    assert "WHERE ref_stem != '' AND (ref_stem IN ['google']) GROUP BY ref_stem, is_w" in sql_min
    assert "HAVING ref_stem" not in sql_min
    assert (
        "((custom_fields['referer'] != '' AND custom_fields['referer'] != '-') "
        "OR multiSearchAnyCaseInsensitive(custom_fields['ua'], ['-user', '-externalfetcher']))" in sql_min
    )
    assert "_ua_stem IN ['google']" not in sql_min
    assert "_ref_dom IN ['google']" not in sql_min
    assert "has(['google']" not in sql_min
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua']," in sql_min
    min_pre, min_where = sql_min.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "client_ip != ''" in min_where
    assert "batch_id" not in min_pre
    assert "multiSearchAny(_ua_stem," not in sql_min
    assert "multiSearchAny(_ref_dom," not in sql_min
    assert "multiSearchAny(ref_stem," not in sql_min
    assert "arrayStringConcat(" not in sql_min

    sql_full = crawler_disparity_referrals_sql(
        cand_bots_arr="JSONExtract({cb:String}, 'Array(String)')",
        cand_cons_arr="JSONExtract({cc:String}, 'Array(String)')",
        cand_doms_arr="JSONExtract({cd:String}, 'Array(String)')",
        cand_doms_non_empty_arr="JSONExtract({cdne:String}, 'Array(String)')",
        cand_cons_ge3_arr="JSONExtract({cc3:String}, 'Array(String)')",
        cand_bots_ge3_arr="JSONExtract({cb3:String}, 'Array(String)')",
        use_cf=True,
        table="request_facts_v2",
    )
    assert "replaceRegexpAll(" not in sql_full
    assert "GROUP BY bot_stem" in sql_full
    assert "ref_vals" not in sql_full
    assert "ua_vals" not in sql_full
    assert "INNER JOIN" not in sql_full
    assert "LEFT JOIN" not in sql_full
    assert sql_full.count("FROM request_facts_v2 ") == 1
    assert "GROUP BY ref_stem, is_w" in sql_full
    assert "uniqCombinedState(assumeNotNull(client_ip)) AS ip_state" in sql_full
    assert "replaceRegexpOne" not in sql_full
    assert "uniqCombinedMergeIf(ip_state, is_w) AS w_referrals" in sql_full
    assert "uniqCombinedMergeIf(ip_state, NOT is_w) AS b_referrals" in sql_full
    assert "WITH JSONExtract({cb:String}, 'Array(String)') AS _cd_bots" in sql_full
    assert "JSONExtract({cb3:String}, 'Array(String)') AS _cd_bots3" in sql_full
    assert "JSONExtract({cc3:String}, 'Array(String)') AS _cd_cons3" in sql_full
    assert sql_full.count("multiSearchAny(ref_stem, _cd_bots3)") == 1
    assert "multiSearchAny(_ua_stem," not in sql_full
    assert "multiSearchAny(_ref_dom," not in sql_full
    assert "arrayMax(arrayMap(bs -> length(bs), _cd_bots3))" in sql_full
    assert "arrayStringConcat(_cd_bots3, char(0))" in sql_full
    assert "toLowCardinality(if(multiSearchAnyCaseInsensitive(`_cf_ua`, ['-user', '-externalfetcher'])," in sql_full
    assert sql_full.count("translate(ref_stem, 'aeiou', '') IN _cd_cons3") == 1
    assert "WHERE ref_stem != '' AND (ref_stem IN _cd_bots" in sql_full
    assert "HAVING ref_stem" not in sql_full
    assert (
        "((`_cf_referer` != '' AND `_cf_referer` != '-') "
        "OR multiSearchAnyCaseInsensitive(`_cf_ua`, ['-user', '-externalfetcher']))" in sql_full
    )
    assert sql_full.count("JSONExtract({cb3:String}, 'Array(String)')") == 1
    assert "has(" not in sql_full
    assert "if(_ua_stem != '', _ua_stem, _ref_dom) AS ref_stem" in sql_full
    assert "cutWWW(" not in sql_min
    assert "cutWWW(" not in sql_full
    assert "splitByChar(" not in sql_min
    assert "splitByChar(" not in sql_full
    assert sql_min.count("substringIndex(domainWithoutWWW(lower(domain(custom_fields['referer']))), '.', 1)") == 1
    assert sql_full.count("substringIndex(domainWithoutWWW(lower(domain(`_cf_referer`))), '.', 1)") == 1
    assert sql_min.count("extract(custom_fields['ua'], '(?i)([a-z0-9]+)-(?:user|externalfetcher)')") == 1
    assert sql_full.count("extract(`_cf_ua`, '(?i)([a-z0-9]+)-(?:user|externalfetcher)')") == 1

    sql_precomputed = crawler_disparity_referrals_sql(
        cand_bots_arr="JSONExtract({cb:String}, 'Array(String)')",
        cand_cons_arr="JSONExtract({cc:String}, 'Array(String)')",
        cand_doms_arr="JSONExtract({cd:String}, 'Array(String)')",
        cand_doms_non_empty_arr="JSONExtract({cdne:String}, 'Array(String)')",
        cand_cons_ge3_arr="JSONExtract({cc3:String}, 'Array(String)')",
        cand_bots_ge3_arr="JSONExtract({cb3:String}, 'Array(String)')",
        cand_bots_ge3_max_len_sql="{max_bot_len:UInt32}",
        cand_bots_ge3_concat_sql="{concat_bots:String}",
        use_cf=True,
        table="request_facts_v2",
    )
    assert "arrayMax(" not in sql_precomputed
    assert "arrayStringConcat(" not in sql_precomputed
    assert sql_precomputed.count("length(ref_stem) <= {max_bot_len:UInt32}") == 1
    assert sql_precomputed.count("position({concat_bots:String}, ref_stem) > 0") == 1
    assert "isNotNull(client_ip)" in sql_precomputed.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[1]


@pytest.mark.parametrize("bot_stems,expect_ge3", [(["ai", "byte\x00spider", "日本語テスト"], True), (["ai"], False)])
def test_crawler_disparity_evaluator_passes_precomputed_bot_params(
    monkeypatch: pytest.MonkeyPatch,
    bot_stems: list[str],
    expect_ge3: bool,
) -> None:
    from types import SimpleNamespace

    from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
    from backend.high_scale.insights import evaluator

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: frozenset({"ua", "referer", "ip", "resp_bytes", "timestamp"}),
    )

    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    seen: dict[str, tuple[str, dict[str, Any]]] = {}

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            p = dict(params or {})
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(frozenset({"ua", "referer", "ip", "resp_bytes"})),
                        "window_mask": insight_capture_mask(frozenset({"ua", "referer", "ip", "resp_bytes"})),
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                    }
                ]
            if "/* insight:crawler_disparity_candidates */" in sql:
                return [{"bot_stem": s} for s in bot_stems]
            if "/* insight:crawler_disparity_bots */" in sql:
                return [
                    {
                        "bot_stem": s,
                        "raw_tok": f"{s}bot",
                        "ua_dom": "",
                        "w_crawls": 500,
                        "b_crawls": 100,
                        "w_bytes": 10000,
                        "b_bytes": 2000,
                    }
                    for s in bot_stems
                ]
            if "/* insight:crawler_disparity_referral_matches */" in sql:
                return [{"_k": "ref", "val": "https://www.google.com/"}]
            if "/* insight:crawler_disparity_referrals */" in sql:
                seen["refs"] = (sql, p)
                return [{"bot_stem": s, "w_referrals": 1, "b_referrals": 1} for s in bot_stems]
            if "/* insight:crawler_disparity_site_totals */" in sql:
                return [{"site_resp_total": 100000}]
            return []

    from typing import cast

    svc = cast(Any, SimpleNamespace(service_id="svc-precomp", client=_Client()))
    evaluator._evaluate(
        svc,
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=now.isoformat(),
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"ua", "referer", "ip", "resp_bytes", "timestamp"}),
    )
    refs_sql, refs_params = seen["refs"]
    assert "arrayMax(" not in refs_sql
    assert "arrayStringConcat(" not in refs_sql
    assert refs_sql.count("substringIndex(") == 1
    assert refs_sql.count("extract(") == 1
    if expect_ge3:
        assert "{max_bot_len:UInt32}" in refs_sql
        assert "{concat_bots:String}" in refs_sql
        assert refs_params["max_bot_len"] == 18
        assert refs_params["concat_bots"] == "byte\x00spider\x00日本語テスト"
    else:
        assert "max_bot_len" not in refs_params
        assert "concat_bots" not in refs_params
        assert "{max_bot_len:UInt32}" not in refs_sql
        assert "{concat_bots:String}" not in refs_sql


@pytest.mark.parametrize("table,use_cf", [("request_facts", False), ("request_facts_v2", True)])
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_crawler_disparity_strips_www_prefix_from_referer_domains(
    table: str,
    use_cf: bool,
    enable_analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    sess = chdb_session.Session()
    sess.query("SET session_timezone = 'UTC'")
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{_BID}', 'visible', 1)")
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
        "custom_fields Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    sess.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
        "_cf_ua LowCardinality(String) DEFAULT '', _cf_referer String DEFAULT '', "
        "_cf_resp_bytes Nullable(Int64) DEFAULT NULL"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )

    w_ts = "2026-12-26 09:00:00.000"
    ref_rows: list[tuple[str, str, str]] = [
        ("198.51.100.1", "Mozilla/5.0 Chrome/131.0", "https://www.google.com/search"),
        ("198.51.100.2", "Mozilla/5.0 Chrome/131.0", "https://WWW.GOOGLE.COM/search"),
        ("198.51.100.3", "Mozilla/5.0 Chrome/131.0", "https://google.com/search"),
        ("198.51.100.4", "Mozilla/5.0 Chrome/131.0", "www.perplexity.ai/search"),
        ("198.51.100.5", "Mozilla/5.0 Chrome/131.0", "https://WwW.ChatGPT.Com/chat"),
        ("198.51.100.6", "Mozilla/5.0 Chrome/131.0", "http://www.anthropic.co.uk/bar"),
        ("198.51.100.7", "Mozilla/5.0 Chrome/131.0", "https://www2.claude.com/"),
        ("198.51.100.8", "Mozilla/5.0 Chrome/131.0", "https://sub.www.claude.com/"),
        ("198.51.100.9", "Mozilla/5.0 Chrome/131.0", ""),
        ("198.51.100.10", "Mozilla/5.0 Chrome/131.0", "-"),
        ("198.51.100.11", "Mozilla/5.0 Chrome/131.0", "not a url"),
        ("198.51.100.12", "Mozilla/5.0 Chrome/131.0", "https://www./"),
        ("198.51.100.13", "Mozilla/5.0 Chrome/131.0", "https://www/"),
    ]
    bot_rows = [(f"198.51.100.{100 + i}", "Googlebot/2.1 (+https://google.com/bot)", "") for i in range(55)]
    v1_vals: list[str] = []
    v2_vals: list[str] = []
    for ip, ua, ref in [*ref_rows, *bot_rows]:
        ua_lit = _ch_sql_literal(ua)
        ref_lit = _ch_sql_literal(ref)
        ip_lit = _ch_sql_literal(ip)
        v1_vals.append(
            f"('svc1', '{w_ts}', '{_BID}', 'visible', {ip_lit}, "
            f"map('ua', {ua_lit}, 'referer', {ref_lit}, 'resp_bytes', '100000'))"
        )
        v2_vals.append(f"('svc1', '{w_ts}', '{_BID}', 'visible', toIPv6OrNull({ip_lit}), {ua_lit}, {ref_lit}, 100000)")
    sess.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
    sess.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))

    ordered_bots = ["google", "perplexity", "chatgpt", "anthropic", "claude", "www2", "sub"]
    ordered_cons = [re.sub(r"[aeiou]", "", s) for s in ordered_bots]
    ordered_doms = [""] * len(ordered_bots)
    params: dict[str, Any] = {
        "service_id": "svc1",
        "baseline_start": _B_START.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_start": _W_START.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_end": _END.strftime("%Y-%m-%d %H:%M:%S.000"),
        "cb": json.dumps(ordered_bots),
        "cc": json.dumps(ordered_cons),
        "cd": json.dumps(ordered_doms),
        "cc3": json.dumps(sorted({c for c in ordered_cons if len(c) >= 3})),
        "cb3": json.dumps(sorted({b for b in ordered_bots if len(b) >= 3})),
    }

    ref_sql = crawler_disparity_referrals_sql(
        cand_bots_arr="JSONExtract({cb:String}, 'Array(String)')",
        cand_cons_arr="JSONExtract({cc:String}, 'Array(String)')",
        cand_doms_arr="JSONExtract({cd:String}, 'Array(String)')",
        cand_cons_ge3_arr="JSONExtract({cc3:String}, 'Array(String)')",
        cand_bots_ge3_arr="JSONExtract({cb3:String}, 'Array(String)')",
        use_cf=use_cf,
        params=params,
        table=table,
    )
    by_bot = {b: (w, bl) for b, w, bl in _run_ch_sql(sess, ref_sql, params, enable_analyzer=enable_analyzer)}
    assert by_bot["google"] == (3, 0)
    assert by_bot["perplexity"] == (1, 0)
    assert by_bot["chatgpt"] == (1, 0)
    assert by_bot["anthropic"] == (1, 0)
    assert by_bot["www2"] == (1, 0)
    assert by_bot["sub"] == (1, 0)
    assert "claude" not in by_bot

    single_sql = _base_sql(
        DETECTIONS["crawler_disparity"],
        "crawler_disparity",
        use_cf=use_cf,
        constant_sample_weight=True,
        table=table,
    )
    assert "cutWWW(" not in single_sql
    assert "domainWithoutWWW(lower(domain(referer)))" in single_sql
    raw_out = str(
        sess.query(f"{single_sql} SETTINGS enable_analyzer={enable_analyzer}", "JSONEachRow", params=params)
    ).strip()
    assert raw_out
    single_rows = [json.loads(line) for line in raw_out.splitlines() if line.strip()]
    google_row = next(r for r in single_rows if r["label"] == "googlebot")
    assert int(google_row["w_referrals"]) == 3


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("phase", ["both", "baseline"])
def test_crawler_disparity_referrals_low_cardinality_json_with_parity_chdb(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
    phase: str,
) -> None:
    """Verify HAVING ref_stem parity vs legacy SQL on LowCardinality v2 with >2000 rows and JSON WITH params."""
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    bid = "11111111-1111-4111-8111-111111111111"
    bots = ["google", "gpt", "bing"]
    cons = ["ggl", "gpt", "bng"]
    doms = ["google", "openai", "bing"]
    params: dict[str, Any] = {
        "service_id": "svc-cd-lc",
        "baseline_start": b_start.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S.000"),
        "window_end": now.strftime("%Y-%m-%d %H:%M:%S.000"),
        "cb": json.dumps(bots),
        "cc": json.dumps(cons),
        "cd": json.dumps(doms),
        "cdne": json.dumps(doms),
        "cc3": json.dumps(cons),
        "cb3": json.dumps(bots),
        "max_bot_len": 6,
        "concat_bots": "\x00".join(bots),
    }

    with chdb_session.Session() as sess:
        sess.query("SET session_timezone='UTC'")
        sess.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        sess.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-cd-lc', 'request', 1, '{bid}', 'visible', 1, '2026-12-29 10:00:00.000')"
        )
        sess.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "client_ip Nullable(IPv6), `_cf_ua` LowCardinality(String), `_cf_referer` LowCardinality(String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        # >2400 rows covering IPv4-mapped IPv6, pure IPv6, NULL IPs, empty/'-'/NULL-like referers, mixed case UA/ref.
        sess.query(
            f"""
            INSERT INTO request_facts_v2
            SELECT
                'svc-cd-lc',
                if(number % 3 = 0,
                   toDateTime64('2026-12-29 11:10:00.000', 3, 'UTC'),
                   toDateTime64('2026-12-29 10:10:00.000', 3, 'UTC')) + toIntervalSecond(number % 600),
                toUUID('{bid}'),
                multiIf(
                    number % 50 = 0, NULL,
                    number % 7 = 0, toIPv6(concat('2001:db8::', hex(toUInt16(number % 400)))),
                    toIPv6(concat('::ffff:198.51.', toString(intDiv(number % 500, 256)), '.', toString(number % 256)))
                ),
                multiIf(
                    number % 20 = 0, 'GOOGLEBOT/2.1',
                    number % 30 = 1, 'ChatGPT-USER/1.0',
                    number % 40 = 2, 'Foo-ExternalFetcher/1.0',
                    number % 60 = 3, '',
                    'Mozilla/5.0 Chrome/120.0.0.0'
                ),
                multiIf(
                    number % 5 = 0, '',
                    number % 5 = 1, '-',
                    number % 12 = 2, 'https://WWW.Google.COM/search?q=1',
                    number % 18 = 3, 'https://www.OpenAI.com/',
                    number % 24 = 4, 'https://gogl.example/',
                    'https://www.bing.com/'
                )
            FROM numbers(2400)
            """
        )

        old_sql = _old_crawler_disparity_referrals_sql(
            cand_bots_arr="['google', 'gpt', 'bing']",
            cand_cons_arr="['ggl', 'gpt', 'bng']",
            cand_doms_arr="['google', 'openai', 'bing']",
            cand_doms_non_empty_arr="['google', 'openai', 'bing']",
            cand_cons_ge3_arr="['ggl', 'gpt', 'bng']",
            cand_bots_ge3_arr="['google', 'gpt', 'bing']",
            use_cf=True,
            table="request_facts_v2",
        )
        new_sql = crawler_disparity_referrals_sql(
            cand_bots_arr="JSONExtract({cb:String}, 'Array(String)')",
            cand_cons_arr="JSONExtract({cc:String}, 'Array(String)')",
            cand_doms_arr="JSONExtract({cd:String}, 'Array(String)')",
            cand_doms_non_empty_arr="JSONExtract({cdne:String}, 'Array(String)')",
            cand_cons_ge3_arr="JSONExtract({cc3:String}, 'Array(String)')",
            cand_bots_ge3_arr="JSONExtract({cb3:String}, 'Array(String)')",
            cand_bots_ge3_max_len_sql="{max_bot_len:UInt32}",
            cand_bots_ge3_concat_sql="{concat_bots:String}",
            use_cf=True,
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            table="request_facts_v2",
            phase=phase,  # type: ignore[arg-type]
        )
        old_by_bot = {b: (w, bl) for b, w, bl in _run_ch_sql(sess, old_sql, params, enable_analyzer=enable_analyzer)}
        new_by_bot = {b: (w, bl) for b, w, bl in _run_ch_sql(sess, new_sql, params, enable_analyzer=enable_analyzer)}
        assert set(new_by_bot) == set(old_by_bot)
        assert new_by_bot
        for bot, (old_w, old_b) in old_by_bot.items():
            new_w, new_b = new_by_bot[bot]
            assert new_b == old_b
            assert new_w == (old_w if phase == "both" else 0)


@pytest.mark.parametrize("table,use_cf", [("request_facts", False), ("request_facts_v2", True)])
@pytest.mark.parametrize("weighted", [False, True])
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_crawler_disparity_candidates_groups_distinct_ua_first_chdb_parity(
    table: str,
    use_cf: bool,
    weighted: bool,
    enable_analyzer: int,
) -> None:
    from backend.high_scale._common import visible_fact_clauses
    from backend.high_scale.insights.sql_queries import (
        _BOT_STEM,
        _CRAWLER_TOKEN,
        _sample_weight_sql,
        crawler_disparity_candidates_sql,
    )

    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    bid = "11111111-1111-4111-8111-111111111111"
    with chdb_session.Session() as sess:
        sess.query("SET session_timezone = 'UTC'")
        sess.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        sess.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1', 'request', 1, '{bid}', 'visible', 1, '2026-12-29 10:00:00.000')"
        )
        if table == "request_facts_v2":
            sess.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "custom_fields Map(String, String), `_cf_ua` LowCardinality(String) DEFAULT '', "
                "`_cf_sample_prob` Nullable(Float64) DEFAULT NULL"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            sess.query(
                f"""
                INSERT INTO request_facts_v2
                SELECT
                    'svc1',
                    toDateTime64('2026-12-29 11:10:00.000', 3, 'UTC') + toIntervalSecond(number % 600),
                    toUUID('{bid}'),
                    map(),
                    multiIf(
                        number % 4 = 0, 'Googlebot/2.1',
                        number % 4 = 1, 'GOOGLEBOT/2.1',
                        number % 4 = 2, 'Mozilla/5.0 Chrome/131.0',
                        ''
                    ),
                    if(number % 5 = 0, CAST(0.5, 'Nullable(Float64)'), CAST(NULL, 'Nullable(Float64)'))
                FROM numbers(240)
                """
            )
        else:
            sess.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            sess.query(
                f"""
                INSERT INTO request_facts
                SELECT
                    'svc1',
                    toDateTime64('2026-12-29 11:10:00.000', 3, 'UTC') + toIntervalSecond(number % 600),
                    toUUID('{bid}'),
                    'visible',
                    mapUpdate(
                        map('ua', multiIf(
                            number % 4 = 0, 'Googlebot/2.1',
                            number % 4 = 1, 'GOOGLEBOT/2.1',
                            number % 4 = 2, 'Mozilla/5.0 Chrome/131.0',
                            ''
                        )),
                        if(number % 5 = 0, map('sample_prob', '0.5'), map())
                    )
                FROM numbers(240)
                """
            )

        params: dict[str, Any] = {
            "service_id": "svc1",
            "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S.000"),
            "window_end": now.strftime("%Y-%m-%d %H:%M:%S.000"),
        }
        new_sql = crawler_disparity_candidates_sql(
            use_cf=use_cf,
            params=params,
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
            weight_counts=weighted,
            constant_sample_weight=(not weighted),
            table=table,
        )
        inner_part = new_sql.split(f"FROM {table} PREWHERE ", 1)[1].split("GROUP BY _ua", 1)[0]
        assert "multiSearchAnyCaseInsensitive(" not in inner_part
        assert "extract(" not in inner_part
        assert "replaceRegexpOne(" not in inner_part
        assert "lower(" not in inner_part

        ua_col = _column_expr("ua", table)
        scope = " AND ".join(visible_fact_clauses("request", table=table))
        sw_proj = f", {_sample_weight_sql(table)} AS _sample_weight" if weighted else ""
        sw_keep = ", _sample_weight" if weighted else ""
        w_cnt = "sum(_sample_weight)" if weighted else "count()"
        old_sql = rewrite_materialized_cf(
            f"SELECT bot_stem, {w_cnt} AS w_crawls FROM ("
            f"SELECT toLowCardinality({_BOT_STEM}) AS bot_stem{sw_keep} FROM ("
            f"SELECT extract(lower({ua_col}), {_CRAWLER_TOKEN}) AS raw_tok{sw_proj} "
            f"FROM {table} PREWHERE {scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            "AND event_timestamp < {window_end:DateTime64(3)} "
            f"AND {ua_col} != '' AND multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES})"
            ") WHERE raw_tok != '') WHERE bot_stem != '' GROUP BY bot_stem HAVING w_crawls >= 50",
            params,
            use_cf=use_cf,
            table=table,
        )

        def _exec(sql: str) -> list[tuple[str, float]]:
            raw = str(sess.query(f"{sql} SETTINGS enable_analyzer={enable_analyzer}", "JSONEachRow", params=params))
            return sorted(
                (str(r["bot_stem"]), float(r["w_crawls"])) for line in raw.splitlines() if (r := json.loads(line))
            )

        new_rows = _exec(new_sql)
        assert new_rows == _exec(old_sql)
        assert new_rows == [("google", 144.0 if weighted else 120.0)]
