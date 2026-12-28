"""The integer-key sessions page must return exactly what the general sessions query returns."""

from __future__ import annotations

import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.client import _PUB_FENCE_RE
from backend.high_scale import sessions
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.models.analytics import SessionsRequest
from tests.high_scale.test_session_rollup import (
    _SERVICE_ID,
    _ChdbClient,
    _isolated_chdb,
    _make_service,
    _seed_batch,
    _setup_tables,
)

pytestmark = pytest.mark.no_postgres

_BASE = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
_GAP_DAY_HOUR = _BASE + timedelta(hours=2)
_IPV4 = ["198.51.100.1", "198.51.100.2", "198.51.100.20", "198.51.100.3", "9.9.9.9", "0.0.0.0", "255.255.255.255", ""]
_IPV6 = ["2001:db8::1", "2001:db8::", "::", "::1", "::ffff:198.51.100.1", "fe80::1", "2001:db8:0:1:1:1:1:1"]
_ODD = [
    "198.051.100.1",
    "1.2.3",
    "1.2.3.4 ",
    " 1.2.3.4",
    "1.2.3.4:80",
    "999.1.1.1",
    "unknown",
    "-",
    "2001:DB8::1",
    "2001:db8:0:0:0:0:0:1",
    "::ffff:c633:6401",
    "00.0.0.0",
]
_POOLS = {"ipv4": _IPV4, "ipv6": _IPV4 + _IPV6, "odd": _IPV4 + _IPV6 + _ODD}
_JA4 = ["", "t13d1516h2_a", "t13d1516h2_b", "T13d", "q13d", "é", "it's"]
_PAGES = [(1, 7), (2, 7), (1, 500), (9999, 7)]
_WINDOWS = {
    "aligned": (_BASE, _BASE + timedelta(hours=2)),
    "whole-second": (_BASE + timedelta(minutes=2, seconds=7), _BASE + timedelta(hours=3, minutes=11, seconds=3)),
    "sub-second": (
        _BASE + timedelta(minutes=2, seconds=7, milliseconds=250),
        _BASE + timedelta(hours=3, minutes=11, seconds=3, milliseconds=750),
    ),
    "one-edge-sub-second": (_BASE, _BASE + timedelta(hours=1, minutes=10, milliseconds=500)),
    "short": (
        _BASE + timedelta(minutes=32, milliseconds=117),
        _BASE + timedelta(minutes=38, seconds=31, milliseconds=640),
    ),
}


def _events(pool: list[str], seed: int, start: datetime, minutes: int, count: int) -> list[dict[str, Any]]:
    rnd = random.Random(seed)
    events = []
    for _ in range(count):
        second = rnd.choice([rnd.randrange(minutes * 60), 7 + 120, 1800, 1920, 3 + 60 * 11, 31 + 60 * 38])
        events.append(
            {
                "ts": start
                + timedelta(
                    seconds=min(second, minutes * 60 - 1), milliseconds=rnd.choice([0, 117, 250, 639, 640, 750, 999])
                ),
                "client_ip": rnd.choice(pool),
                "ja4": rnd.choice(_JA4),
                "status": rnd.choice([200, 404, 503]),
                "whole_second": True,
            }
        )
    return events


def _boundary_events() -> list[dict[str, Any]]:
    """Two requests from one client exactly at, and one second past, the 30-minute session gap."""
    return [
        {"ts": _BASE + offset, "client_ip": ip, "ja4": "gap", "whole_second": True}
        for ip, gap in (("203.0.113.1", 1800), ("203.0.113.2", 1801))
        for offset in (
            timedelta(minutes=5, milliseconds=999),
            timedelta(minutes=5, seconds=gap),
            timedelta(minutes=5, seconds=gap * 2, milliseconds=1),
        )
    ]


@pytest.fixture(scope="module")
def services() -> Iterator[tuple[_ChdbClient, dict[str, HighScaleService]]]:
    from dataclasses import replace

    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        svc, client = _make_service(db)
        by_pool = {}
        hidden_ids: list[str] = []
        for n, (name, pool) in enumerate(_POOLS.items()):
            sid = f"{_SERVICE_ID}-{name}"
            by_pool[name] = replace(
                svc, service_id=sid, request_watermark=replace(svc.request_watermark, service_id=sid)
            )
            for part in range(3):
                _seed_batch(db, sid, f"{name}-{part}", _events(pool, n * 10 + part, _BASE, 210, 220))
            _seed_batch(db, sid, f"{name}-gap", _boundary_events())
            _seed_batch(
                db, sid, f"{name}-late", _events(pool, n * 10 + 7, _GAP_DAY_HOUR, 30, 60), emit_session_rollup=False
            )
            hidden = _seed_batch(
                db,
                sid,
                f"{name}-hidden",
                [
                    {"ts": _BASE + timedelta(minutes=m, seconds=2), "client_ip": "192.0.2.66", "ja4": "hidden"}
                    for m in (35, 125, 185)
                ],
                emit_session_rollup=False,
            )
            hidden_ids.append(f"toUUID('{hidden['request']}')")
        visible = f"batch_id NOT IN ({', '.join(hidden_ids)})"
        client.rewrite_publication_fence = lambda sql, _params=None: _PUB_FENCE_RE.sub(visible, sql)  # type: ignore[attr-defined]
        yield client, by_pool


@pytest.fixture(autouse=True)
def _real_clickhouse_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
    monkeypatch.setattr("backend.config.load_config", _no_config)
    sessions._session_ip_form_cache.clear()


def _no_config(_sid: str) -> dict[str, Any]:
    raise FileNotFoundError


def _old_time_bounds(ts_sql: str, start_dt: datetime, end_dt: datetime, *, start: str, end: str, **_: str) -> list[str]:
    return [
        *([f"{ts_sql} >= {{{start}:DateTime64(3)}}"] if start_dt.microsecond else []),
        *([f"{ts_sql} < {{{end}:DateTime64(3)}}"] if end_dt.microsecond else []),
    ]


def _general(svc: HighScaleService, req: SessionsRequest, window: tuple[datetime, datetime]) -> dict[str, Any]:
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(sessions, "_keyed_sessions_page", lambda *_a, **_k: None)
        mp.setattr(sessions, "_precise_time_bounds", _old_time_bounds)
        return _page(svc, req, window)


def _page(svc: HighScaleService, req: SessionsRequest, window: tuple[datetime, datetime]) -> dict[str, Any]:
    sessions._sessions_memo.cache.clear()
    return sessions.sessions_endpoint(svc, req, window[0].isoformat(), window[1].isoformat())


def _request(
    sort_by: str = "session_start", sort_dir: str = "desc", page: int = 1, limit: int = 500
) -> SessionsRequest:
    return SessionsRequest(sort_by=sort_by, sort_dir=sort_dir, page=page, limit=limit)


def _page_queries(client: _ChdbClient) -> list[str]:
    """Which page queries ran: the IPv4 key, the IPv6 key, or the general query."""
    kinds = []
    for sql in client.calls:
        if "/* sessions:page */" in sql:
            kinds.append("general" if "jd[jid]" not in sql else "ipv6" if "ip128" in sql else "ipv4")
    client.calls.clear()
    return kinds


def _setup_reads(monkeypatch: pytest.MonkeyPatch, table: str, window: str) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1" if table == "v2" else "0")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0" if window == "short" else "1")


_CASES = [
    (table, window, pool)
    for table in ("v1", "v2")
    for window in _WINDOWS
    for pool in _POOLS
    if not (table == "v2" and window == "short")
]


@pytest.mark.parametrize(("table", "window", "pool"), _CASES)
def test_page_matches_general_query(
    services: tuple[_ChdbClient, dict[str, HighScaleService]],
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    window: str,
    pool: str,
) -> None:
    client, by_pool = services
    svc, span = by_pool[pool], _WINDOWS[window]
    _setup_reads(monkeypatch, table, window)
    for sort_by in sorted(sessions._INDEX_FAST_SORTS):
        for sort_dir in ("asc", "desc"):
            for page, limit in _PAGES:
                req = _request(sort_by, sort_dir, page, limit)
                expected = _general(svc, req, span)
                client.calls.clear()
                assert _page(svc, req, span) == expected, (sort_by, sort_dir, page, limit)
                assert bool(expected["sessions"]) == (page != 9999)
                ran = _page_queries(client)
                if window == "short" and pool != "ipv4":
                    assert ran == ["general"]
                else:
                    form = "ipv4" if pool == "ipv4" else "ipv6"
                    assert ran == ([form] if page != 9999 else [form, "general"])
                assert expected["total"] > 20
                assert "192.0.2.66" not in {row["ip"] for row in expected["sessions"]}


def test_forms_widen_when_the_sample_missed_an_address(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, by_pool = services
    monkeypatch.setattr(sessions, "_session_ip_form_probe_sql", lambda _s: "SELECT 0 AS has_ipv6")
    for table in ("v1", "v2"):
        for window, pool, first, second in (
            ("whole-second", "ipv6", ["ipv4", "ipv6"], ["ipv6"]),
            ("whole-second", "odd", ["ipv4", "ipv6"], ["ipv6"]),
            ("short", "ipv6", ["ipv4", "general"], ["general"]),
            ("short", "odd", ["ipv4", "general"], ["general"]),
        ):
            if table == "v2" and window == "short":
                continue
            _setup_reads(monkeypatch, table, window)
            sessions._session_ip_form_cache.clear()
            expected = _general(by_pool[pool], _request(), _WINDOWS[window])
            client.calls.clear()
            for ran in (first, second):
                assert _page(by_pool[pool], _request(), _WINDOWS[window]) == expected
                assert _page_queries(client) == ran, (table, window, pool)


@pytest.mark.parametrize(("window", "pool"), [("whole-second", "ipv4"), ("whole-second", "ipv6"), ("short", "ipv4")])
def test_ja4_missing_from_the_inline_list_uses_general_query(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch, window: str, pool: str
) -> None:
    client, by_pool = services
    _setup_reads(monkeypatch, "v1", window)
    expected = _general(by_pool[pool], _request(), _WINDOWS[window])
    monkeypatch.setattr(sessions, "_MAX_INLINE_JA4", 3)
    client.calls.clear()
    assert _page(by_pool[pool], _request(), _WINDOWS[window]) == expected
    assert _page_queries(client) == [pool, "general"]
    monkeypatch.setattr(sessions, "_MAX_INLINE_JA4", 100)
    assert _page(by_pool[pool], _request(), _WINDOWS[window]) == expected
    assert _page_queries(client) == [pool]


@pytest.mark.parametrize("window", ["aligned", "short"])
def test_gap_span_empty_window_and_flags(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch, window: str
) -> None:
    client, by_pool = services
    svc = by_pool["ipv4"]
    _setup_reads(monkeypatch, "v1", window)
    start, end = _WINDOWS[window]

    gap_window = (start, _GAP_DAY_HOUR + timedelta(hours=1))
    assert _page(svc, _request(), gap_window) == _general(svc, _request(), gap_window)

    empty = (start + timedelta(days=30), end + timedelta(days=30))
    assert _page(svc, _request(), empty) == _general(svc, _request(), empty)

    for fields in (["ja4"], ["status"]):
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg, fields=fields: fields)
        client.calls.clear()
        got = _page(svc, _request(), (start, end))
        assert _page_queries(client) == ["ipv4"]
        assert got == _general(svc, _request(), (start, end))


def test_canonical_ipv4_check_agrees_with_reprinting_the_address(
    services: tuple[_ChdbClient, dict[str, HighScaleService]],
) -> None:
    client, _ = services
    rnd = random.Random(5)
    octets = ["0", "00", "1", "01", "001", "9", "10", "010", "99", "099", "100", "255", "256", "", " 1", "1 "]
    texts = [".".join(rnd.choice(octets) for _ in range(rnd.choice([3, 4, 4, 4, 4, 5]))) for _ in range(4000)]
    values = ", ".join(f"'{t}'" for t in [*texts, *_IPV4, *_IPV6, *_ODD])
    ip4 = "IPv4StringToNumOrDefault(client_ip)"
    rows = client.execute(
        f"SELECT client_ip, {sessions._canonical_ipv4_sql(ip4)} AS got, IPv4NumToString({ip4}) = client_ip AS want "
        f"FROM (SELECT arrayJoin([{values}]) AS client_ip)"
    )
    assert [r["client_ip"] for r in rows if r["got"] != r["want"]] == []
    assert {int(r["want"]) for r in rows} == {0, 1}


def test_keyed_page_uses_rollup_ja4_literals_and_retries_inline_on_miss(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid
    from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
    from tests.high_scale.test_session_rollup import _insert_receipt

    client, by_pool = services
    svc = by_pool["ipv4"]
    _setup_reads(monkeypatch, "v1", "aligned")
    sessions._ja4_dict_cache.clear()
    span = _WINDOWS["aligned"]

    # Seed dimension='ja4' rows missing one JA4 present in _JA4 so the retry path is also exercised.
    bid = publication_batch_uuid(svc.service_id, "request_aggregate", "1", build_batch_id_from_manifest_id("ja4-lit"))
    _insert_receipt(client._db, svc.service_id, "request_aggregate", bid, "visible")
    bkt = span[0].strftime("%Y-%m-%d %H:%M:%S")
    ja4_seed = [
        f'{{"service_id":"{svc.service_id}","bucket_start":"{bkt}","dimension":"ja4","value":"{val}","request_count":5,"batch_id":"{bid}","publication_state":"visible"}}'
        for val in _JA4[:-1]
    ]
    client._db.query("INSERT INTO request_aggregates FORMAT JSONEachRow\n" + "\n".join(ja4_seed))
    orig_rewrite = client.rewrite_publication_fence  # type: ignore[attr-defined]
    monkeypatch.setattr(
        client,
        "rewrite_publication_fence",
        lambda sql, _p=None: (
            f"batch_id = toUUID('{bid}')" if "domain='request_aggregate'" in sql else orig_rewrite(sql, _p)
        ),
        raising=False,
    )
    expected = _general(svc, _request(), span)
    client.calls.clear()
    actual = _page(svc, _request(), span)
    assert actual == expected
    page_sqls = [s for s in client.calls if "/* sessions:page */" in s]
    assert len(page_sqls) == 2
    assert "{kjd0:String}" in page_sqls[0]
    assert "WHERE indexHint(" not in page_sqls[0]
    assert "WHERE indexHint(" in page_sqls[1]
    assert "jd[jid]" in page_sqls[1]

    # Once all JA4 values are present in the rollup, only the single literal-jd page query runs.
    bid2 = publication_batch_uuid(svc.service_id, "request_aggregate", "1", build_batch_id_from_manifest_id("ja4-all"))
    _insert_receipt(client._db, svc.service_id, "request_aggregate", bid2, "visible")
    client._db.query(
        "INSERT INTO request_aggregates FORMAT JSONEachRow\n"
        f'{{"service_id":"{svc.service_id}","bucket_start":"{bkt}","dimension":"ja4","value":"{_JA4[-1]}","request_count":5,"batch_id":"{bid2}","publication_state":"visible"}}\n'
        f'{{"service_id":"{svc.service_id}","bucket_start":"{bkt}","dimension":"ja4","value":"gap","request_count":5,"batch_id":"{bid2}","publication_state":"visible"}}'
    )
    monkeypatch.setattr(
        client,
        "rewrite_publication_fence",
        lambda sql, _p=None: (
            f"batch_id IN (toUUID('{bid}'), toUUID('{bid2}'))"
            if "domain='request_aggregate'" in sql
            else orig_rewrite(sql, _p)
        ),
        raising=False,
    )
    sessions._ja4_dict_cache.clear()
    client.calls.clear()
    assert _page(svc, _request(), span) == expected
    page_sqls_full = [s for s in client.calls if "/* sessions:page */" in s]
    assert len(page_sqls_full) == 1
    assert "{kjd0:String}" in page_sqls_full[0]
    assert "WHERE indexHint(" not in page_sqls_full[0]


def test_keyed_rollup_uses_inorder_window_and_single_scan_without_grouparray(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace

    client, by_pool = services
    span = _WINDOWS["aligned"]
    _setup_reads(monkeypatch, "v1", "aligned")

    class _SettingsClient:
        def __init__(self, inner: _ChdbClient) -> None:
            self._inner = inner
            self.recorded: list[tuple[str, dict[str, str] | None]] = []

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            self.recorded.append((sql, settings))
            return self._inner.execute(sql, params)

        def rewrite_publication_fence(self, sql: str, params: dict[str, Any] | None = None) -> str:
            return self._inner.rewrite_publication_fence(sql, params)  # type: ignore[attr-defined]

    for pool in ("ipv4", "ipv6"):
        sc = _SettingsClient(client)
        svc = replace(by_pool[pool], client=sc)  # type: ignore[arg-type]
        sessions._session_ip_form_cache.clear()
        expected = _general(by_pool[pool], _request(), span)
        actual = _page(svc, _request(), span)
        assert actual == expected
        page_calls = [(sql, st) for sql, st in sc.recorded if "/* sessions:page */" in sql]
        assert len(page_calls) == 1
        sql, st = page_calls[0]
        assert "rollup_gap_buckets AS (" in sql
        assert "GROUP BY gap_bucket, has_ip, client_ip, ja4" in sql
        assert "groupArray(" not in sql
        assert "v4_gap_buckets" not in sql
        assert "fromUnixTimestamp64Milli(toInt64(min(b_min_ms))" not in sql
        assert "lagInFrame(b_max_ms" in sql
        assert "needs_fallback_row" in sql
        assert st == {"optimize_aggregation_in_order": "1"}

    # Raw-only short windows do not pass optimize_aggregation_in_order.
    _setup_reads(monkeypatch, "v1", "short")
    sc_short = _SettingsClient(client)
    svc_short = replace(by_pool["ipv4"], client=sc_short)  # type: ignore[arg-type]
    sessions._session_ip_form_cache.clear()
    assert _page(svc_short, _request(), _WINDOWS["short"]) == _general(by_pool["ipv4"], _request(), _WINDOWS["short"])
    short_calls = [(sql, st) for sql, st in sc_short.recorded if "/* sessions:page */" in sql]
    assert len(short_calls) == 1
    assert "rollup_gap_buckets AS (" not in short_calls[0][0]
    assert "groupArray(" not in short_calls[0][0]
    assert short_calls[0][1] is None


def test_multibucket_gap_splits_match_general_across_ip_forms(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace

    client, by_pool = services
    base_svc = by_pool["ipv4"]
    sid = f"{_SERVICE_ID}-multisplit"
    svc = replace(base_svc, service_id=sid, request_watermark=replace(base_svc.request_watermark, service_id=sid))
    # 5 distinct 30-min buckets per client with 2 breaks (>1800s) -> 3 sessions (sid 1, 2, 3).
    offsets = [
        timedelta(minutes=5),
        timedelta(minutes=34),  # gap 29m -> merges with 5m (session 1)
        timedelta(minutes=95),  # gap 61m -> session 2
        timedelta(minutes=124),  # gap 29m -> merges with 95m (session 2)
        timedelta(minutes=185),  # gap 61m -> session 3
    ]
    events = [
        {"ts": _BASE + off, "client_ip": ip, "ja4": "ms", "whole_second": True}
        for ip in ("198.51.100.77", "2001:db8::77", "")
        for off in offsets
    ]
    _seed_batch(client._db, sid, "ms-a", events[:8])
    _seed_batch(client._db, sid, "ms-b", events[7:])
    _setup_reads(monkeypatch, "v1", "aligned")
    span = (_BASE, _BASE + timedelta(hours=4))
    for sort_by in sorted(sessions._INDEX_FAST_SORTS):
        for sort_dir in ("asc", "desc"):
            for page, limit in ((1, 3), (2, 3), (3, 3), (4, 3)):
                req = _request(sort_by, sort_dir, page, limit)
                expected = _general(svc, req, span)
                got = _page(svc, req, span)
                assert got == expected, (sort_by, sort_dir, page, limit)
                assert got["total"] == 9


def test_rollup_is_ipv6_skips_ipv4_probe_and_survives_ingest_invalidation(
    services: tuple[_ChdbClient, dict[str, HighScaleService]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.repositories.utils.response_cache import invalidate_service_cache

    client, by_pool = services
    svc = by_pool["ipv6"]
    _setup_reads(monkeypatch, "v1", "whole-second")
    sessions._session_ip_form_cache.clear()
    sessions._ja4_dict_cache.clear()

    def _boom(_sources: Any) -> str:
        raise AssertionError("_session_ip_form_probe_sql should not run when rollup reports is_ipv6=true")

    monkeypatch.setattr(sessions, "_session_ip_form_probe_sql", _boom)
    monkeypatch.setattr(
        sessions,
        "_build_ja4_dict_rollup_sql",
        lambda *_a, **_k: (
            "SELECT '' AS ja4, 1 AS has_ipv6, 1 AS ipv6_observed",
            {},
        ),
    )
    expected = _general(svc, _request(), _WINDOWS["whole-second"])
    client.calls.clear()
    assert _page(svc, _request(), _WINDOWS["whole-second"]) == expected
    assert _page_queries(client) == ["ipv6"]

    # Ingest invalidation clears ja4 dict cache but must preserve the learned IPv6 form.
    invalidate_service_cache(svc.service_id, scope="ingest")
    monkeypatch.setattr(
        sessions,
        "_build_ja4_dict_rollup_sql",
        lambda *_a, **_k: ("SELECT '' AS ja4, 0 AS has_ipv6, 0 AS ipv6_observed WHERE 0", {}),
    )
    client.calls.clear()
    assert _page(svc, _request(), _WINDOWS["whole-second"]) == expected
    assert _page_queries(client) == ["ipv6"]

    # Full cache invalidation clears the learned form.
    invalidate_service_cache(svc.service_id, scope="all")
    with pytest.raises(AssertionError, match="_session_ip_form_probe_sql"):
        _page(svc, _request(), _WINDOWS["whole-second"])
