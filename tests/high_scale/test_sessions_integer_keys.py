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
    sessions._ja4_dict_cache.clear()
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
        assert "pair_grouped AS (" in sql
        assert "arraySort(" in sql
        assert "v4_gap_buckets" not in sql
        assert "fromUnixTimestamp64Milli(toInt64(min(b_min_ms))" not in sql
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
    assert "pair_grouped AS (" in short_calls[0][0]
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


def test_rollup_sess_fence_rewritten_and_uniform_weight_drops_batch_id_chdb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    t_end = t0 + timedelta(hours=2)

    class _RecordingRewriteClient:
        def __init__(self, inner: _ChdbClient) -> None:
            self._inner = inner
            self.rewrite_inputs: list[tuple[str, dict[str, Any]]] = []
            self.calls: list[str] = []

        def rewrite_publication_fence(self, sql: str, params: dict[str, Any] | None = None) -> str:
            self.rewrite_inputs.append((sql, dict(params or {})))
            if "domain='session_gap_buckets'" in sql:
                return "(1 = 1 /* rewritten_sess_fence */)"
            return sql

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            del settings
            self.calls.append(sql)
            return self._inner.execute(sql, params)

    for mode in ("weighted", "unweighted", "mixed"):
        with _isolated_chdb() as (db, _):
            _setup_tables(db)
            base_svc, raw_client = _make_service(db)
            sid = f"{_SERVICE_ID}-wm-{mode}"
            if mode == "weighted":
                b1 = _seed_batch(
                    db,
                    sid,
                    "w1",
                    [
                        {"ts": t0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j"},
                        {"ts": t0 + timedelta(minutes=10), "client_ip": "198.51.100.1", "ja4": "j"},
                    ],
                )
                b2 = _seed_batch(
                    db,
                    sid,
                    "w2",
                    [{"ts": t0 + timedelta(minutes=12), "client_ip": "198.51.100.1", "ja4": "j"}],
                )
                db.query(
                    "ALTER TABLE request_facts UPDATE custom_fields = mapUpdate(custom_fields, map('sample_prob', '0.5')) "
                    f"WHERE batch_id = toUUID('{b1['request']}') SETTINGS mutations_sync = 2"
                )
                db.query(
                    "ALTER TABLE request_facts UPDATE custom_fields = mapUpdate(custom_fields, map('sample_prob', '0.25')) "
                    f"WHERE batch_id = toUUID('{b2['request']}') SETTINGS mutations_sync = 2"
                )
                db.query(
                    "ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 4.0 "
                    f"WHERE batch_id = toUUID('{b1['session_gap_buckets']}') SETTINGS mutations_sync = 2"
                )
                db.query(
                    "ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 4.0 "
                    f"WHERE batch_id = toUUID('{b2['session_gap_buckets']}') SETTINGS mutations_sync = 2"
                )
            elif mode == "unweighted":
                _seed_batch(
                    db,
                    sid,
                    "u1",
                    [{"ts": t0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j"}],
                )
                _seed_batch(
                    db,
                    sid,
                    "u2",
                    [{"ts": t0 + timedelta(minutes=12), "client_ip": "198.51.100.1", "ja4": "j"}],
                )
                db.query("ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 0 WHERE 1 SETTINGS mutations_sync = 2")
            else:
                m1 = _seed_batch(
                    db,
                    sid,
                    "m1",
                    [{"ts": t0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j"}],
                )
                m2 = _seed_batch(
                    db,
                    sid,
                    "m2",
                    [{"ts": t0 + timedelta(minutes=12), "client_ip": "198.51.100.1", "ja4": "j"}],
                )
                db.query(
                    "ALTER TABLE request_facts UPDATE custom_fields = mapUpdate(custom_fields, map('sample_prob', '0.5')) "
                    f"WHERE batch_id = toUUID('{m2['request']}') SETTINGS mutations_sync = 2"
                )
                db.query(
                    "ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 0.0 "
                    f"WHERE batch_id = toUUID('{m1['session_gap_buckets']}') SETTINGS mutations_sync = 2"
                )
                db.query(
                    "ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 2.0 "
                    f"WHERE batch_id = toUUID('{m2['session_gap_buckets']}') SETTINGS mutations_sync = 2"
                )

            rc = _RecordingRewriteClient(raw_client)
            svc = replace(
                base_svc,
                service_id=sid,
                client=rc,
                request_watermark=replace(base_svc.request_watermark, service_id=sid),
            )
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
            monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
            monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
            sessions._session_ip_form_cache.clear()
            sessions._session_rollup_coverage_cache.clear()
            sessions._session_rollup_visibility_cache.clear()
            sessions._ja4_dict_cache.clear()

            expected = _general(svc, _request("req_count"), (t0, t_end))
            rc.calls.clear()
            rc.rewrite_inputs.clear()
            got = _page(svc, _request("req_count"), (t0, t_end))
            assert got == expected, f"parity mismatch for mode={mode}"
            assert got["sessions"][0]["req_count"] == {"weighted": 8, "unweighted": 2, "mixed": 3}[mode]
            assert any("domain='session_gap_buckets'" in s for s, _ in rc.rewrite_inputs)
            page_sql = next(s for s in rc.calls if "/* sessions:page */" in s)
            assert "/* rewritten_sess_fence */" in page_sql
            if mode == "weighted":
                assert "sum(w_b_reqs) AS b_reqs" in page_sql
                assert "GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id" not in page_sql
            elif mode == "unweighted":
                assert "toFloat64(sum(b_reqs)) AS b_reqs" in page_sql
                assert "GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id" not in page_sql
            else:
                assert "GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id" in page_sql

            rc.calls.clear()
            got_ss = _page(svc, _request("session_start"), (t0, t_end))
            assert got_ss["sessions"][0]["req_count"] == {"weighted": 8, "unweighted": 2, "mixed": 3}[mode]
            ss_sql = next(s for s in rc.calls if "/* sessions:page */" in s)
            assert "b_reqs" not in ss_sql
            assert "w_b_reqs" not in ss_sql
            assert "GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id" not in ss_sql
            assert any("/* sessions:page_reqs */" in s for s in rc.calls)


@pytest.mark.parametrize("analyzer", [0, 1])
def test_two_bucket_sessions_scalar_path_matches_general_chdb(monkeypatch: pytest.MonkeyPatch, analyzer: int) -> None:
    from dataclasses import replace

    t0 = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    t_end = t0 + timedelta(hours=1)
    with _isolated_chdb() as (db, _):
        _setup_tables(db)
        db.query(f"SET enable_analyzer = {analyzer}")
        base_svc, raw_client = _make_service(db)
        sid = f"{_SERVICE_ID}-2b-{analyzer}"
        events = [
            # Exact 1800s whole-second gap (00:00:59.900 -> 00:30:59.100): must stay merged.
            {
                "ts": t0 + timedelta(seconds=59, milliseconds=900),
                "client_ip": "198.51.100.10",
                "ja4": "g",
                "whole_second": True,
            },
            {
                "ts": t0 + timedelta(minutes=30, seconds=59, milliseconds=100),
                "client_ip": "198.51.100.10",
                "ja4": "g",
                "whole_second": True,
            },
            # 1801s whole-second gap (00:00:59.900 -> 00:31:00.000): must split into sid 1 and 2.
            {
                "ts": t0 + timedelta(seconds=59, milliseconds=900),
                "client_ip": "198.51.100.11",
                "ja4": "g",
                "whole_second": True,
            },
            {
                "ts": t0 + timedelta(minutes=31, seconds=0, milliseconds=0),
                "client_ip": "198.51.100.11",
                "ja4": "g",
                "whole_second": True,
            },
            # Multiple rows in bucket 0 merging into one bucket-0 aggregate + IPv6 + blank IP + bucket-1-only.
            {"ts": t0 + timedelta(minutes=2), "client_ip": "2001:db8::9", "ja4": "v6", "whole_second": True},
            {"ts": t0 + timedelta(minutes=10), "client_ip": "2001:db8::9", "ja4": "v6", "whole_second": True},
            {"ts": t0 + timedelta(minutes=35), "client_ip": "2001:db8::9", "ja4": "v6", "whole_second": True},
            {"ts": t0 + timedelta(minutes=5), "client_ip": "", "ja4": "b0", "whole_second": True},
            {"ts": t0 + timedelta(minutes=45), "client_ip": "198.51.100.12", "ja4": "b1", "whole_second": True},
        ]
        _seed_batch(db, sid, "b2a", events[:5])
        _seed_batch(db, sid, "b2b", events[5:])
        svc = replace(
            base_svc,
            service_id=sid,
            client=raw_client,
            request_watermark=replace(base_svc.request_watermark, service_id=sid),
        )
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        sessions._session_ip_form_cache.clear()
        sessions._session_rollup_coverage_cache.clear()
        sessions._session_rollup_visibility_cache.clear()
        sessions._ja4_dict_cache.clear()

        for sort_by in ("session_start", "session_end"):
            for sort_dir in ("asc", "desc"):
                req = _request(sort_by, sort_dir, 1, 50)
                expected = _general(svc, req, (t0, t_end))
                raw_client.calls.clear()
                got = _page(svc, req, (t0, t_end))
                assert got == expected, (analyzer, sort_by, sort_dir)
                page_sql = next(s for s in raw_client.calls if "/* sessions:page */" in s)
                assert "pair_2b AS (" in page_sql
                cte_sql = page_sql.split("pair_2b AS (", 1)[1]
                assert "groupArray(" not in cte_sql
                assert "arraySort(" not in cte_sql
                assert "arrayFilter(" not in cte_sql
                assert "ARRAY JOIN" not in cte_sql
        merged = [r for r in got["sessions"] if r["ip"] == "198.51.100.10"]
        split = [r for r in got["sessions"] if r["ip"] == "198.51.100.11"]
        assert len(merged) == 1 and merged[0]["req_count"] == 2
        assert len(split) == 2 and all(r["req_count"] == 1 for r in split)


@pytest.mark.parametrize("analyzer", [0, 1])
def test_r81_two_bucket_settled_suffix_and_merge_parity_chdb(monkeypatch: pytest.MonkeyPatch, analyzer: int) -> None:
    from dataclasses import replace

    from backend.high_scale import session_settled_rollup
    from tests.high_scale import test_r14_sessions_suffix_and_joins as r14

    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    b1 = b0 + timedelta(minutes=30)
    b2 = b1 + timedelta(minutes=30)

    class _SettingsRecordingClient:
        def __init__(self, inner: r14._ChdbClient) -> None:
            self._inner = inner
            self.calls: list[tuple[str, dict[str, str] | None]] = []

        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            self.calls.append((sql, dict(settings) if settings is not None else None))
            return self._inner.execute(sql, params, settings=settings)

    with r14._isolated_chdb() as (db, _):
        db.query(f"SET enable_analyzer = {analyzer}")
        sid = f"{_SERVICE_ID}-r81-2b-{analyzer}"
        events = [
            # Exact 1800s gap across boundary: stays merged (starts in b0, ends in b1).
            {
                "ts": b0 + timedelta(minutes=29, seconds=59, milliseconds=900),
                "client_ip": "198.51.100.1",
                "ja4": "j1800",
                "whole_second": True,
            },
            {
                "ts": b1 + timedelta(minutes=29, seconds=59, milliseconds=100),
                "client_ip": "198.51.100.1",
                "ja4": "j1800",
                "whole_second": True,
            },
            # 1801s gap across boundary: splits into two sessions.
            {
                "ts": b0 + timedelta(minutes=29, seconds=58, milliseconds=900),
                "client_ip": "198.51.100.2",
                "ja4": "j1801",
                "whole_second": True,
            },
            {
                "ts": b1 + timedelta(minutes=29, seconds=59, milliseconds=0),
                "client_ip": "198.51.100.2",
                "ja4": "j1801",
                "whole_second": True,
            },
            # Blank IP (has_ip=0), empty ja4, IPv6, and tied b1 timestamps.
            {"ts": b0 + timedelta(minutes=5), "client_ip": "", "ja4": "", "whole_second": True},
            {"ts": b1 + timedelta(minutes=20), "client_ip": "", "ja4": "", "whole_second": True},
            {"ts": b1 + timedelta(minutes=20), "client_ip": "198.51.100.3", "ja4": "tie", "whole_second": True},
            {"ts": b1 + timedelta(minutes=20), "client_ip": "2001:db8::1", "ja4": "tie", "whole_second": True},
            {"ts": b1 + timedelta(minutes=22), "client_ip": "198.51.100.4", "ja4": "b1a", "whole_second": True},
            {"ts": b1 + timedelta(minutes=25), "client_ip": "198.51.100.5", "ja4": "b1b", "whole_second": True},
            {"ts": b1 + timedelta(minutes=26), "client_ip": "198.51.100.6", "ja4": "b1c", "whole_second": True},
            {"ts": b0 + timedelta(minutes=2), "client_ip": "198.51.100.7", "ja4": "b0only", "whole_second": True},
            # Extra row in b1 with sample_prob=0.5 to verify weighted req_count.
            {"ts": b1 + timedelta(minutes=27), "client_ip": "198.51.100.8", "ja4": "wt", "whole_second": True},
            # Also a b1 row with quote in ja4 to verify escaping in b0 PK probe.
            {"ts": b1 + timedelta(minutes=28), "client_ip": "198.51.100.9", "ja4": "it's", "whole_second": True},
        ]
        seeded = _seed_batch(db, sid, "r81-2b", events)
        db.query(
            "ALTER TABLE request_facts_v2 UPDATE `_cf_sample_prob` = 0.5 "
            f"WHERE client_ip = toIPv6('::ffff:198.51.100.8') AND batch_id = toUUID('{seeded['request']}') "
            "SETTINGS mutations_sync = 2"
        )
        db.query(
            "ALTER TABLE session_gap_buckets UPDATE w_b_reqs = 2.0 "
            f"WHERE client_ip = toIPv6('::ffff:198.51.100.8') AND batch_id = toUUID('{seeded['session_gap_buckets']}') "
            "SETTINGS mutations_sync = 2"
        )
        base_svc, raw_client = r14._make_service(db, sid)
        rc = _SettingsRecordingClient(raw_client)
        svc = replace(base_svc, client=rc)  # type: ignore[arg-type]
        for b in (b0, b1):
            res = session_settled_rollup.compact_settled_session_bucket(raw_client, sid, b, now=now)
            assert res.status == "compacted"

        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")

        def _clear() -> None:
            sessions._sessions_memo.cache.clear()
            sessions._ja4_dict_cache.clear()
            sessions._session_ip_form_cache.clear()
            sessions._session_rollup_coverage_cache.clear()
            sessions._session_rollup_visibility_cache.clear()
            sessions._settled_w_reqs_cache.clear()

        # Item 3: 2-bucket settled suffix shortcut for session_start DESC and session_end DESC.
        for sort_by, page, limit in (
            ("session_end", 1, 5),
            ("session_end", 2, 4),
            ("session_start", 1, 5),
            ("session_start", 2, 3),
        ):
            req = SessionsRequest(sort_by=sort_by, sort_dir="desc", page=page, limit=limit)
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
            _clear()
            expected = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())

            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
            _clear()
            rc.calls.clear()
            actual = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())
            assert actual == expected, (analyzer, sort_by, page, limit)
            assert any("/* sessions:two_bucket_suffix */" in q for q, _ in rc.calls), (sort_by, page, limit)
            assert not any("/* sessions:boundary_totals */" in q for q, _ in rc.calls)

        # Item 3 fallback when need exceeds non-continuing b1 rows.
        req_all = SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear()
        expected_all = sessions.sessions_endpoint(svc, req_all, b0.isoformat(), b2.isoformat())
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear()
        rc.calls.clear()
        actual_all = sessions.sessions_endpoint(svc, req_all, b0.isoformat(), b2.isoformat())
        assert actual_all == expected_all
        page_q, page_st = next((q, st) for q, st in rc.calls if "/* sessions:page */" in q)
        assert page_st == {"join_algorithm": "full_sorting_merge"}
        assert "transform(ja4," not in page_q
        assert "b_reqs" not in page_q
        assert "w_b_reqs" not in page_q
        assert any("/* sessions:page_reqs */" in q for q, _ in rc.calls)

        # Item 4 + Item 2: full_sorting_merge across req_count and asc sorts.
        for sort_by, sort_dir in (
            ("req_count", "desc"),
            ("req_count", "asc"),
            ("session_start", "asc"),
            ("session_end", "asc"),
        ):
            req = SessionsRequest(sort_by=sort_by, sort_dir=sort_dir, page=1, limit=50)
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
            _clear()
            expected = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())

            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
            _clear()
            rc.calls.clear()
            actual = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())
            assert actual == expected, (analyzer, sort_by, sort_dir)
            page_q, page_st = next((q, st) for q, st in rc.calls if "/* sessions:page */" in q)
            assert page_st == {"join_algorithm": "full_sorting_merge"}
            assert "transform(ja4," not in page_q
            assert "count() OVER ()" not in page_q
            assert not any("/* sessions:boundary_totals */" in q for q, _ in rc.calls)
            if sort_by == "req_count":
                # Settled v2 digest guarantees w_b_reqs is already resolved; b_reqs must not be read.
                assert "w_b_reqs AS b_reqs" in page_q
                assert "toFloat64(b_reqs)" not in page_q
            else:
                assert "b_reqs" not in page_q
                assert "w_b_reqs" not in page_q
                assert any("/* sessions:page_reqs */" in q for q, _ in rc.calls)

        # Item 2 legacy v1 marker safety: source_digest='sha256:...' and source_w_requests=0 keeps b_reqs fallback.
        req_rc = SessionsRequest(sort_by="req_count", sort_dir="desc", page=1, limit=50)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear()
        expected_rc = sessions.sessions_endpoint(svc, req_rc, b0.isoformat(), b2.isoformat())
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        orig_read_settled = sessions.read_settled_session_buckets

        def _legacy_markers(*a: Any, **kw: Any) -> dict[int, Any]:
            found = orig_read_settled(*a, **kw)
            return {
                k: replace(v, source_digest="sha256:legacy", source_w_requests=0.0) if v.source_requests > 0 else v
                for k, v in found.items()
            }

        monkeypatch.setattr(sessions, "read_settled_session_buckets", _legacy_markers)
        _clear()
        rc.calls.clear()
        got_legacy = sessions.sessions_endpoint(svc, req_rc, b0.isoformat(), b2.isoformat())
        page_q_legacy, _ = next((q, st) for q, st in rc.calls if "/* sessions:page */" in q)
        assert "if(w_b_reqs > 0, w_b_reqs, toFloat64(b_reqs)) AS b_reqs" in page_q_legacy
        assert got_legacy == expected_rc

        # Item 1 + Item 3 guard when joins_only_exact is False (missing join row on b1):
        # full_sorting_merge keeps count() OVER () and never launches boundary_totals or two_bucket_suffix.
        monkeypatch.setattr(sessions, "read_settled_session_buckets", orig_read_settled)
        monkeypatch.setattr(
            sessions,
            "read_settled_session_bucket_joins",
            lambda c, s, st, en: {
                k: v
                for k, v in (session_settled_rollup.read_settled_session_bucket_joins(c, s, st, en) or {}).items()
                if k[0] == int(b0.timestamp())
            },
        )
        _clear()
        rc.calls.clear()
        got_no_join = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_end", sort_dir="desc", page=1, limit=5),
            b0.isoformat(),
            b2.isoformat(),
        )
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear()
        exp_no_join = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_end", sort_dir="desc", page=1, limit=5),
            b0.isoformat(),
            b2.isoformat(),
        )
        assert got_no_join == exp_no_join
        assert not any("/* sessions:two_bucket_suffix */" in q for q, _ in rc.calls)
        assert not any("/* sessions:boundary_totals */" in q for q, _ in rc.calls)
        page_q_nj, page_st_nj = next((q, st) for q, st in rc.calls if "/* sessions:page */" in q)
        assert page_st_nj == {"join_algorithm": "full_sorting_merge"}
        assert "count() OVER ()" in page_q_nj

        merge_sql = sessions._build_two_settled_buckets_merge_sql(
            (int(b0.timestamp()), 1),
            (int(b1.timestamp()), 2),
            sort_by="req_count",
            sort_dir="desc",
            flag_ja4=True,
            settled_w_ready=True,
            include_total_window=True,
            omit_reqs=False,
        )
        assert "max(toUInt8(ja4 != '')) OVER () AS any_ja4" in merge_sql
        assert "w_b_reqs AS b_reqs" in merge_sql


def test_r81_two_bucket_session_start_multi_batch_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import session_settled_rollup
    from tests.high_scale import test_r14_sessions_suffix_and_joins as r14

    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    b1 = b0 + timedelta(minutes=30)
    b2 = b1 + timedelta(minutes=30)
    with r14._isolated_chdb() as (db, _):
        sid = f"{_SERVICE_ID}-r81-mb"
        events: list[dict[str, Any]] = []
        # 102 continuing keys at newer timestamps in b1 (gap <= 1800s from b0) + 2 non-continuing keys older in b1.
        for i in range(102):
            ip = f"198.51.100.{i + 1}"
            events.append({"ts": b0 + timedelta(minutes=25), "client_ip": ip, "ja4": "c", "whole_second": True})
            events.append({"ts": b1 + timedelta(minutes=20), "client_ip": ip, "ja4": "c", "whole_second": True})
        events.append(
            {"ts": b1 + timedelta(minutes=1), "client_ip": "203.0.113.10", "ja4": "nc1", "whole_second": True}
        )
        events.append(
            {"ts": b1 + timedelta(minutes=2), "client_ip": "203.0.113.11", "ja4": "nc2", "whole_second": True}
        )
        _seed_batch(db, sid, "r81-mb", events)
        svc, raw_client = r14._make_service(db, sid)
        for b in (b0, b1):
            assert (
                session_settled_rollup.compact_settled_session_bucket(raw_client, sid, b, now=now).status == "compacted"
            )

        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        req = SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=2)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        sessions._sessions_memo.cache.clear()
        expected = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())

        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        sessions._sessions_memo.cache.clear()
        sessions._ja4_dict_cache.clear()
        sessions._session_ip_form_cache.clear()
        sessions._session_rollup_coverage_cache.clear()
        sessions._session_rollup_visibility_cache.clear()
        sessions._settled_w_reqs_cache.clear()
        raw_client.calls.clear()
        actual = sessions.sessions_endpoint(svc, req, b0.isoformat(), b2.isoformat())
        assert actual == expected
        assert [r["ip"] for r in actual["sessions"]] == ["203.0.113.11", "203.0.113.10"]
        assert sum("/* sessions:two_bucket_suffix */" in q for q in raw_client.calls) == 2
        assert not any("/* sessions:page */" in q for q in raw_client.calls)
        assert not any("/* sessions:boundary_totals */" in q for q in raw_client.calls)
