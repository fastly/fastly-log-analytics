import re

import pytest
from fastapi import HTTPException

from backend.high_scale.bubbleup import bubbleup
from backend.models.analytics.bubbleup import BubbleUpRequest

pytestmark = pytest.mark.no_postgres


class DummyClient:
    def __init__(self, *, tot_rows=None, dim_rows=None):
        self.calls = []
        self._tot_rows = [{"sel_total": 100, "base_total": 100}] if tot_rows is None else tot_rows
        self._dim_rows = (
            [
                {"dim": "status", "val": "200", "c_sel": 50, "c_base": 50},
                {"dim": "status", "val": "500", "c_sel": 50, "c_base": 0},
                {"dim": "pop", "val": "SJC", "c_sel": 10, "c_base": 90},
            ]
            if dim_rows is None
            else dim_rows
        )

    def execute(self, query, params):
        for name in re.findall(r"\{([a-zA-Z0-9_]+):[^}]+\}", query):
            if name not in params:
                raise KeyError(name)
        self.calls.append((query, dict(params)))
        if "sel_total" in query:
            return list(self._tot_rows)
        return list(self._dim_rows)


class DummyService:
    service_id = "test-svc"

    def __init__(self, client=None):
        self.client = client or DummyClient()


class DummySession:
    role = "admin"


class DummyContext:
    analyst_session = DummySession()


def _make_req(**overrides) -> BubbleUpRequest:
    base = {
        "start_time": "2026-12-01T01:00:00Z",
        "end_time": "2026-12-01T02:00:00Z",
        "baseline_start_time": "2026-12-01T00:00:00Z",
        "baseline_end_time": "2026-12-01T01:00:00Z",
        "dimensions": ["status", "pop"],
    }
    base.update(overrides)
    return BubbleUpRequest(**base)


def test_bubbleup():
    req = _make_req()
    svc = DummyService()
    ctx = DummyContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert svc.client.calls
    for _, call_params in svc.client.calls:
        assert call_params["service_id"] == svc.service_id
    array_join_queries = [q for q, _ in svc.client.calls if "ARRAY JOIN" in q]
    assert len(array_join_queries) == 1
    assert "pair.2 != ''" in array_join_queries[0]
    assert len(res.dimensions) == 2
    dims = {d.dimension: d for d in res.dimensions}
    assert "status" in dims
    assert "pop" in dims
    assert dims["status"].divergence == pytest.approx(0.25)
    assert len(dims["status"].values) == 2


class MaskedSession:
    role = "analyst_masked"


class MaskedContext:
    analyst_session = MaskedSession()


def test_bubbleup_blocks_explicit_pii_dims_for_no_pii_analyst():
    req = _make_req(dimensions=["status", "client_ip", "edge_sid"])
    svc = DummyService()
    ctx = MaskedContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    dims = {d.dimension for d in res.dimensions}
    assert "client_ip" not in dims
    assert "edge_sid" not in dims


def test_bubbleup_all_pii_dims_returns_empty_without_array_join():
    req = _make_req(dimensions=["client_ip", "edge_sid"])
    svc = DummyService()
    ctx = MaskedContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert res.dimensions == []
    assert svc.client.calls == []


def test_bubbleup_scores_disappearing_baseline_values():
    req = _make_req(dimensions=["pop"])
    svc = DummyService(
        DummyClient(
            tot_rows=[{"sel_total": 100, "base_total": 100}],
            dim_rows=[{"dim": "pop", "val": "SJC", "c_sel": 0, "c_base": 90}],
        )
    )
    ctx = DummyContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    dims = {d.dimension: d for d in res.dimensions}
    assert "pop" in dims
    pop = dims["pop"]
    assert pop.divergence == pytest.approx(0.45)
    assert len(pop.values) == 1
    val = pop.values[0]
    assert val.value == "SJC"
    assert val.sel_share == pytest.approx(0.0)
    assert val.base_share == pytest.approx(0.9)
    assert val.delta == pytest.approx(0.9)
    assert val.lift == pytest.approx(0.0)


def test_bubbleup_scrubs_and_merges_embedded_ips_when_masked():
    req = _make_req(dimensions=["url"])
    svc = DummyService(
        DummyClient(
            tot_rows=[{"sel_total": 100, "base_total": 100}],
            dim_rows=[
                {"dim": "url", "val": "/user/198.51.100.7/profile", "c_sel": 10, "c_base": 5},
                {"dim": "url", "val": "/user/198.51.100.99/profile", "c_sel": 15, "c_base": 5},
            ],
        )
    )
    ctx = MaskedContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    dims = {d.dimension: d for d in res.dimensions}
    assert "url" in dims
    url_dim = dims["url"]
    assert len(url_dim.values) == 1
    merged = url_dim.values[0]
    assert merged.value == "/user/198.51.100.xxx/profile"
    assert merged.sel_share == pytest.approx(0.25)
    assert merged.base_share == pytest.approx(0.10)
    assert merged.delta == pytest.approx(0.15)
    assert url_dim.divergence == pytest.approx(0.075)
    assert url_dim.unique_ratio == pytest.approx(0.01)


def test_bubbleup_skips_array_join_when_totals_are_zero():
    req = _make_req(dimensions=["status", "pop"])
    svc = DummyService(DummyClient(tot_rows=[{"sel_total": 0, "base_total": 0}], dim_rows=[]))
    ctx = DummyContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert res.dimensions == []
    assert len(svc.client.calls) == 1
    assert "sel_total" in svc.client.calls[0][0]
    assert "ARRAY JOIN" not in svc.client.calls[0][0]


@pytest.mark.parametrize("pii_key", ["client_ip", "edge_sid", "x_forwarded_for", "filter_ip", "xfilter_ip"])
def test_bubbleup_blocks_pii_filter_keys_when_masked(pii_key):
    req = _make_req(dimensions=["status"], filters={pii_key: {"mode": "include", "values": ["1.2.3.4"]}})
    svc = DummyService()
    ctx = MaskedContext()
    with pytest.raises(HTTPException) as exc_info:
        bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert exc_info.value.status_code == 403
    assert exc_info.value.detail["error"] == "pii_policy_violation"
    assert svc.client.calls == []


def test_bubbleup_blocks_pii_multi_bucket_filter_list_when_masked():
    req = _make_req(
        dimensions=["status"],
        filters={"client_ip": [{"mode": "include", "values": ["1.2.3.4"]}, {"mode": "exclude", "values": ["5.6.7.8"]}]},
    )
    svc = DummyService()
    ctx = MaskedContext()
    with pytest.raises(HTTPException) as exc_info:
        bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert exc_info.value.status_code == 403
    assert exc_info.value.detail["error"] == "pii_policy_violation"
    assert svc.client.calls == []


def test_bubbleup_allows_pii_filter_keys_for_admin():
    req = _make_req(dimensions=["status"], filters={"client_ip": {"mode": "include", "values": ["198.51.100.7"]}})
    svc = DummyService()
    ctx = DummyContext()
    res = bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert len(res.dimensions) == 2


def test_bubbleup_routes_unfiltered_non_pii_dims_to_rollups_chdb() -> None:
    import json
    from datetime import UTC, datetime, timedelta
    from pathlib import Path
    from types import SimpleNamespace
    from uuid import uuid4

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    chdb = pytest.importorskip("chdb.session")
    # Stay inside the 30-day ClickHouse table TTL regardless of the calendar date.
    day = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y-%m-%d")
    sql_root = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
    svc_id = "svc-bubbleup-chdb"
    bid = str(uuid4())
    with chdb.Session() as db:
        db.query("SET session_timezone='UTC'")
        for fname in ("publication_schema.sql", "request_schema.sql"):
            ddl = prepare_schema_sql((sql_root / fname).read_text("utf-8"), replicated=False)
            for stmt in ddl.split(";"):
                cleaned = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--")).strip()
                if cleaned and "CREATE MATERIALIZED VIEW" not in cleaned and "request_insight_hourly" not in cleaned:
                    db.query(cleaned)
        for tbl in ("request_aggregates", "request_aggregates_v2", "request_aggregates_1h_v2"):
            db.query(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
        db.query(
            "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0"
        )
        for dom in ("request", "request_aggregate"):
            db.query(
                "INSERT INTO high_scale_batch_publications VALUES "
                f"('{bid}', '{svc_id}', '{dom}', '1', 'dg', 1, 1, 1, 'visible', 1, now64(3))"
            )
        # 3 rows inside full minute 01:01 + 3 rows inside partial edge 01:00:30..01:01:00 = 6 (>= 5 threshold)
        fact_rows = []
        agg_counts: dict[tuple[str, str, str], int] = {}
        specs = [
            (f"{day} 00:30:10.000", "200", "HIT", "SJC", "/ok?a=1", "198.51.100.1", 6),
            (f"{day} 01:00:40.000", "500", "MISS", "EWR", "/boom?x=1", "198.51.100.2", 3),
            (f"{day} 01:01:10.000", "500", "MISS", "EWR", "/boom?x=2", "198.51.100.2", 3),
        ]
        ordinal = 0
        for ts_str, status, cache, pop, url, ip, count in specs:
            bkt = ts_str[:16] + ":00"
            for _ in range(count):
                ordinal += 1
                fact_rows.append(
                    json.dumps(
                        {
                            "service_id": svc_id,
                            "event_id": str(uuid4()),
                            "event_timestamp": ts_str,
                            "ingest_timestamp": ts_str,
                            "source_object_key": "k",
                            "source_object_version": "v",
                            "line_ordinal": ordinal,
                            "transform_version": "t",
                            "batch_id": bid,
                            "publication_state": "visible",
                            "country": "US",
                            "client_ip": ip,
                            "url": url,
                            "capture_v1": 0,
                            "custom_fields": {"status": status, "cache": cache, "pop": pop},
                        }
                    )
                )
            for dim, val in (("status", status), ("cache", cache), ("pop", pop), ("url", url)):
                agg_counts[(bkt, dim, val)] = agg_counts.get((bkt, dim, val), 0) + count
        db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(fact_rows))
        agg_vals = [
            f"('{svc_id}', toDateTime('{bkt}', 'UTC'), '{dim}', '{val}', {cnt}, '{bid}', 'visible')"
            for (bkt, dim, val), cnt in sorted(agg_counts.items())
        ]
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            + ", ".join(agg_vals)
        )

        class _ChdbReal:
            _http = SimpleNamespace(_transport=object())

            def __init__(self) -> None:
                self.calls: list[str] = []

            def execute(self, sql: str, params: dict | None = None) -> list[dict]:
                self.calls.append(sql)
                p = params or {}
                rendered = re.sub(
                    r"\{([a-zA-Z0-9_]+):[^}]+\}",
                    lambda m: (
                        f"toDateTime64('{p[m.group(1)].astimezone(UTC):%Y-%m-%d %H:%M:%S.%f}', 3, 'UTC')"
                        if isinstance(p[m.group(1)], datetime)
                        else f"'{str(p[m.group(1)]).replace(chr(39), chr(92) + chr(39))}'"
                    ),
                    sql,
                )
                return json.loads(str(db.query(rendered, "JSON")))["data"]

        real_client = _ChdbReal()
        svc_real = SimpleNamespace(service_id=svc_id, client=real_client)
        raw_client = _ChdbReal()
        svc_raw = SimpleNamespace(service_id=svc_id, client=raw_client)

        # Whole-minute unfiltered non-PII dims: zero request_facts scans.
        req_whole = _make_req(
            start_time=f"{day}T01:00:00Z",
            end_time=f"{day}T01:02:00Z",
            baseline_start_time=f"{day}T00:30:00Z",
            baseline_end_time=f"{day}T00:31:00Z",
            dimensions=["status", "cache", "pop", "url"],
        )
        res_whole = bubbleup(svc_real, req_whole, DummyContext(), req_whole.start_time, req_whole.end_time)
        assert any("FROM request_aggregates" in s for s in real_client.calls)
        assert not any("FROM request_facts" in s for s in real_client.calls)
        assert {d.dimension: {v.value: round(v.sel_share, 4) for v in d.values} for d in res_whole.dimensions} == {
            "status": {"500": 1.0, "200": 0.0},
            "cache": {"MISS": 1.0, "HIT": 0.0},
            "pop": {"EWR": 1.0, "SJC": 0.0},
            "url": {"/boom": 1.0, "/ok": 0.0},
        }

        # Partial edge stitches 3 (edge) + 3 (interior) = 6 >= 5 and keeps client_ip on request_facts.
        real_client.calls.clear()
        req_edge = _make_req(
            start_time=f"{day}T01:00:30Z",
            end_time=f"{day}T01:02:00Z",
            baseline_start_time=f"{day}T00:30:00Z",
            baseline_end_time=f"{day}T00:31:00Z",
            dimensions=["status", "url", "client_ip"],
        )
        res_edge = bubbleup(svc_real, req_edge, DummyContext(), req_edge.start_time, req_edge.end_time)
        dims_edge = {
            d.dimension: {v.value: (round(v.sel_share, 4), round(v.base_share, 4)) for v in d.values}
            for d in res_edge.dimensions
        }
        assert dims_edge["status"] == {"500": (1.0, 0.0), "200": (0.0, 1.0)}
        assert dims_edge["url"] == {"/boom": (1.0, 0.0), "/ok": (0.0, 1.0)}
        assert dims_edge["client_ip"] == {"198.51.100.2": (1.0, 0.0), "198.51.100.1": (0.0, 1.0)}
        assert any("FROM request_aggregates" in s for s in real_client.calls)
        assert any("FROM request_facts" in s for s in real_client.calls)

        # Filtered request stays strictly on request_facts.
        raw_client.calls.clear()
        req_flt = _make_req(
            start_time=f"{day}T01:00:00Z",
            end_time=f"{day}T01:02:00Z",
            baseline_start_time=f"{day}T00:30:00Z",
            baseline_end_time=f"{day}T00:31:00Z",
            dimensions=["status"],
            filters={"pop": {"mode": "include", "values": ["EWR"]}},
        )
        res_flt = bubbleup(svc_raw, req_flt, DummyContext(), req_flt.start_time, req_flt.end_time)
        assert not any("FROM request_aggregates" in s for s in raw_client.calls)
        assert any("FROM request_facts" in s for s in raw_client.calls)
        assert [d.dimension for d in res_flt.dimensions] == ["status"]
