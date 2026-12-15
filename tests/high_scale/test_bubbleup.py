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
