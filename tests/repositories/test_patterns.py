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
    # Check that checkout/fail is a distinct template
    assert ["api", "v1", "checkout", "fail"] in templates


def test_critical_denoise_semantic_rule():
    # If we have two templates: /api/v1/<*>/<*> and /api/v1/checkout/fail
    # A request to /api/v1/checkout/fail MUST match the specific one first.

    templates = [["api", "v1", "<*>", "<*>"], ["api", "v1", "checkout", "fail"]]

    # Sort by specificity (fewest wildcards, then highest static token count)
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

    from backend.repositories.patterns import PatternsRequest, get_patterns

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
