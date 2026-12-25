"""Pattern clustering ClickHouse query backed by Drain in ``backend.repositories.patterns``."""

from __future__ import annotations

from typing import Any

from backend.core.clickhouse.constants import request_facts_read_table
from backend.core.share_db import scrub_ip_text
from backend.high_scale._common import visible_fact_clauses
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.high_scale.insights.evaluator import _use_materialized_cf, _window
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf
from backend.repositories.patterns import (
    Drain,
    PatternCluster,
    PatternsRequest,
    PatternsResponse,
    matches_template,
    pre_mask_url,
)
from backend.utils.date_utils import to_utc_epoch_s


def get_patterns(
    service: HighScaleService,
    req: PatternsRequest,
    mask_ips: bool = False,
    *,
    clamp_start: str | None = None,
) -> PatternsResponse:
    window_hours = req.window_size_hrs
    baseline_hours = req.baseline_hours
    baseline_start, window_start, now = _window(window_hours, baseline_hours, clamp_start, req.clamp_end)

    scope = " AND ".join(
        [
            *visible_fact_clauses("request"),
            "event_timestamp >= {baseline_start:DateTime64(3)}",
            "event_timestamp < {window_end:DateTime64(3)}",
        ]
    )

    params: dict[str, Any] = {
        "service_id": service.service_id,
        "baseline_start": baseline_start,
        "window_start": window_start,
        "window_end": now,
    }

    query = f"""
        SELECT
            url,
            groupArraySample(20)(custom_fields['rid']) as sample_req_ids,
            groupArraySample(20)(toUnixTimestamp(event_timestamp)) as sample_timestamps,
            countIf(event_timestamp >= {{window_start:DateTime64(3)}}) as w_count,
            countIf(event_timestamp < {{window_start:DateTime64(3)}}) as b_count
        FROM {request_facts_read_table()}
        PREWHERE {scope}
        GROUP BY url
        ORDER BY count() DESC
        LIMIT 50000
    """

    use_cf = _use_materialized_cf(service.client)
    if use_cf:
        query = rewrite_materialized_cf(query, params, use_cf=use_cf)

    rows = service.client.execute(query, params)

    drain = Drain()
    row_tokens = []

    for row in rows:
        url = row["url"]
        tokens = pre_mask_url(url)
        row_tokens.append((row, tokens))
        drain.train(tokens)

    templates = [c["template"] for c in drain.clusters]
    templates.sort(key=lambda t: (sum(1 for x in t if x == "<*>"), -len(t)))

    cluster_stats = {}
    templates_by_len: dict[int, list[tuple[int, list[str]]]] = {}
    for i, t in enumerate(templates):
        tmpl_str = "/" + "/".join(t)
        if tmpl_str == "/":
            tmpl_str = "/"
        if mask_ips:
            tmpl_str = scrub_ip_text(tmpl_str)
        templates_by_len.setdefault(len(t), []).append((i, t))
        cluster_stats[i] = {
            "template_tokens": t,
            "template": tmpl_str,
            "count": 0,
            "wildcard_count": sum(1 for x in t if x == "<*>"),
            "b_count": 0,
            "sparkline": [0] * 24,
            "sample_urls": [],
            "sample_req_ids": [],
            "param_values_baseline": set(),
            "param_values_window": set(),
            "new_in_window": False,
        }

    total_window_count = 0
    window_start_ts = to_utc_epoch_s(window_start)
    window_end_ts = to_utc_epoch_s(now)
    bucket_size = max(1, (window_end_ts - window_start_ts) / 24)

    for row, tokens in row_tokens:
        w_count = int(row["w_count"])
        b_count = int(row["b_count"])

        match_idx = None
        for i, t in templates_by_len.get(len(tokens), ()):
            if matches_template(tokens, t):
                match_idx = i
                break

        if match_idx is not None:
            c = cluster_stats[match_idx]
            c["count"] += w_count
            c["b_count"] += b_count
            total_window_count += w_count

            for tok, tmpl_tok in zip(tokens, c["template_tokens"]):
                if tmpl_tok == "<*>":
                    if w_count > 0:
                        c["param_values_window"].add(tok)
                    if b_count > 0:
                        c["param_values_baseline"].add(tok)

            if w_count > 0:
                if len(c["sample_urls"]) < 5:
                    url = row["url"]
                    if mask_ips:
                        url = scrub_ip_text(url)
                    c["sample_urls"].append(url)

                req_ids = row.get("sample_req_ids", [])
                timestamps = row.get("sample_timestamps", [])

                for ts in timestamps:
                    if ts >= window_start_ts:
                        bucket = int((ts - window_start_ts) // bucket_size)
                        if 0 <= bucket < 24:
                            c["sparkline"][bucket] += 1

                for req_id in req_ids:
                    if len(c["sample_req_ids"]) < 5:
                        c["sample_req_ids"].append(req_id)

    clusters = []
    for c in cluster_stats.values():
        if c["count"] == 0:
            continue

        share = c["count"] / total_window_count if total_window_count > 0 else 0

        new_in_window = False
        if c["b_count"] == 0:
            new_in_window = True
        else:
            new_params = c["param_values_window"] - c["param_values_baseline"]
            if new_params:
                new_in_window = True

        clusters.append(
            PatternCluster(
                template=c["template"],
                count=c["count"],
                wildcard_count=c["wildcard_count"],
                new_in_window=new_in_window,
                share=share,
                sparkline=c["sparkline"],
                sample_urls=c["sample_urls"],
                sample_req_ids=c["sample_req_ids"],
            )
        )

    clusters.sort(key=lambda x: x.count, reverse=True)
    return PatternsResponse(clusters=clusters, capped=len(rows) >= 50000)
