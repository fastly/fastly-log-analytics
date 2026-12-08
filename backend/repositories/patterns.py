"""Pattern clustering (Drain algorithm) and database queries."""

from __future__ import annotations

import math
import re
from typing import Any
from urllib.parse import parse_qsl, urlparse

from pydantic import BaseModel, field_validator

from backend.core.share_db import scrub_ip_text
from backend.high_scale._common import visible_fact_clauses
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.high_scale.insights.evaluator import _use_materialized_cf, _window
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf
from backend.utils.date_utils import to_utc_epoch_s


class PatternsRequest(BaseModel):
    window_size_hrs: float
    baseline_hours: float
    clamp_end: str | None = None
    filters: dict[str, Any] | None = None

    @field_validator("window_size_hrs", "baseline_hours")
    @classmethod
    def _validate_finite_hours(cls, v: float) -> float:
        if not math.isfinite(v) or v <= 0 or v > 8760:
            raise ValueError("hours must be a finite number in (0, 8760]")
        return v


class PatternCluster(BaseModel):
    template: str
    count: int
    wildcard_count: int
    new_in_window: bool
    share: float
    sparkline: list[int]
    sample_urls: list[str]
    sample_req_ids: list[str]


class PatternsResponse(BaseModel):
    clusters: list[PatternCluster]
    capped: bool = False


IP_REGEX = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b|\b(?:[A-Fa-f0-9]{1,4}:){7}[A-Fa-f0-9]{1,4}\b")
UUID_REGEX = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
HEX_REGEX = re.compile(r"\b(?:[0-9a-fA-F]{10,}|[A-Za-z0-9_-]{20,})\b")
NUM_REGEX = re.compile(r"^\d+$")


def pre_mask_url(url: str) -> list[str]:
    """Applies regexes and returns a list of tokens."""
    try:
        parsed = urlparse(url)
        path = parsed.path
        qs = parsed.query
    except Exception:
        path = url
        qs = ""

    path = IP_REGEX.sub("<IP>", path)
    path = UUID_REGEX.sub("<UUID>", path)
    path = HEX_REGEX.sub("<HEX>", path)

    tokens = []
    segments = [s for s in path.split("/") if s]
    for seg in segments:
        if NUM_REGEX.fullmatch(seg):
            tokens.append("<NUM>")
        else:
            tokens.append(seg)

    if qs:
        params = parse_qsl(qs, keep_blank_values=True)
        for k, v in params:
            tokens.append(f"?{k}=<QS>")

    return tokens


class Node:
    def __init__(self):
        self.children = {}
        self.cluster = None


class Drain:
    def __init__(self, depth=4, sim_threshold=0.4, max_children=100):
        self.depth = depth
        self.sim_threshold = sim_threshold
        self.max_children = max_children
        self.root = Node()
        self.clusters = []

    def seq_dist(self, seq1: list[str], seq2: list[str]) -> float:
        if len(seq1) != len(seq2):
            return 0.0
        if not seq1:
            return 1.0
        simTokens = sum(1 for token1, token2 in zip(seq1, seq2) if token1 == token2)
        return float(simTokens) / len(seq1)

    def train(self, tokens: list[str]):
        seq_len = len(tokens)
        if seq_len not in self.root.children:
            self.root.children[seq_len] = Node()

        parent = self.root.children[seq_len]

        for i in range(min(self.depth - 2, seq_len)):
            token = tokens[i]
            if token not in parent.children:
                if len(parent.children) >= self.max_children:
                    token = "<*>"
                    if token not in parent.children:
                        parent.children[token] = Node()
                else:
                    parent.children[token] = Node()
            parent = parent.children[token]

        match_cluster = None
        max_sim = -1.0

        if parent.cluster is None:
            parent.cluster = []

        for cluster in parent.cluster:
            sim = self.seq_dist(cluster["template"], tokens)
            if sim >= self.sim_threshold and sim > max_sim:
                max_sim = sim
                match_cluster = cluster

        if match_cluster is None:
            new_cluster = {"template": list(tokens), "id": len(self.clusters)}
            parent.cluster.append(new_cluster)
            self.clusters.append(new_cluster)
            match_cluster = new_cluster
        else:
            for i in range(seq_len):
                if match_cluster["template"][i] != tokens[i]:
                    match_cluster["template"][i] = "<*>"


def matches_template(tokens: list[str], template: list[str]) -> bool:
    if len(tokens) != len(template):
        return False
    for t, tmpl in zip(tokens, template):
        if tmpl != "<*>" and t != tmpl:
            return False
    return True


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
        FROM request_facts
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
