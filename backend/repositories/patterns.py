"""Pattern clustering (Drain algorithm) and request/response models."""

from __future__ import annotations

import math
import re
from typing import Any
from urllib.parse import parse_qsl, urlparse

from pydantic import BaseModel, field_validator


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
