"""Classify Fastly ``fastly.info.state`` values from ``catalog_data/fastly_cache_states.json``.

The JSON spec is the single source of truth shared with the Cloud (TypeScript/Rust) editions.
``classify`` is the row-level classifier; the ``ch_*`` builders emit equivalent ClickHouse
predicates and ``VCL_ORIGIN_FETCHED_REGEX`` is the equivalent VCL regex literal.
"""

from __future__ import annotations

import json
import re
import string
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

from backend.core.sql_validator import SAFE_IDENT_RE, escape_sql_literal

SPEC_PATH = Path(__file__).resolve().parents[2] / "catalog_data" / "fastly_cache_states.json"

Outcome = Literal["hit", "miss", "pass", "synthetic", "error", "other"]
Origin = Literal["none", "fetched", "unknown"]

_WHITESPACE = " \t\n\v\f\r"
_CH_WHITESPACE = "' \\t\\n\\v\\f\\r'"
_ASCII_UPPER = str.maketrans(string.ascii_lowercase, string.ascii_uppercase)
_TOKEN_RE = re.compile(r"[A-Z][A-Z-]*")
_COLUMN_RE = re.compile(rf"{SAFE_IDENT_RE.pattern}(?:\['[A-Za-z0-9_]+'\])?")


@dataclass(frozen=True, slots=True)
class CacheState:
    outcome: Outcome
    origin: Origin
    clustered: bool = False
    collapsed: bool = False
    refreshed: bool = False


_FLAGS = ("clustered", "collapsed", "refreshed")


def _load_spec() -> dict[str, Any]:
    spec: dict[str, Any] = json.loads(SPEC_PATH.read_text(encoding="utf-8"))
    tokens = [*spec["suffixes"], *spec["base_states"], *(p.rstrip("-") for p in spec["base_prefixes"])]
    if bad := [t for t in tokens if not _TOKEN_RE.fullmatch(t)]:
        raise ValueError(f"fastly_cache_states.json has non-[A-Z-] tokens: {bad}")
    if sorted(spec["suffixes"].values()) != sorted(_FLAGS):
        raise ValueError(f"fastly_cache_states.json suffix flags must be exactly {_FLAGS}")
    if bad := [b for b in spec["base_states"] if any(b.endswith(f"-{s}") for s in spec["suffixes"])]:
        raise ValueError(f"fastly_cache_states.json base states end with a suffix: {bad}")
    entries = [*spec["base_states"].values(), *spec["base_prefixes"].values(), spec["unknown_state"]]
    if bad := [e for e in entries if e["outcome"] not in spec["outcomes"] or e["origin"] not in spec["origin_values"]]:
        raise ValueError(f"fastly_cache_states.json has undeclared outcome/origin values: {bad}")
    if spec["unknown_state"]["origin"] in ("none", "fetched") or any(
        p["origin"] in ("none", "fetched") for p in spec["base_prefixes"].values()
    ):
        raise ValueError("fastly_cache_states.json: unknown_state and base_prefixes must not have origin none/fetched")
    for name, ratio in spec["ratios"].items():
        if not set(ratio["numerator"]) <= set(ratio["denominator"]) <= set(spec["outcomes"]) or not ratio["numerator"]:
            raise ValueError(f"fastly_cache_states.json ratio {name!r} needs numerator <= denominator <= outcomes")
    return spec


_SPEC = _load_spec()
OUTCOMES: tuple[Outcome, ...] = tuple(_SPEC["outcomes"])
ORIGINS: tuple[Origin, ...] = tuple(_SPEC["origin_values"])
_SUFFIXES: dict[str, str] = dict(_SPEC["suffixes"])
_BASE_STATES: dict[str, tuple[Outcome, Origin]] = {
    k: (v["outcome"], v["origin"]) for k, v in _SPEC["base_states"].items()
}
_BASE_PREFIXES: dict[str, tuple[Outcome, Origin]] = {
    k: (v["outcome"], v["origin"]) for k, v in _SPEC["base_prefixes"].items()
}
_UNKNOWN: tuple[Outcome, Origin] = (_SPEC["unknown_state"]["outcome"], _SPEC["unknown_state"]["origin"])
RATIOS: dict[str, tuple[tuple[Outcome, ...], tuple[Outcome, ...]]] = {
    name: (tuple(r["numerator"]), tuple(r["denominator"])) for name, r in _SPEC["ratios"].items()
}
_REFRESH_SUFFIX = next(token for token, flag in _SUFFIXES.items() if flag == "refreshed")
_SUFFIX_ALT = "|".join(_SUFFIXES)
_SUFFIX_RUN = f"(?:-(?:{_SUFFIX_ALT}))"


def _base_lookup(base: str) -> tuple[Outcome, Origin]:
    if base in _BASE_STATES:
        return _BASE_STATES[base]
    for prefix, value in _BASE_PREFIXES.items():
        if base.startswith(prefix):
            return value
    return _UNKNOWN


@lru_cache(maxsize=4096)
def classify(state: str | None) -> CacheState:
    """Map a raw ``fastly.info.state`` to its outcome, origin involvement and suffix flags."""
    base = (state or "").strip(_WHITESPACE).translate(_ASCII_UPPER)
    flags: dict[str, bool] = dict.fromkeys(_FLAGS, False)
    stripped = True
    while stripped:
        stripped = False
        for token, flag in _SUFFIXES.items():
            if base.endswith(f"-{token}"):
                base = base[: -len(token) - 1]
                flags[flag] = stripped = True
    outcome, origin = _base_lookup(base)
    if flags["refreshed"] and origin == "none":
        origin = "fetched"
    return CacheState(outcome, origin, **flags)


def _base_regex(wanted: Callable[[Outcome, Origin], bool]) -> str | None:
    exact = [s for s, v in _BASE_STATES.items() if wanted(*v)]
    prefixes = [p for p, v in _BASE_PREFIXES.items() if wanted(*v)]
    parts = ([f"(?:{'|'.join(exact)})$"] if exact else []) + prefixes
    return f"^(?:{'|'.join(parts)})" if parts else None


def _check_column(column: str) -> str:
    if not _COLUMN_RE.fullmatch(column):
        raise ValueError(f"unsafe cache-state column expression: {column!r}")
    return column


def _ch_normalized(column: str) -> str:
    return f"upper(trim(BOTH {_CH_WHITESPACE} FROM ifNull({_check_column(column)}, '')))"


def ch_base_state(column: str) -> str:
    """ClickHouse expression for the normalized state with every trailing suffix stripped."""
    return f"replaceRegexpOne({_ch_normalized(column)}, '{escape_sql_literal(_SUFFIX_RUN)}+$', '')"


def _ch_match(subject: str, regex: str | None) -> str:
    return f"match({subject}, '{escape_sql_literal(regex)}')" if regex else "0"


def ch_outcome_in(column: str, *outcomes: Outcome) -> str:
    """ClickHouse predicate: the state's outcome is one of ``outcomes``."""
    wanted = set(outcomes)
    if not wanted or not wanted <= set(OUTCOMES):
        raise ValueError(f"unknown cache outcomes: {sorted(wanted - set(OUTCOMES)) or 'none given'}")
    base = ch_base_state(column)
    if _UNKNOWN[0] in wanted:
        return f"NOT {_ch_match(base, _base_regex(lambda outcome, _: outcome not in wanted))}"
    return _ch_match(base, _base_regex(lambda outcome, _: outcome in wanted))


def ch_origin_is(column: str, origin: Origin) -> str:
    """ClickHouse predicate: the state's origin involvement is ``origin``."""
    if origin not in ORIGINS:
        raise ValueError(f"unknown cache origin: {origin!r}")
    base = ch_base_state(column)
    refreshed = f"match({_ch_normalized(column)}, '-{_REFRESH_SUFFIX}{escape_sql_literal(_SUFFIX_RUN)}*$')"
    none_base = _ch_match(base, _base_regex(lambda _, o: o == "none"))
    if origin == "none":
        return f"({none_base} AND NOT {refreshed})"
    if origin == "fetched":
        return f"({_ch_match(base, _base_regex(lambda _, o: o == 'fetched'))} OR ({none_base} AND {refreshed}))"
    return f"NOT {_ch_match(base, _base_regex(lambda _, o: o != origin))}"


def _vcl_origin_fetched_regex() -> str:
    def alt(origin: Origin) -> str:
        return "|".join(s for s, v in _BASE_STATES.items() if v[1] == origin)

    return f"^(?:(?:{alt('fetched')}){_SUFFIX_RUN}*|(?:{alt('none')}){_SUFFIX_RUN}*-{_REFRESH_SUFFIX}{_SUFFIX_RUN}*)$"


VCL_ORIGIN_FETCHED_REGEX = _vcl_origin_fetched_regex()
"""Regex literal matching exactly the (canonical, uppercase) states whose origin is ``fetched``."""


def _ratio_terms(name: str) -> tuple[tuple[Outcome, ...], tuple[Outcome, ...]]:
    if name not in RATIOS:
        raise ValueError(f"unknown cache ratio: {name!r}")
    return RATIOS[name]


def ratio_value(numerator: float, denominator: float, *, scale: float = 1.0) -> float | None:
    """``numerator / denominator * scale``, or ``None`` when the denominator is 0."""
    return numerator * scale / denominator if denominator else None


def ratio(name: str, outcome_counts: Mapping[str, float], *, scale: float = 1.0) -> float | None:
    """Evaluate spec ratio ``name`` over request counts keyed by outcome."""
    numerator, denominator = _ratio_terms(name)
    return ratio_value(
        sum(outcome_counts.get(o, 0) for o in numerator),
        sum(outcome_counts.get(o, 0) for o in denominator),
        scale=scale,
    )


def ch_ratio_predicates(name: str, column: str) -> tuple[str, str]:
    """ClickHouse ``(numerator, denominator)`` row predicates for spec ratio ``name``."""
    numerator, denominator = _ratio_terms(name)
    return ch_outcome_in(column, *numerator), ch_outcome_in(column, *denominator)


def ch_ratio(name: str, column: str, *, scale: float = 1.0, where: str | None = None, weight: str | None = None) -> str:
    """ClickHouse aggregate for spec ratio ``name``; NULL when the denominator is 0.

    ``where`` and ``weight`` are trusted SQL fragments: an extra row filter and a per-row count column.
    """
    terms = []
    for predicate in ch_ratio_predicates(name, column):
        cond = f"{where} AND {predicate}" if where else predicate
        terms.append(f"sumIf({weight}, {cond})" if weight else f"countIf({cond})")
    return f"{terms[0]} * {float(scale)!r} / nullIf({terms[1]}, 0)"
