"""Single-pass fused projection builder for high-scale request batches."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from backend.core.cache_state import classify as classify_cache_state
from backend.high_scale._common import bucket as _bucket
from backend.high_scale._common import finite_float as _finite_float
from backend.high_scale._common import text as _text
from backend.high_scale.ingest_controller.service import (
    _accumulate_request_dimension_row,
    _finalize_request_dimension_counts,
    _init_request_dimension_state,
)
from backend.high_scale.network import (
    _UNSET as _NET_UNSET,
)
from backend.high_scale.network import (
    NetworkProjection,
    _accumulate_network_row,
    _finalize_network_projection,
    _NetworkAccumulator,
)
from backend.high_scale.origin import (
    OriginProjection,
    _accumulate_origin_row,
    _finalize_origin_projection,
    _OriginAccumulator,
)
from backend.high_scale.performance import (
    PerformanceProjection,
    _accumulate_performance_row,
    _Accumulator,
    _finalize_performance_projection,
    _WaterfallSums,
)
from backend.high_scale.performance import (
    _asn_text as _perf_asn_text,
)
from backend.high_scale.security import (
    SecurityProjection,
    _accumulate_security_row,
    _finalize_security_projection,
    _SecurityAccumulator,
)


@dataclass(frozen=True)
class RequestProjections:
    dimension_counts: tuple[dict[str, Any], ...]
    origin: OriginProjection
    performance: PerformanceProjection
    security: SecurityProjection
    network: NetworkProjection


def build_request_projections(rows: tuple[Mapping[str, Any], ...]) -> RequestProjections:
    """Compute all request-domain projections in a single pass using shared per-row accumulators."""
    dim_state = _init_request_dimension_state(len(rows))
    origin_summaries: dict[datetime, _OriginAccumulator] = defaultdict(_OriginAccumulator)
    origin_dimensions: dict[tuple[datetime, str, str], _OriginAccumulator] = defaultdict(_OriginAccumulator)
    perf_dimensions: dict[tuple[datetime, str, str], _Accumulator] = defaultdict(_Accumulator)
    perf_waterfalls: dict[datetime, _WaterfallSums] = defaultdict(_WaterfallSums)
    perf_scatter: list[tuple[int, int, dict[str, Any]]] = []
    sec_dimensions: dict[tuple[datetime, str, str], _SecurityAccumulator] = defaultdict(_SecurityAccumulator)
    net_dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator] = defaultdict(_NetworkAccumulator)

    for index, row in enumerate(rows):
        bkt = _bucket(row.get("timestamp"))
        if bkt is None:
            continue
        _accumulate_request_dimension_row(dim_state, row, bkt)
        url = _text(row.get("url"))
        pop = _text(row.get("pop"))
        cache_text = _text(row.get("cache"))
        cache_state = classify_cache_state(cache_text)
        no_origin = cache_state.origin == "none"
        ttfb = _finite_float(row.get("ttfb"))
        ottfb = _finite_float(row.get("ottfb"))
        ottlb = _finite_float(row.get("ottlb"))
        elapsed = _finite_float(row.get("elapsed"))
        raw_asn = row.get("asn")
        asn_is_simple = raw_asn is None or isinstance(raw_asn, (str, int, float, bool))
        perf_asn = _perf_asn_text(raw_asn)
        net_asn = perf_asn if asn_is_simple else _NET_UNSET
        ngwaf_bot = _text(row.get("_ngwaf_bot_name"))

        _accumulate_origin_row(
            origin_summaries,
            origin_dimensions,
            row,
            bkt,
            cache_outcome=cache_state.outcome,
            no_origin=no_origin,
            ttfb=ttfb,
            ottfb=ottfb,
            ottlb=ottlb,
            elapsed=elapsed,
            url=url,
            pop=pop,
        )
        _accumulate_performance_row(
            perf_dimensions,
            perf_waterfalls,
            perf_scatter,
            row,
            index,
            bkt,
            elapsed=elapsed,
            ttfb=ttfb,
            ottfb=ottfb,
            ottlb=ottlb,
            cache_text=cache_text,
            no_origin=no_origin,
            url=url,
            asn_text=perf_asn,
            ngwaf_bot=ngwaf_bot,
        )
        _accumulate_security_row(sec_dimensions, row, bkt, ngwaf_bot=ngwaf_bot)
        _accumulate_network_row(net_dimensions, row, bkt, ttfb=ttfb, asn_text=net_asn, pop=pop)

    return RequestProjections(
        dimension_counts=_finalize_request_dimension_counts(dim_state),
        origin=_finalize_origin_projection(origin_summaries, origin_dimensions),
        performance=_finalize_performance_projection(perf_dimensions, perf_waterfalls, perf_scatter),
        security=_finalize_security_projection(sec_dimensions),
        network=_finalize_network_projection(net_dimensions),
    )
