"""Single-pass fused projection builder for high-scale request batches."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from backend.core.cache_state import _ASCII_UPPER, _WHITESPACE
from backend.core.cache_state import classify as classify_cache_state
from backend.core.clickhouse.constants import assets_rollup_write_enabled
from backend.high_scale._common import bucket as _bucket
from backend.high_scale._common import finite_float as _finite_float
from backend.high_scale._common import text as _text
from backend.high_scale.capture import ALL_CAPTURED, capture_mask, captured_sources
from backend.high_scale.ingest_controller.service import (
    _ASSET_TYPE_BY_EXT,
    _COMPRESSED_ENCODINGS,
    _COMPRESSIBLE_EXT_SET,
    ASSETS_ROLLUP_SEMANTIC_VERSION,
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

_TTL_CAPTURE_MASK = capture_mask("ttl")
_ENC_CAPTURE_MASK = capture_mask("resp_header_content_encoding")
_CH_INT_RE = re.compile(r"[+-]?[0-9]+")


@dataclass(frozen=True)
class AssetsProjection:
    dimension_rows: tuple[dict[str, Any], ...] = ()
    hotspot_rows: tuple[dict[str, Any], ...] = ()


@dataclass(slots=True)
class _AssetsDimAccumulator:
    requests: int = 0
    bytes: int = 0
    missing_ttl: int = 0
    missing_encoding: int = 0
    capture_v1: int = ALL_CAPTURED


@dataclass(slots=True)
class _AssetsHotspotAccumulator:
    requests: int = 0
    bytes: int = 0
    ttl_sum: float = 0.0
    ttl_count: int = 0


def _ch_field_text(row: Mapping[str, Any], key: str) -> str:
    val = row.get(key)
    if val is None and isinstance(nested := row.get("custom_fields"), Mapping):
        val = nested.get(key)
    if val is None:
        return ""
    if isinstance(val, (str, int, float, bool)):
        return val if type(val) is str else str(val)
    return ""


def _ch_int_or_zero(text_val: str, *, lo: int, hi: int) -> int:
    if not _CH_INT_RE.fullmatch(text_val):
        return 0
    parsed = int(text_val)
    return parsed if lo <= parsed <= hi else 0


def _ch_float_or_none(text_val: str) -> float | None:
    if not text_val or "_" in text_val:
        return None
    try:
        parsed = float(text_val)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _accumulate_assets_row(
    dims: dict[tuple[datetime, str, str, str, int, int], _AssetsDimAccumulator],
    hotspots: dict[tuple[datetime, str, str, int, str], _AssetsHotspotAccumulator],
    row: Mapping[str, Any],
    bkt: datetime,
) -> None:
    raw_url = row.get("url")
    if not isinstance(raw_url, str) or not raw_url:
        return
    path = raw_url.split("?", 1)[0].split("#", 1)[0]
    fname = path.rsplit("/", 1)[-1]
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    asset_type = _ASSET_TYPE_BY_EXT.get(ext, "API/Dynamic")
    cache_trimmed = _ch_field_text(row, "cache").strip(_WHITESPACE)
    cache_status = cache_trimmed.translate(_ASCII_UPPER) if cache_trimmed else "UNKNOWN"
    enc_raw = _ch_field_text(row, "resp_header_content_encoding") or _ch_field_text(row, "content_encoding")
    enc_lower = enc_raw.lower()
    is_compressed = 1 if enc_lower in _COMPRESSED_ENCODINGS else 0
    is_compressible = 1 if ext in _COMPRESSIBLE_EXT_SET else 0
    if "br" in enc_lower:
        enc_norm = "br"
    elif "gzip" in enc_lower:
        enc_norm = "gzip"
    elif "zstd" in enc_lower:
        enc_norm = "zstd"
    elif enc_raw:
        enc_norm = enc_raw
    else:
        enc_norm = "uncompressed"

    captured = captured_sources(row)
    resp_bytes = max(0, _ch_int_or_zero(_ch_field_text(row, "resp_bytes"), lo=-(2**63), hi=2**63 - 1))
    dim_acc = dims[(bkt, asset_type, cache_status, enc_norm, is_compressed, is_compressible)]
    dim_acc.requests += 1
    dim_acc.bytes += resp_bytes
    dim_acc.missing_ttl += 0 if (captured & _TTL_CAPTURE_MASK) else 1
    dim_acc.missing_encoding += 0 if (captured & _ENC_CAPTURE_MASK) else 1
    dim_acc.capture_v1 &= captured

    status_text = _ch_field_text(row, "status")
    status_code = _ch_int_or_zero(status_text, lo=-(2**31), hi=2**31 - 1) if status_text else 200
    if is_compressible == 1 and is_compressed == 0 and status_code not in (304, 204):
        large_acc = hotspots[(bkt, "large", raw_url, status_code, asset_type)]
        large_acc.requests += 1
        large_acc.bytes += resp_bytes
    if classify_cache_state(cache_status).outcome == "miss" and asset_type != "API/Dynamic":
        ttl_acc = hotspots[(bkt, "low_ttl", raw_url, 0, asset_type)]
        ttl_acc.requests += 1
        ttl_val = _ch_float_or_none(_ch_field_text(row, "ttl"))
        if ttl_val is not None:
            ttl_acc.ttl_sum += ttl_val
            ttl_acc.ttl_count += 1


def _finalize_assets_projection(
    dims: dict[tuple[datetime, str, str, str, int, int], _AssetsDimAccumulator],
    hotspots: dict[tuple[datetime, str, str, int, str], _AssetsHotspotAccumulator],
    seen_buckets: set[datetime] | None = None,
) -> AssetsProjection:
    missing_buckets = seen_buckets - {k[0] for k in dims} if seen_buckets else set()
    if missing_buckets:
        # Emit zero-request coverage sentinels for minutes where all rows had empty URLs.
        entries = sorted(
            (*dims.items(), *(((bkt, "", "", "", 0, 0), _AssetsDimAccumulator()) for bkt in missing_buckets))
        )
    else:
        entries = sorted(dims.items())
    return AssetsProjection(
        dimension_rows=tuple(
            {
                "bucket_start": bkt.isoformat(),
                "asset_type": asset_type,
                "cache_status": cache_status,
                "content_encoding_norm": enc_norm,
                "is_compressed": is_compressed,
                "is_compressible": is_compressible,
                "requests": acc.requests,
                "bytes": acc.bytes,
                "missing_ttl": acc.missing_ttl,
                "missing_encoding": acc.missing_encoding,
                "capture_v1": acc.capture_v1,
                "semantic_version": ASSETS_ROLLUP_SEMANTIC_VERSION,
            }
            for (bkt, asset_type, cache_status, enc_norm, is_compressed, is_compressible), acc in entries
        ),
        hotspot_rows=tuple(
            {
                "bucket_start": bkt.isoformat(),
                "kind": kind,
                "url": url,
                "status": status,
                "asset_type": asset_type,
                "requests": acc.requests,
                "bytes": acc.bytes,
                "ttl_sum": acc.ttl_sum,
                "ttl_count": acc.ttl_count,
                "semantic_version": ASSETS_ROLLUP_SEMANTIC_VERSION,
            }
            for (bkt, kind, url, status, asset_type), acc in sorted(hotspots.items())
        ),
    )


@dataclass(frozen=True)
class RequestProjections:
    dimension_counts: tuple[dict[str, Any], ...]
    origin: OriginProjection
    performance: PerformanceProjection
    security: SecurityProjection
    network: NetworkProjection
    assets: AssetsProjection = AssetsProjection()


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
    write_assets = assets_rollup_write_enabled()
    assets_dims: dict[tuple[datetime, str, str, str, int, int], _AssetsDimAccumulator] | None = (
        defaultdict(_AssetsDimAccumulator) if write_assets else None
    )
    assets_hotspots: dict[tuple[datetime, str, str, int, str], _AssetsHotspotAccumulator] | None = (
        defaultdict(_AssetsHotspotAccumulator) if write_assets else None
    )
    assets_seen_buckets: set[datetime] | None = set() if write_assets else None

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
        _accumulate_network_row(
            net_dimensions,
            row,
            bkt,
            ttfb=ttfb,
            asn_text=net_asn,
            pop=pop,
            cache_outcome=cache_state.outcome,
            elapsed=elapsed,
        )
        if assets_dims is not None and assets_hotspots is not None and assets_seen_buckets is not None:
            assets_seen_buckets.add(bkt)
            _accumulate_assets_row(assets_dims, assets_hotspots, row, bkt)

    return RequestProjections(
        dimension_counts=_finalize_request_dimension_counts(dim_state),
        origin=_finalize_origin_projection(origin_summaries, origin_dimensions),
        performance=_finalize_performance_projection(perf_dimensions, perf_waterfalls, perf_scatter),
        security=_finalize_security_projection(sec_dimensions),
        network=_finalize_network_projection(net_dimensions),
        assets=(
            _finalize_assets_projection(assets_dims, assets_hotspots, seen_buckets=assets_seen_buckets)
            if assets_dims is not None and assets_hotspots is not None
            else AssetsProjection()
        ),
    )
