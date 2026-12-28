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
from backend.high_scale._common import _centroid
from backend.high_scale._common import bucket as _bucket
from backend.high_scale._common import finite_float as _finite_float
from backend.high_scale._common import optional_int as _optional_int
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
    _I128_MIN,
    _I128_UPPER,
    _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION,
    _RETRANS_VERIFIED_MASK,
    _U64_MAX,
    NetworkProjection,
    _accumulate_network_row,
    _clean_network_proto,
    _finalize_network_projection,
    _metro_text,
    _NetworkAccumulator,
)
from backend.high_scale.network import (
    _UNSET as _NET_UNSET,
)
from backend.high_scale.origin import (
    ORIGIN_SEMANTIC_VERSION,
    OriginProjection,
    _accumulate_origin_row,
    _finalize_origin_projection,
    _latency_dimensions,
    _OriginAccumulator,
)
from backend.high_scale.performance import (
    DIMENSIONS_SEMANTIC_VERSION,
    TTL_SEMANTIC_VERSION,
    WATERFALL_SEMANTIC_VERSION,
    PerformanceProjection,
    _accumulate_performance_row,
    _Accumulator,
    _finalize_performance_projection,
    _WaterfallSums,
)
from backend.high_scale.performance import (
    _asn_text as _perf_asn_text,
)
from backend.high_scale.sampling import _weighted_rollups_write_enabled, request_sample_weight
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
    w_requests: float = 0.0
    w_bytes: float = 0.0
    w_missing_ttl: float = 0.0
    w_missing_encoding: float = 0.0


@dataclass(slots=True)
class _AssetsHotspotAccumulator:
    requests: int = 0
    bytes: int = 0
    ttl_sum: float = 0.0
    ttl_count: int = 0
    w_requests: float = 0.0
    w_bytes: float = 0.0
    w_ttl_sum: float = 0.0
    w_ttl_count: float = 0.0


def _weighted_sketch(values: list[float], weights: list[float]) -> list[float]:
    if not values:
        return []
    histogram: dict[float, float] = {}
    for value, weight in zip(values, weights, strict=True):
        c = _centroid(value)
        histogram[c] = histogram.get(c, 0.0) + weight
    return [histogram[c] for c in sorted(histogram)]


@dataclass(slots=True)
class _WeightedOriginAcc:
    w_requests: float = 0.0
    w_misses: float = 0.0
    w_passes: float = 0.0
    w_origin_5xx: float = 0.0
    w_status_count: float = 0.0
    w_origin_bytes: float = 0.0
    w_latency_count: float = 0.0
    w_ttlb_count: float = 0.0
    w_overhead_count: float = 0.0
    w_origin_bytes_count: float = 0.0
    latency_w: list[float] | None = None
    ttlb_w: list[float] | None = None
    overhead_w: list[float] | None = None
    byte_w: list[float] | None = None


@dataclass(slots=True)
class _WeightedPerfDimAcc:
    w_requests: float = 0.0
    w_latency_count: float = 0.0
    w_latency_sum_ms: float = 0.0
    latency_w: list[float] | None = None


@dataclass(slots=True)
class _WeightedWaterfallAcc:
    w_component_count: float = 0.0
    w_first_byte_count: float = 0.0
    w_last_byte_count: float = 0.0
    w_edge_processing_sum_ms: float = 0.0
    w_origin_wait_sum_ms: float = 0.0
    w_origin_download_sum_ms: float = 0.0
    w_client_download_sum_ms: float = 0.0
    w_ttl_lt_60s: float = 0.0
    w_ttl_1m_1h: float = 0.0
    w_ttl_1h_1d: float = 0.0
    w_ttl_gt_1d: float = 0.0


@dataclass(slots=True)
class _WeightedSecurityAcc:
    w_requests: float = 0.0
    w_verified_count: float = 0.0
    w_impersonator_count: float = 0.0
    w_unverified_count: float = 0.0


@dataclass(slots=True)
class _WeightedNetworkAcc:
    w_requests: float = 0.0
    w_errors: float = 0.0
    w_tcp_rtt_count: float = 0.0
    w_ploss_count: float = 0.0
    w_bytes: float = 0.0
    w_cache_hits: float = 0.0
    w_cache_cacheable: float = 0.0
    w_delivery_rate_sum: float = 0.0
    w_delivery_rate_count: float = 0.0
    w_non_tq_count: float = 0.0
    w_retrans_pos_count: float = 0.0
    w_retrans_unverified_count: float = 0.0
    w_tcp_count: float = 0.0
    w_ttfb_count: float = 0.0
    w_tcp_rtt_sum: float = 0.0
    w_ploss_sum: float = 0.0
    tcp_rtt_w: list[float] | None = None
    ttfb_w: list[float] | None = None
    rtt_min_w: list[float] | None = None
    rtt_cong_w: list[float] | None = None
    rtt_var_w: list[float] | None = None
    throughput_w: list[float] | None = None


def _append_w(buf: list[float] | None, w: float) -> list[float]:
    if buf is None:
        return [w]
    buf.append(w)
    return buf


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
    *,
    weight: float | None = None,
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
    if weight is not None:
        dim_acc.w_requests += weight
        dim_acc.w_bytes += weight * float(resp_bytes)
        if not (captured & _TTL_CAPTURE_MASK):
            dim_acc.w_missing_ttl += weight
        if not (captured & _ENC_CAPTURE_MASK):
            dim_acc.w_missing_encoding += weight

    status_text = _ch_field_text(row, "status")
    status_code = _ch_int_or_zero(status_text, lo=-(2**31), hi=2**31 - 1) if status_text else 200
    if is_compressible == 1 and is_compressed == 0 and status_code not in (304, 204):
        large_acc = hotspots[(bkt, "large", raw_url, status_code, asset_type)]
        large_acc.requests += 1
        large_acc.bytes += resp_bytes
        if weight is not None:
            large_acc.w_requests += weight
            large_acc.w_bytes += weight * float(resp_bytes)
    if classify_cache_state(cache_status).outcome == "miss" and asset_type != "API/Dynamic":
        ttl_acc = hotspots[(bkt, "low_ttl", raw_url, 0, asset_type)]
        ttl_acc.requests += 1
        if weight is not None:
            ttl_acc.w_requests += weight
        ttl_val = _ch_float_or_none(_ch_field_text(row, "ttl"))
        if ttl_val is not None:
            ttl_acc.ttl_sum += ttl_val
            ttl_acc.ttl_count += 1
            if weight is not None:
                ttl_acc.w_ttl_sum += weight * ttl_val
                ttl_acc.w_ttl_count += weight


def _finalize_assets_projection(
    dims: dict[tuple[datetime, str, str, str, int, int], _AssetsDimAccumulator],
    hotspots: dict[tuple[datetime, str, str, int, str], _AssetsHotspotAccumulator],
    seen_buckets: set[datetime] | None = None,
    *,
    emit_weighted: bool = False,
) -> AssetsProjection:
    missing_buckets = seen_buckets - {k[0] for k in dims} if seen_buckets else set()
    if missing_buckets:
        # Emit zero-request coverage sentinels for minutes where all rows had empty URLs.
        entries = sorted(
            (*dims.items(), *(((bkt, "", "", "", 0, 0), _AssetsDimAccumulator()) for bkt in missing_buckets))
        )
    else:
        entries = sorted(dims.items())
    sem_ver = max(ASSETS_ROLLUP_SEMANTIC_VERSION, 2) if emit_weighted else ASSETS_ROLLUP_SEMANTIC_VERSION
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
                "semantic_version": sem_ver,
                **(
                    {
                        "w_requests": acc.w_requests,
                        "w_bytes": acc.w_bytes,
                        "w_missing_ttl": acc.w_missing_ttl,
                        "w_missing_encoding": acc.w_missing_encoding,
                    }
                    if emit_weighted
                    else {}
                ),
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
                "semantic_version": sem_ver,
                **(
                    {
                        "w_requests": acc.w_requests,
                        "w_bytes": acc.w_bytes,
                        "w_ttl_sum": acc.w_ttl_sum,
                        "w_ttl_count": acc.w_ttl_count,
                    }
                    if emit_weighted
                    else {}
                ),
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


def _accumulate_weighted_origin(
    w_summaries: dict[datetime, _WeightedOriginAcc],
    w_dims: dict[tuple[datetime, str, str], _WeightedOriginAcc],
    row: Mapping[str, Any],
    bkt: datetime,
    *,
    w: float,
    cache_outcome: str,
    no_origin: bool,
    ttfb: float | None,
    ottfb: float | None,
    ottlb: float | None,
    elapsed: float | None,
    url: str,
    pop: str,
) -> None:
    if ottfb is not None:
        latency: float | None = ottfb
    elif no_origin:
        latency = None
    else:
        latency = ttfb * 1_000_000.0 if ttfb is not None else None
    status = _optional_int(row.get("ost"))
    origin_bytes_raw = _optional_int(row.get("obytes"))
    origin_bytes = origin_bytes_raw if origin_bytes_raw is not None and origin_bytes_raw >= 0 else None
    is_5xx = status is not None and 500 <= status < 600
    if latency is not None:
        s_acc = w_summaries[bkt]
        s_acc.w_requests += w
        s_acc.w_latency_count += w
        s_acc.latency_w = _append_w(s_acc.latency_w, w)
        if cache_outcome == "miss":
            s_acc.w_misses += w
        elif cache_outcome == "pass":
            s_acc.w_passes += w
        if is_5xx:
            s_acc.w_origin_5xx += w
        if status is not None:
            s_acc.w_status_count += w
        if origin_bytes is not None:
            s_acc.w_origin_bytes += w * float(origin_bytes)
            s_acc.w_origin_bytes_count += w
            s_acc.byte_w = _append_w(s_acc.byte_w, w)
        if ottlb is not None:
            s_acc.w_ttlb_count += w
            s_acc.ttlb_w = _append_w(s_acc.ttlb_w, w)
            if elapsed is not None:
                s_acc.w_overhead_count += w
                s_acc.overhead_w = _append_w(s_acc.overhead_w, w)
    if status is not None:
        status_value = str(status if 100 <= status <= 599 else -1)
        st_acc = w_dims[(bkt, "status", status_value)]
        st_acc.w_requests += w
        if is_5xx:
            st_acc.w_origin_5xx += w
    if latency is not None:
        for dimension, value in _latency_dimensions(row, url=url, pop=pop):
            d_acc = w_dims[(bkt, dimension, value)]
            d_acc.w_requests += w
            d_acc.w_latency_count += w
            d_acc.latency_w = _append_w(d_acc.latency_w, w)
            if is_5xx:
                d_acc.w_origin_5xx += w
            if origin_bytes is not None:
                d_acc.w_origin_bytes += w * float(origin_bytes)
    origin_ip = _text(row.get("oip"))
    if origin_ip and status is not None:
        ip_acc = w_dims[(bkt, "oip", origin_ip)]
        ip_acc.w_requests += w
        if latency is not None:
            ip_acc.w_latency_count += w
            ip_acc.latency_w = _append_w(ip_acc.latency_w, w)
        if is_5xx:
            ip_acc.w_origin_5xx += w
        if origin_bytes is not None:
            ip_acc.w_origin_bytes += w * float(origin_bytes)


def _accumulate_weighted_perf(
    w_dims: dict[tuple[datetime, str, str], _WeightedPerfDimAcc],
    w_waterfalls: dict[datetime, _WeightedWaterfallAcc],
    row: Mapping[str, Any],
    bkt: datetime,
    *,
    w: float,
    elapsed: float | None,
    ttfb: float | None,
    ottfb: float | None,
    ottlb: float | None,
    no_origin: bool,
    url: str,
    asn_text: str,
    ngwaf_bot: str,
) -> None:
    if ttfb is not None and elapsed is not None:
        ttfb_ms = ttfb * 1000.0
        elapsed_ms = elapsed / 1000.0
        ottfb_ms = ottfb / 1000.0 if ottfb is not None and ottfb >= 0 else (0.0 if no_origin else None)
        ottlb_ms = (
            0.0
            if no_origin and ottfb is None
            else (ottlb / 1000.0 if ottfb_ms is not None and ottlb is not None and ottlb >= 0 else None)
        )
        wf = w_waterfalls[bkt]
        wf.w_component_count += w
        if ottfb_ms is not None:
            wf.w_first_byte_count += w
            wf.w_edge_processing_sum_ms += w * max(0.0, ttfb_ms - ottfb_ms)
            wf.w_origin_wait_sum_ms += w * ottfb_ms
        if ottlb_ms is not None and ottfb_ms is not None:
            wf.w_last_byte_count += w
            wf.w_origin_download_sum_ms += w * max(0.0, ottlb_ms - ottfb_ms)
            wf.w_client_download_sum_ms += w * max(0.0, elapsed_ms - max(ottlb_ms, ttfb_ms))
    ttl_val = _finite_float(row.get("ttl"))
    if ttl_val is not None:
        wf = w_waterfalls[bkt]
        if ttl_val < 60:
            wf.w_ttl_lt_60s += w
        elif ttl_val < 3600:
            wf.w_ttl_1m_1h += w
        elif ttl_val < 86400:
            wf.w_ttl_1h_1d += w
        else:
            wf.w_ttl_gt_1d += w
    for dim, val in (("url", url), ("asn", asn_text), ("bot", ngwaf_bot)):
        if val:
            d_acc = w_dims[(bkt, dim, val)]
            d_acc.w_requests += w
            if elapsed is not None:
                d_acc.w_latency_count += w
                d_acc.w_latency_sum_ms += w * elapsed
                d_acc.latency_w = _append_w(d_acc.latency_w, w)


def _accumulate_weighted_security(
    w_dims: dict[tuple[datetime, str, str], _WeightedSecurityAcc],
    row: Mapping[str, Any],
    bkt: datetime,
    *,
    w: float,
    ngwaf_bot: str,
) -> None:
    if not ngwaf_bot:
        return
    state = _text(row.get("ngwaf_bot_verification_state", "unverified"))
    acc = w_dims[(bkt, "ngwaf_bot", ngwaf_bot)]
    acc.w_requests += w
    if state == "verified":
        acc.w_verified_count += w
    elif state == "impersonator":
        acc.w_impersonator_count += w
    else:
        acc.w_unverified_count += w


def _accumulate_weighted_network(
    w_dims: dict[tuple[datetime, str, str, str], _WeightedNetworkAcc],
    row: Mapping[str, Any],
    bkt: datetime,
    *,
    w: float,
    ttfb: float | None,
    asn_text: str,
    pop: str,
    cache_outcome: str,
    elapsed: float | None,
) -> None:
    status = _optional_int(row.get("status"))
    is_error = status is not None and _I128_MIN <= status < _I128_UPPER and status >= 500
    tcp_rtt = _finite_float(row.get("tcp_rtt"))
    ploss = _finite_float(row.get("ploss"))
    c_speed = _text(row.get("c_speed"))
    resp_bytes_raw = _optional_int(row.get("resp_bytes"))
    resp_bytes = min(resp_bytes_raw, _U64_MAX) if resp_bytes_raw is not None and 0 < resp_bytes_raw < _I128_UPPER else 0
    is_hit = cache_outcome == "hit"
    is_cacheable = is_hit or cache_outcome == "miss"
    delivery_rate = _finite_float(row.get("delivery_rate"))
    transport = _text(row.get("transport"))
    is_tcp = transport == "tcp"
    is_non_tq = transport != "tcp" and transport != "quic"
    retrans_val = _finite_float(row.get("retrans")) if is_tcp else None
    retrans_pos = is_tcp and retrans_val is not None and retrans_val > 0.0
    retrans_unverified = is_tcp and (captured_sources(row, verify_retrans=True) & _RETRANS_VERIFIED_MASK) == 0
    rtt_min = _finite_float(row.get("rtt_min"))
    rtt_var = _finite_float(row.get("rtt_var"))
    throughput_bps = (
        float(resp_bytes) * 1_000_000.0 / elapsed if (is_hit and elapsed is not None and elapsed > 0.0) else None
    )

    def _update(dimension: str, value: str, cs: str) -> None:
        acc = w_dims[(bkt, dimension, value, cs)]
        acc.w_requests += w
        if is_error:
            acc.w_errors += w
        if tcp_rtt is not None and tcp_rtt > 0:
            acc.w_tcp_rtt_count += w
            acc.w_tcp_rtt_sum += w * tcp_rtt
            acc.tcp_rtt_w = _append_w(acc.tcp_rtt_w, w)
            if dimension == "asn":
                if rtt_min is not None:
                    acc.rtt_min_w = _append_w(acc.rtt_min_w, w)
                    acc.rtt_cong_w = _append_w(acc.rtt_cong_w, w)
                if rtt_var is not None:
                    acc.rtt_var_w = _append_w(acc.rtt_var_w, w)
        if ttfb is not None and ttfb > 0:
            acc.w_ttfb_count += w
            acc.ttfb_w = _append_w(acc.ttfb_w, w)
        if ploss is not None:
            acc.w_ploss_sum += w * ploss
            acc.w_ploss_count += w
        acc.w_bytes += w * float(resp_bytes)
        if is_hit:
            acc.w_cache_hits += w
        if is_cacheable:
            acc.w_cache_cacheable += w
        if delivery_rate is not None:
            acc.w_delivery_rate_sum += w * delivery_rate
            acc.w_delivery_rate_count += w
        if is_non_tq:
            acc.w_non_tq_count += w
        if retrans_pos:
            acc.w_retrans_pos_count += w
        if retrans_unverified:
            acc.w_retrans_unverified_count += w
        if is_tcp:
            acc.w_tcp_count += w
        if dimension == "asn" and throughput_bps is not None:
            acc.throughput_w = _append_w(acc.throughput_w, w)

    country = _text(row.get("country"))
    if country:
        _update("country", country, "")
    if asn_text:
        _update("asn", asn_text, c_speed)
    if pop:
        _update("pop", pop, "")
    region = _text(row.get("region"))
    if region:
        _update("region", region, "")
    _update("summary", "", "")
    _update("proto", _clean_network_proto(_text(row.get("proto"))), "")
    if country and tcp_rtt is not None and tcp_rtt > 0.0:
        city = _text(row.get("city"))
        metro = _metro_text(row.get("metro"))
        _update("geo", f"{country}\t{city}\t{region}\t{metro}", "")


def _attach_weighted_projections(
    origin_proj: OriginProjection,
    perf_proj: PerformanceProjection,
    sec_proj: SecurityProjection,
    net_proj: NetworkProjection,
    *,
    origin_summaries: dict[datetime, _OriginAccumulator],
    origin_dimensions: dict[tuple[datetime, str, str], _OriginAccumulator],
    w_origin_summaries: dict[datetime, _WeightedOriginAcc],
    w_origin_dimensions: dict[tuple[datetime, str, str], _WeightedOriginAcc],
    perf_dimensions: dict[tuple[datetime, str, str], _Accumulator],
    perf_waterfalls: dict[datetime, _WaterfallSums],
    w_perf_dimensions: dict[tuple[datetime, str, str], _WeightedPerfDimAcc],
    w_perf_waterfalls: dict[datetime, _WeightedWaterfallAcc],
    w_sec_dimensions: dict[tuple[datetime, str, str], _WeightedSecurityAcc],
    net_dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator],
    w_net_dimensions: dict[tuple[datetime, str, str, str], _WeightedNetworkAcc],
) -> tuple[OriginProjection, PerformanceProjection, SecurityProjection, NetworkProjection]:
    origin_sem_ver = max(ORIGIN_SEMANTIC_VERSION, 3)
    perf_dims_ver = max(DIMENSIONS_SEMANTIC_VERSION, 3)
    wf_ver = max(WATERFALL_SEMANTIC_VERSION, 4)
    ttl_ver = max(TTL_SEMANTIC_VERSION, 2)
    net_sem_ver = max(_NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION, 3)

    zero_origin = _WeightedOriginAcc()
    o_sum_keys = sorted(origin_summaries.items())
    o_sum_rows = tuple(
        {
            **row,
            "semantic_version": origin_sem_ver,
            "w_requests": (wa := w_origin_summaries.get(bkt, zero_origin)).w_requests,
            "w_misses": wa.w_misses,
            "w_passes": wa.w_passes,
            "w_origin_5xx": wa.w_origin_5xx,
            "w_status_count": wa.w_status_count,
            "w_origin_bytes": wa.w_origin_bytes,
            "w_latency_count": wa.w_latency_count,
            "w_ttlb_count": wa.w_ttlb_count,
            "w_overhead_count": wa.w_overhead_count,
            "w_origin_bytes_count": wa.w_origin_bytes_count,
            "latency_sk_wf": _weighted_sketch(acc.latencies, wa.latency_w or []),
            "ttlb_sk_wf": _weighted_sketch(acc.ttlb_values, wa.ttlb_w or []),
            "overhead_sk_wf": _weighted_sketch(acc.overhead_values, wa.overhead_w or []),
            "origin_bytes_sk_wf": _weighted_sketch(acc.byte_values, wa.byte_w or []),
        }
        for row, (bkt, acc) in zip(origin_proj.summary_rows, o_sum_keys, strict=True)
    )
    o_dim_keys = sorted(origin_dimensions.items())
    o_dim_rows = tuple(
        {
            **row,
            "semantic_version": origin_sem_ver,
            "w_requests": (wa := w_origin_dimensions.get(key, zero_origin)).w_requests,
            "w_origin_5xx": wa.w_origin_5xx,
            "w_origin_bytes": wa.w_origin_bytes,
            "w_latency_count": wa.w_latency_count,
            "latency_sk_wf": _weighted_sketch(acc.latencies, wa.latency_w or []),
        }
        for row, (key, acc) in zip(origin_proj.dimension_rows, o_dim_keys, strict=True)
    )

    zero_pdim = _WeightedPerfDimAcc()
    p_dim_keys = sorted(perf_dimensions.items())
    p_dim_rows = tuple(
        {
            **row,
            "semantic_version": perf_dims_ver,
            "w_requests": (wa_pd := w_perf_dimensions.get(key, zero_pdim)).w_requests,
            "w_latency_count": wa_pd.w_latency_count,
            "w_latency_sum_ms": wa_pd.w_latency_sum_ms,
            "latency_sk_wf": _weighted_sketch(acc.latencies, wa_pd.latency_w or []),
        }
        for row, (key, acc) in zip(perf_proj.dimension_rows, p_dim_keys, strict=True)
    )
    zero_wf = _WeightedWaterfallAcc()
    p_sum_keys = [
        bkt
        for bkt, sums in sorted(perf_waterfalls.items())
        if sums.count > 0 or (sums.ttl_lt_60s + sums.ttl_1m_1h + sums.ttl_1h_1d + sums.ttl_gt_1d) > 0
    ]
    p_sum_rows = tuple(
        {
            **row,
            "semantic_version": wf_ver,
            "ttl_semantic_version": ttl_ver,
            "w_component_count": (wa_wf := w_perf_waterfalls.get(bkt, zero_wf)).w_component_count,
            "w_first_byte_count": wa_wf.w_first_byte_count,
            "w_last_byte_count": wa_wf.w_last_byte_count,
            "w_edge_processing_sum_ms": wa_wf.w_edge_processing_sum_ms,
            "w_origin_wait_sum_ms": wa_wf.w_origin_wait_sum_ms,
            "w_origin_download_sum_ms": wa_wf.w_origin_download_sum_ms,
            "w_client_download_sum_ms": wa_wf.w_client_download_sum_ms,
            "w_ttl_lt_60s": wa_wf.w_ttl_lt_60s,
            "w_ttl_1m_1h": wa_wf.w_ttl_1m_1h,
            "w_ttl_1h_1d": wa_wf.w_ttl_1h_1d,
            "w_ttl_gt_1d": wa_wf.w_ttl_gt_1d,
        }
        for row, bkt in zip(perf_proj.summary_rows, p_sum_keys, strict=True)
    )

    zero_sec = _WeightedSecurityAcc()
    s_keys = sorted(w_sec_dimensions)
    s_dim_rows = tuple(
        {
            **row,
            "w_requests": (wa_sc := w_sec_dimensions.get(key, zero_sec)).w_requests,
            "w_verified_count": wa_sc.w_verified_count,
            "w_impersonator_count": wa_sc.w_impersonator_count,
            "w_unverified_count": wa_sc.w_unverified_count,
        }
        for row, key in zip(sec_proj.dimension_rows, s_keys, strict=True)
    )

    zero_net = _WeightedNetworkAcc()
    n_keys = sorted(net_dimensions.items())
    n_dim_rows = tuple(
        {
            **row,
            "semantic_version": net_sem_ver,
            "w_requests": (wa_nd := w_net_dimensions.get(key, zero_net)).w_requests,
            "w_errors": wa_nd.w_errors,
            "w_tcp_rtt_count": wa_nd.w_tcp_rtt_count,
            "w_ploss_count": wa_nd.w_ploss_count,
            "w_bytes": wa_nd.w_bytes,
            "w_cache_hits": wa_nd.w_cache_hits,
            "w_cache_cacheable": wa_nd.w_cache_cacheable,
            "w_delivery_rate_sum": wa_nd.w_delivery_rate_sum,
            "w_delivery_rate_count": wa_nd.w_delivery_rate_count,
            "w_non_tq_count": wa_nd.w_non_tq_count,
            "w_retrans_pos_count": wa_nd.w_retrans_pos_count,
            "w_retrans_unverified_count": wa_nd.w_retrans_unverified_count,
            "w_tcp_count": wa_nd.w_tcp_count,
            "w_ttfb_count": wa_nd.w_ttfb_count,
            "w_tcp_rtt_sum": wa_nd.w_tcp_rtt_sum,
            "w_ploss_sum": wa_nd.w_ploss_sum,
            "tcp_rtt_sk_wf": _weighted_sketch(acc.tcp_rtts, wa_nd.tcp_rtt_w or []),
            "ttfb_sk_wf": _weighted_sketch(acc.ttfbs, wa_nd.ttfb_w or []),
            "rtt_min_sk_wf": _weighted_sketch(acc.rtt_mins, wa_nd.rtt_min_w or []),
            "rtt_cong_sk_wf": _weighted_sketch(acc.rtt_congs, wa_nd.rtt_cong_w or []),
            "rtt_var_sk_wf": _weighted_sketch(acc.rtt_vars, wa_nd.rtt_var_w or []),
            "throughput_sk_wf": _weighted_sketch(acc.throughputs, wa_nd.throughput_w or []),
        }
        for row, (key, acc) in zip(net_proj.dimension_rows, n_keys, strict=True)
    )

    return (
        OriginProjection(summary_rows=o_sum_rows, dimension_rows=o_dim_rows),
        PerformanceProjection(dimension_rows=p_dim_rows, summary_rows=p_sum_rows, scatter_rows=perf_proj.scatter_rows),
        SecurityProjection(dimension_rows=s_dim_rows),
        NetworkProjection(dimension_rows=n_dim_rows),
    )


def build_request_projections(
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool | None = None,
) -> RequestProjections:
    """Compute all request-domain projections in a single pass using shared per-row accumulators."""
    weighted = _weighted_rollups_write_enabled() if emit_weighted is None else emit_weighted
    dim_state = _init_request_dimension_state(len(rows), emit_weighted=weighted)
    origin_summaries: dict[datetime, _OriginAccumulator] = defaultdict(_OriginAccumulator)
    origin_dimensions: dict[tuple[datetime, str, str], _OriginAccumulator] = defaultdict(_OriginAccumulator)
    perf_dimensions: dict[tuple[datetime, str, str], _Accumulator] = defaultdict(_Accumulator)
    perf_waterfalls: dict[datetime, _WaterfallSums] = defaultdict(_WaterfallSums)
    perf_scatter: list[tuple[int, int, dict[str, Any]]] = []
    sec_dimensions: dict[tuple[datetime, str, str], _SecurityAccumulator] = defaultdict(_SecurityAccumulator)
    net_dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator] = defaultdict(_NetworkAccumulator)
    w_origin_summaries: dict[datetime, _WeightedOriginAcc] | None = (
        defaultdict(_WeightedOriginAcc) if weighted else None
    )
    w_origin_dimensions: dict[tuple[datetime, str, str], _WeightedOriginAcc] | None = (
        defaultdict(_WeightedOriginAcc) if weighted else None
    )
    w_perf_dimensions: dict[tuple[datetime, str, str], _WeightedPerfDimAcc] | None = (
        defaultdict(_WeightedPerfDimAcc) if weighted else None
    )
    w_perf_waterfalls: dict[datetime, _WeightedWaterfallAcc] | None = (
        defaultdict(_WeightedWaterfallAcc) if weighted else None
    )
    w_sec_dimensions: dict[tuple[datetime, str, str], _WeightedSecurityAcc] | None = (
        defaultdict(_WeightedSecurityAcc) if weighted else None
    )
    w_net_dimensions: dict[tuple[datetime, str, str, str], _WeightedNetworkAcc] | None = (
        defaultdict(_WeightedNetworkAcc) if weighted else None
    )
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
        w = request_sample_weight(row) if weighted else 1.0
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
        if (
            w_origin_summaries is not None
            and w_origin_dimensions is not None
            and w_perf_dimensions is not None
            and w_perf_waterfalls is not None
            and w_sec_dimensions is not None
            and w_net_dimensions is not None
        ):
            _accumulate_weighted_origin(
                w_origin_summaries,
                w_origin_dimensions,
                row,
                bkt,
                w=w,
                cache_outcome=cache_state.outcome,
                no_origin=no_origin,
                ttfb=ttfb,
                ottfb=ottfb,
                ottlb=ottlb,
                elapsed=elapsed,
                url=url,
                pop=pop,
            )
            _accumulate_weighted_perf(
                w_perf_dimensions,
                w_perf_waterfalls,
                row,
                bkt,
                w=w,
                elapsed=elapsed,
                ttfb=ttfb,
                ottfb=ottfb,
                ottlb=ottlb,
                no_origin=no_origin,
                url=url,
                asn_text=perf_asn,
                ngwaf_bot=ngwaf_bot,
            )
            _accumulate_weighted_security(w_sec_dimensions, row, bkt, w=w, ngwaf_bot=ngwaf_bot)
            _accumulate_weighted_network(
                w_net_dimensions,
                row,
                bkt,
                w=w,
                ttfb=ttfb,
                asn_text=perf_asn if asn_is_simple else "",
                pop=pop,
                cache_outcome=cache_state.outcome,
                elapsed=elapsed,
            )
        if assets_dims is not None and assets_hotspots is not None and assets_seen_buckets is not None:
            assets_seen_buckets.add(bkt)
            _accumulate_assets_row(assets_dims, assets_hotspots, row, bkt, weight=w if weighted else None)

    origin_proj = _finalize_origin_projection(origin_summaries, origin_dimensions)
    perf_proj = _finalize_performance_projection(perf_dimensions, perf_waterfalls, perf_scatter)
    sec_proj = _finalize_security_projection(sec_dimensions)
    net_proj = _finalize_network_projection(net_dimensions)
    if (
        w_origin_summaries is not None
        and w_origin_dimensions is not None
        and w_perf_dimensions is not None
        and w_perf_waterfalls is not None
        and w_sec_dimensions is not None
        and w_net_dimensions is not None
    ):
        origin_proj, perf_proj, sec_proj, net_proj = _attach_weighted_projections(
            origin_proj,
            perf_proj,
            sec_proj,
            net_proj,
            origin_summaries=origin_summaries,
            origin_dimensions=origin_dimensions,
            w_origin_summaries=w_origin_summaries,
            w_origin_dimensions=w_origin_dimensions,
            perf_dimensions=perf_dimensions,
            perf_waterfalls=perf_waterfalls,
            w_perf_dimensions=w_perf_dimensions,
            w_perf_waterfalls=w_perf_waterfalls,
            w_sec_dimensions=w_sec_dimensions,
            net_dimensions=net_dimensions,
            w_net_dimensions=w_net_dimensions,
        )

    return RequestProjections(
        dimension_counts=_finalize_request_dimension_counts(dim_state),
        origin=origin_proj,
        performance=perf_proj,
        security=sec_proj,
        network=net_proj,
        assets=(
            _finalize_assets_projection(
                assets_dims, assets_hotspots, seen_buckets=assets_seen_buckets, emit_weighted=weighted
            )
            if assets_dims is not None and assets_hotspots is not None
            else AssetsProjection()
        ),
    )
