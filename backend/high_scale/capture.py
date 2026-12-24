"""Per-request capture evidence for High-Scale analytics."""

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from backend.core import json_compat

WAF_RULE_FIELDS = ("waf_logged_rules", "waf_blocked_rules")

# Persisted bit positions are append-only. A legacy row without a marker has no proven sources.
_FIELDS_V1 = (
    "ttfb",
    "req_bytes",
    "req_header_bytes",
    "ottfb",
    "ottlb",
    "oconnect_ms",
    "ost",
    "obytes",
    "elapsed",
    "server_region",
    "asn",
    "ploss",
    "rtt_var",
    "retrans",
    "ua",
    "referer",
    "ip",
    "resp_bytes",
    "ttl",
    "oip",
    "pop",
    "edge",
    "cache",
    "url",
    "resp_header_content_encoding",
    *WAF_RULE_FIELDS,
    "retrans_verified",
    "country",
    "city",
    "region",
    "map_verified",
)
_BITS = {name: 1 << index for index, name in enumerate(_FIELDS_V1)}
_PRESENCE_BITS = {
    name: bit for name, bit in _BITS.items() if name not in (*WAF_RULE_FIELDS, "retrans_verified", "map_verified")
}
# Append only. The original UInt32 is full; store the extra bits alongside the serving map.
_INSIGHT_FIELDS_V1 = (
    "age",
    "c_speed",
    "c_type",
    "conn_requests",
    "delivery_rate",
    "edge_sid",
    "hits",
    "ja3",
    "ja4",
    "lat",
    "lon",
    "method",
    "metro",
    "oretries",
    "p_type",
    "prid",
    "rid",
    "tcp_rtt",
    "tls_ciphers_sha",
    "transport",
    "waf_sig",
    None,  # Bit 21: Threat Intel needs a non-null proxy type, not just the key.
    "content_type",
    "fastly_error",
    "resp_vary",
    "cc_flags",
    "ddos_detected",
    "req_is_range",
    "vcl_generation",
)
_INSIGHT_BITS = {name: 1 << index for index, name in enumerate(_INSIGHT_FIELDS_V1) if name is not None}
PROXY_TYPE_OBSERVED = 1 << 21
ALL_CAPTURED = (1 << len(_FIELDS_V1)) - 1
_WIRE_COUNTERS = json.JSONDecoder(parse_float=str, parse_int=str)
_COUNTER = re.compile(r" *0*([0-9]{1,19})(?:\.0+)? *")
_RAW_RETRANS_VAL = re.compile(r"\s*:\s*(0|[1-9][0-9]{0,18})(?:\.0+)?(?=[,}\s])")


def capture_mask(*fields: str) -> int:
    return sum(_BITS[field] for field in fields)


def insight_capture_mask(keys: Iterable[str]) -> int:
    present = _INSIGHT_BITS.keys() & keys
    return sum(_INSIGHT_BITS[name] for name in present) | (PROXY_TYPE_OBSERVED if "p_type" in present else 0)


def captured_fields(mask: int, insight_mask: int) -> set[str]:
    fields = {name for name, bit in _BITS.items() if mask & bit}
    if "map_verified" in fields:
        fields.update(name for name, bit in _INSIGHT_BITS.items() if insight_mask & bit)
    return fields


def _retrans_counter(row: Mapping[str, Any]) -> int | None:
    value = row.get("retrans")
    if ("retrans" not in row or (value is None and row.get("_record_kind") == "event")) and isinstance(
        nested := row.get("custom_fields"), Mapping
    ):
        value = nested.get("retrans")
    if type(value) is int:
        return value if 0 <= value < 2**63 else None
    if isinstance(value, (float, str)) and (match := _COUNTER.fullmatch(str(value))):
        counter = int(match[1])
        return counter if counter < 2**63 else None
    return None


def captured_sources(row: Mapping[str, Any], *, verify_retrans: bool = False) -> int:
    return capture_masks(row, verify_retrans=verify_retrans)[0]


def capture_masks(row: Mapping[str, Any], *, verify_retrans: bool = False) -> tuple[int, int]:
    # Parquet checkpoints pad omitted keys with null. Only the original wire keys prove capture on replay.
    replay = row.get("_record_kind") == "event"
    counter = _retrans_counter(row) if verify_retrans else None
    if replay or (counter is not None and "raw_json" in row):
        raw = row.get("raw_json")
        # Fast path on live ingest: avoid a pure-Python JSON decode when `retrans` appears once unambiguously.
        fast_verified = False
        if not replay and counter is not None and isinstance(raw, str) and raw.count("retrans") == 1:
            idx = raw.find('"retrans"')
            if idx > 0 and raw[idx - 1] != "\\" and (match := _RAW_RETRANS_VAL.match(raw, idx + 9)):
                val = int(match[1])
                if val < 2**63 and val == counter:
                    fast_verified = True
        if not fast_verified:
            source = None
            if isinstance(raw, str):
                try:
                    # Normalization truncates fractions and converts booleans to integers. Check the original token.
                    source = _WIRE_COUNTERS.decode(raw) if counter is not None else json_compat.loads(raw)
                except (ValueError, RecursionError):
                    source = None
            if replay:
                if not isinstance(source, dict):
                    return 0, 0
                row = source
            if counter is not None and (not isinstance(source, dict) or _retrans_counter(source) != counter):
                counter = None
    nested = row.get("custom_fields") or {}
    if not isinstance(nested, Mapping):
        return 0, 0
    mask = sum(bit for name, bit in _PRESENCE_BITS.items() if name in row or name in nested)
    insight_mask = sum(bit for name, bit in _INSIGHT_BITS.items() if name in row or name in nested)
    if isinstance(row.get("p_type", nested.get("p_type")), str):
        insight_mask |= PROXY_TYPE_OBSERVED
    if insight_mask:
        mask |= _BITS["map_verified"]
    # A null WAF list is unknown, unlike a captured empty list. Legacy maps collapsed both to ''.
    for name in WAF_RULE_FIELDS:
        if row.get(name, nested.get(name)) is not None:
            mask |= _BITS[name]
    if "client_ip" in row:
        mask |= _BITS["ip"]
    if "content_encoding" in row or "content_encoding" in nested:
        mask |= _BITS["resp_header_content_encoding"]
    if counter is not None:
        mask |= _BITS["retrans_verified"]
    return mask, insight_mask


def covers(mask: int, *fields: str) -> bool:
    required = capture_mask(*fields)
    return mask & required == required
