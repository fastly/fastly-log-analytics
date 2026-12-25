"""Persisted digests and decoded events must not drift from the values orjson 3.13.0 produced (CDTOOL-1949)."""

from __future__ import annotations

import json

from backend.high_scale.archive import HighScaleBatch, event_digest
from backend.high_scale.archive.manifests import ArchiveSourceObject, _canonical_json_bytes
from backend.high_scale.query import decode_source_object

_ROWS = (
    {"z": 1, "a": "é \x01", "n": {"y": [1.5, None, True], "b": -0.0}, "f": 7.062615472551387e-05, "big": 2**64 - 1},
    {"a": "x", "f": float("nan"), "z": 10**30},
)


def test_batch_event_and_canonical_digests_match_orjson():
    assert HighScaleBatch("b", "svc", "request", "1", _ROWS).digest == (
        "sha256:23fa5a27ddfcc6b339029a71adf8722138c04c4a0c4c2577601ef15c4b9a6108"
    )
    assert event_digest(list(_ROWS)) == "sha256:be6a68f63b58cda624a108a7b935ae9affd463871ca790b1010c2a5c4a988f0f"
    assert _canonical_json_bytes(_ROWS[0]) == (
        b'{"a":"\xc3\xa9\xe2\x80\xa8\\u0001","big":18446744073709551615,'
        b'"f":0.00007062615472551387,"n":{"b":-0.0,"y":[1.5,null,true]},"z":1}'
    )


def test_source_decoder_matches_orjson_values_and_dead_letters():
    lines = [
        json.dumps({"timestamp": "2026-12-10T00:00:00Z", "status": 200, "url": "/ok", "bytes": 2**64, "ratio": 1e-7}),
        '{"timestamp": "2026-12-10T00:00:01Z", "status": NaN}',
        '{"timestamp": "2026-12-10T00:00:02Z", "status": 200, "x": 1e400}',
        "[1, 2]",
    ]
    source = ArchiveSourceObject("svc", "request", "raw/request/x.log", "sum", 1)
    result = decode_source_object(source, ("\n".join(lines) + "\n").encode(), transform_version="t1")
    assert result.accepted_rows == 1
    assert [d.line_ordinal for d in result.dead_letters] == [1, 2, 3]
    event = result.events[0]
    assert type(event["bytes"]) is float and event["bytes"] == 1.8446744073709552e19
    assert event_digest(list(result.events)) == (
        "sha256:1c7b5fb04f9c15e72932725b82e31eb20ce8b2978f1579b5f453bf07eb94497f"
    )


def test_batch_digest_fast_path_matches_json_compat_without_wide_int_scan(monkeypatch):
    import hashlib
    import json

    from backend.core import json_compat

    fast_rows = (
        {
            "event_id": "e1",
            "raw_json": '{"url":"/a","msg":"é\u2028\x01"}',
            "status": 200,
            "bytes": 2**64 - 1,
            "min_i64": -(2**63),
            "f": 7.062615472551387e-05,
            "neg_zero": -0.0,
            "nan": float("nan"),
            "custom_fields": {"z": "1", "a": 42, "b": None, "c": True},
        },
    )
    h = hashlib.sha256()
    h.update(json_compat.dumps(fast_rows[0], sort_keys=True))
    expected_fast = f"sha256:{h.hexdigest()}"

    calls = 0
    orig_dumps = json_compat.dumps

    def _spy(value, *, sort_keys=False):
        nonlocal calls
        calls += 1
        return orig_dumps(value, sort_keys=sort_keys)

    monkeypatch.setattr(json_compat, "dumps", _spy)
    assert HighScaleBatch("b-fast", "svc", "request", "1", fast_rows).digest == expected_fast
    assert calls == 0

    fallback_rows = (
        {"big_pos": 2**64, "a": 1},
        {"big_neg": -(2**63) - 1, "a": 2},
        {"nested_list": [1, 2], "a": 3},
        {"deep": {"inner": {"x": 1}}, "a": 4},
        {1: "non-str-key", 2: "b"},
    )
    hf = hashlib.sha256()
    for i, row in enumerate(fallback_rows):
        if i > 0:
            hf.update(b"\n")
        try:
            hf.update(orig_dumps(row, sort_keys=True))
        except (TypeError, ValueError):
            hf.update(json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    assert HighScaleBatch("b-fb", "svc", "request", "1", fallback_rows).digest == f"sha256:{hf.hexdigest()}"
