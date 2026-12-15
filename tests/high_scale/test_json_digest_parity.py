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
