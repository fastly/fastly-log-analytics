#!/usr/bin/env bash
# perf_gate.sh — CI perf regression gate (compares tests/perf/latest.json against tests/perf/baseline.json).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ $# -gt 0 ]]; then
    echo "Usage: $0 (no arguments; compares tests/perf/latest.json against tests/perf/baseline.json)" >&2
    exit 2
fi

BASELINE="${PERF_GATE_BASELINE:-tests/perf/baseline.json}"
LATEST="${PERF_GATE_LATEST:-tests/perf/latest.json}"

if [[ ! -f "$BASELINE" ]]; then
    echo "ERROR: baseline file missing at $BASELINE" >&2
    exit 2
fi

if [[ ! -f "$LATEST" ]]; then
    echo "ERROR: latest.json missing at $LATEST" >&2
    echo "   The CI workflow should run scripts/emit_perf_latest.py before this gate." >&2
    exit 2
fi

python3 - "$BASELINE" "$LATEST" <<'PY'
import json, sys

with open(sys.argv[1]) as f:
    base = json.load(f)
with open(sys.argv[2]) as f:
    latest = json.load(f)

scale_key = latest.get("scale_key")
scenarios_by_scale = base.get("scenarios_by_scale")
if scenarios_by_scale is not None:
    if scale_key is None:
        print("ERROR: baseline.json is schema 2 but latest.json has no scale_key", file=sys.stderr)
        sys.exit(2)
    scenarios = scenarios_by_scale.get(scale_key)
    if scenarios is None:
        print(f"ERROR: baseline.json has no section for scale_key={scale_key!r}", file=sys.stderr)
        available = [k for k in scenarios_by_scale if not k.startswith("_")]
        print(f"   Available: {sorted(available)}", file=sys.stderr)
        sys.exit(2)
else:
    scenarios = base["scenarios"]

pct = base.get("regression_pct_threshold", 10)
fail = False

print(f"  scale: {scale_key or '(schema 1, single scale)'}")
for name, threshold in scenarios.items():
    if name.startswith("_"):
        continue
    actual = latest.get("scenarios", {}).get(name)
    if actual is None:
        print(f"FAIL required scenario {name!r} missing from latest.json")
        fail = True
        continue
    ceiling = threshold * (1 + pct / 100)
    status = "OK"
    if actual > ceiling:
        status = f"FAIL (>{pct}% over baseline {threshold})"
        fail = True
    print(f"  {name}: actual={actual} baseline={threshold} ceiling={ceiling:.0f} {status}")

sys.exit(1 if fail else 0)
PY
