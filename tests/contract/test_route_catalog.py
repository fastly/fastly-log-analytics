from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from scripts import generate_route_catalog as route_gen

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.no_postgres


def test_generated_route_catalog_artifacts_are_in_sync() -> None:
    drifted = route_gen.sync_all(check=True)
    assert drifted == [], f"Out-of-sync route artifacts: {[str(p.relative_to(ROOT)) for p in drifted]}"


def test_route_catalog_covers_every_nextjs_page() -> None:
    data = route_gen.load_route_catalog()
    route_gen.validate_route_catalog(data)


def test_static_export_policy_has_no_duplicate_early_hint_routes() -> None:
    policy = json.loads((ROOT / "frontend" / "static-export-policy.json").read_text(encoding="utf-8"))
    hints = policy["earlyHintsDuckdbRoutes"]
    assert len(hints) == len(set(hints))
    assert "/streaming" in hints


def test_cloud_rollup_worker_prefixes_and_vcl_include_streaming() -> None:
    routes_ts = (ROOT / "frontend" / "lib" / "generated" / "routes.generated.ts").read_text(encoding="utf-8")
    assert "CLOUD_ROLLUP_WORKER_PREFIXES = [" in routes_ts or 'CLOUD_ROLLUP_WORKER_PREFIXES = ["' in routes_ts
    m = re.search(r"export const CLOUD_ROLLUP_WORKER_PREFIXES = (\[.*?\]) as const;", routes_ts)
    assert m is not None
    rollup_prefixes = json.loads(m.group(1))
    assert "/streaming" in rollup_prefixes
    assert "/cmcd" not in rollup_prefixes

    vcl_text = (ROOT / "compute" / "cloud" / "vcl" / "front" / "main.vcl").read_text(encoding="utf-8")
    assert "  #ROUTES_BEGIN\n" in vcl_text
    assert "  #ROUTES_END" in vcl_text
    assert "streaming" in vcl_text


def test_routes_generated_exports_compact_admin_and_known_segments() -> None:
    routes_ts = (ROOT / "frontend" / "lib" / "generated" / "routes.generated.ts").read_text(encoding="utf-8")
    assert "COMPACT_FILTER_BAR_PREFIXES" in routes_ts
    assert "ADMIN_PAGE_PREFIXES" in routes_ts
    assert "GENERATED_ROUTE_MANIFEST" in routes_ts
    assert "/usage" in routes_ts

    routes_rs = (ROOT / "compute" / "cloud" / "src" / "routes_generated.rs").read_text(encoding="utf-8")
    assert "KNOWN_ROUTE_SEGMENTS" in routes_rs
    assert '"streaming"' in routes_rs
