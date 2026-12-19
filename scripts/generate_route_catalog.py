"""Generate synchronized frontend, Cloud Rust, static export, and edge VCL artifacts from catalog_data/routes.json."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
ROUTES_CATALOG_PATH = ROOT / "catalog_data" / "routes.json"
FRONTEND_APP_DIR = ROOT / "frontend" / "app"
TS_PATH = ROOT / "frontend" / "lib" / "generated" / "routes.generated.ts"
STATIC_EXPORT_POLICY_PATH = ROOT / "frontend" / "static-export-policy.json"
RUST_PATH = ROOT / "compute" / "cloud" / "src" / "routes_generated.rs"
VCL_PATH = ROOT / "compute" / "cloud" / "vcl" / "front" / "main.vcl"

_VCL_ROUTES_BLOCK_RE = re.compile(r"(?ms)^  #ROUTES_BEGIN\n.*?^  #ROUTES_END$")
_VCL_RATELIMIT_BLOCK_RE = re.compile(r"(?ms)^      #ROUTES_RATELIMIT_BEGIN\n.*?^      #ROUTES_RATELIMIT_END$")
_VCL_ADMIN_1_BLOCK_RE = re.compile(r"(?ms)^      #ROUTES_ADMIN_1_BEGIN\n.*?^      #ROUTES_ADMIN_1_END$")
_VCL_UNAUTH_STATIC_BLOCK_RE = re.compile(r"(?ms)^    #ROUTES_UNAUTH_STATIC_BEGIN\n.*?^    #ROUTES_UNAUTH_STATIC_END$")
_VCL_ADMIN_2_BLOCK_RE = re.compile(r"(?ms)^    #ROUTES_ADMIN_2_BEGIN\n.*?^    #ROUTES_ADMIN_2_END$")
_VCL_FETCH_PASS_BLOCK_RE = re.compile(r"(?ms)^    #ROUTES_FETCH_PASS_BEGIN\n.*?^    #ROUTES_FETCH_PASS_END$")
_VCL_FOS_REGIONS_BLOCK_RE = re.compile(r"(?ms)^      #FOS_REGIONS_BEGIN\n.*?^      #FOS_REGIONS_END$")
CLOUD_CATALOG_JSON_PATH = ROOT / "compute" / "cloud" / "src" / "logging" / "catalog.json"


def load_route_catalog(path: Path = ROUTES_CATALOG_PATH) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def discover_app_routes(app_dir: Path = FRONTEND_APP_DIR) -> set[str]:
    discovered: set[str] = set()
    for page_file in app_dir.rglob("page.tsx"):
        rel = page_file.relative_to(app_dir)
        if len(rel.parts) == 1:
            continue
        discovered.add("/" + "/".join(rel.parts[:-1]))
    return discovered


_VALID_VCL_MODES = frozenset({"public_shell", "admin_shell", "pass_auth"})
_ROUTE_BOOL_KEYS = (
    "analyst_visible",
    "analyst_cloud_visible",
    "hide_filter_bar",
    "compact_filter_bar",
    "public_page",
    "wizard_exempt_prefix",
    "analytics_site_route",
    "admin_page_root",
    "cloud_unauthenticated_static",
    "setup_page",
    "legacy_auth_redirect",
    "early_hints_duckdb",
    "cloud_raw_scan_prewarm",
    "cloud_rollup_prewarm",
    "plotly_prewarm",
    "map_prewarm",
    "cloud_pruned_nav",
    "cloud_pruned_admin",
    "virtual_cloud_route",
    "auth_route",
    "vcl_ratelimit_pass",
    "requires_query_params",
    "cloud_readiness_wait",
)


def validate_route_catalog(data: dict[str, Any], app_dir: Path = FRONTEND_APP_DIR) -> None:
    routes = data.get("routes")
    if not isinstance(routes, list) or not routes:
        raise ValueError("catalog_data/routes.json must contain a non-empty 'routes' list")
    seen: set[str] = set()
    seen_nav: set[tuple[str, int]] = set()
    page_routes_in_catalog: set[str] = set()
    for entry in routes:
        path = entry["path"]
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError(f"Route path must start with '/': {path!r}")
        if path in seen:
            raise ValueError(f"Duplicate route path in catalog_data/routes.json: {path}")
        seen.add(path)
        vcl_mode = entry.get("vcl_mode")
        if vcl_mode is not None and vcl_mode not in _VALID_VCL_MODES:
            raise ValueError(f"Route {path} has invalid vcl_mode {vcl_mode!r}")
        for bkey in _ROUTE_BOOL_KEYS:
            if bkey in entry and not isinstance(entry[bkey], bool):
                raise ValueError(f"Route {path} flag {bkey!r} must be bool, got {type(entry[bkey]).__name__}")
        readiness_section = entry.get("readiness_section")
        if readiness_section is not None and (not isinstance(readiness_section, str) or not readiness_section):
            raise ValueError(f"Route {path} has invalid readiness_section {readiness_section!r}")
        for skey in ("readiness_scope_regex", "sweep_filter"):
            sval = entry.get(skey)
            if sval is not None and (not isinstance(sval, str) or not sval):
                raise ValueError(f"Route {path} has invalid {skey} {sval!r}")
        nav = entry.get("nav")
        if nav is not None:
            group = nav.get("group")
            if group not in ("service", "system"):
                raise ValueError(f"Route {path} has invalid nav group {group!r}")
            order = int(nav["order"])
            if (group, order) in seen_nav:
                raise ValueError(f"Duplicate nav slot ({group!r}, {order}) on route {path}")
            seen_nav.add((group, order))
        is_virtual = bool(entry.get("virtual_cloud_route", False))
        expected_page = app_dir / path.lstrip("/") / "page.tsx"
        if is_virtual:
            if expected_page.is_file():
                raise ValueError(f"Route {path} is marked virtual_cloud_route=true but has {expected_page}")
        else:
            if not expected_page.is_file():
                raise ValueError(f"Route {path} is missing Next.js page file {expected_page}")
            page_routes_in_catalog.add(path)

    discovered = discover_app_routes(app_dir)
    missing = sorted(discovered - page_routes_in_catalog)
    if missing:
        raise ValueError(f"frontend/app routes missing from catalog_data/routes.json: {', '.join(missing)}")


def _dedup(seq: list[str]) -> list[str]:
    return list(dict.fromkeys(seq))


def _nav_spec(entry: dict[str, Any]) -> dict[str, Any]:
    nav = dict(entry["nav"])
    spec: dict[str, Any] = {
        "name": nav["name"],
        "href": entry["path"],
        "icon": nav["icon"],
        "analystVisible": bool(entry.get("analyst_visible", False)),
        "analystCloudVisible": bool(entry.get("analyst_cloud_visible", False)),
    }
    if nav.get("requires_cmcd"):
        spec["requiresCmcd"] = True
    if nav.get("requires_rum"):
        spec["requiresRum"] = True
    if nav.get("cloud_only"):
        spec["cloudOnly"] = True
    return spec


def render_routes_ts(data: dict[str, Any]) -> str:
    routes: list[dict[str, Any]] = data["routes"]
    service_nav = [
        _nav_spec(r)
        for r in sorted(
            (e for e in routes if (e.get("nav") or {}).get("group") == "service"),
            key=lambda e: int(e["nav"]["order"]),
        )
    ]
    system_nav = [
        {
            "name": e["nav"]["name"],
            "href": e["path"],
            "icon": e["nav"]["icon"],
            "analystVisible": bool(e.get("analyst_visible", False)),
            "analystCloudVisible": bool(e.get("analyst_cloud_visible", False)),
            "cloudOnly": bool(e["nav"].get("cloud_only", False)),
        }
        for e in sorted(
            (e for e in routes if (e.get("nav") or {}).get("group") == "system"),
            key=lambda e: int(e["nav"]["order"]),
        )
    ]
    cloud_pruned_nav = [r["path"] for r in routes if r.get("cloud_pruned_nav")]
    cloud_pruned_admin = [r["path"] for r in routes if r.get("cloud_pruned_admin")]
    friendly_names = {r["path"]: r["friendly_name"] for r in routes if r.get("friendly_name")}
    filter_labels = {r["path"]: r["filter_page_label"] for r in routes if r.get("filter_page_label")}
    plotly_prewarm = [r["path"] for r in routes if r.get("plotly_prewarm")]
    map_prewarm = [r["path"] for r in routes if r.get("map_prewarm")]
    hide_filter_bar = [r["path"] for r in routes if r.get("hide_filter_bar")]
    compact_filter_bar = [r["path"] for r in routes if r.get("compact_filter_bar")]
    admin_page_prefixes = [r["path"] for r in routes if r.get("admin_page_root")]
    public_pages = [r["path"] for r in routes if r.get("public_page")]
    wizard_exempt = [r["path"] for r in routes if r.get("wizard_exempt_prefix")]
    hs_analyst_blocked = _dedup([str(r["analyst_blocked_prefix"]) for r in routes if r.get("analyst_blocked_prefix")])
    cloud_analyst_blocked = _dedup(
        [
            str(r["analyst_blocked_prefix"])
            for r in routes
            if r.get("analyst_blocked_prefix") and not r.get("analyst_cloud_visible", False)
        ]
    )
    cloud_raw_scan = [r["path"] for r in routes if r.get("cloud_raw_scan_prewarm")]
    cloud_rollup = [r["path"] for r in routes if r.get("cloud_rollup_prewarm")]
    manifest = [
        {
            "path": r["path"],
            "friendlyName": r.get("friendly_name") or r["path"],
            "analystVisible": bool(r.get("analyst_visible", False)),
            "analystCloudVisible": bool(r.get("analyst_cloud_visible", False)),
            "cloudPruned": bool(
                r.get("cloud_pruned_nav", False)
                or r.get("cloud_pruned_admin", False)
                or r.get("static_export_prune_path")
            ),
            "hideFilterBar": bool(r.get("hide_filter_bar", False)),
            "compactFilterBar": bool(r.get("compact_filter_bar", False)),
            "adminPageRoot": bool(r.get("admin_page_root", False)),
            "cloudRawScanPrewarm": bool(r.get("cloud_raw_scan_prewarm", False)),
            "cloudRollupPrewarm": bool(r.get("cloud_rollup_prewarm", False)),
            "earlyHintsDuckdb": bool(r.get("early_hints_duckdb", False)),
        }
        for r in routes
    ]

    lines = [
        "// Generated by scripts/generate_route_catalog.py from catalog_data/routes.json. Do not edit.",
        "",
        "export type GeneratedServiceNavSpec = {",
        "  name: string;",
        "  href: string;",
        "  icon: string;",
        "  analystVisible: boolean;",
        "  analystCloudVisible: boolean;",
        "  requiresCmcd?: boolean;",
        "  requiresRum?: boolean;",
        "  cloudOnly?: boolean;",
        "};",
        "",
        "export type GeneratedSystemNavSpec = {",
        "  name: string;",
        "  href: string;",
        "  icon: string;",
        "  analystVisible: boolean;",
        "  analystCloudVisible: boolean;",
        "  cloudOnly: boolean;",
        "};",
        "",
        "export type GeneratedRouteManifestEntry = {",
        "  path: string;",
        "  friendlyName: string;",
        "  analystVisible: boolean;",
        "  analystCloudVisible: boolean;",
        "  cloudPruned: boolean;",
        "  hideFilterBar: boolean;",
        "  compactFilterBar: boolean;",
        "  adminPageRoot: boolean;",
        "  cloudRawScanPrewarm: boolean;",
        "  cloudRollupPrewarm: boolean;",
        "  earlyHintsDuckdb: boolean;",
        "};",
        "",
        f"export const SERVICE_NAV_SPECS: readonly GeneratedServiceNavSpec[] = {json.dumps(service_nav, indent=2)};",
        "",
        f"export const SYSTEM_NAV_SPECS: readonly GeneratedSystemNavSpec[] = {json.dumps(system_nav, indent=2)};",
        "",
        f"export const CLOUD_PRUNED_NAV_HREFS = new Set<string>({json.dumps(cloud_pruned_nav, indent=2)});",
        "",
        f"export const CLOUD_PRUNED_ADMIN_HREFS = new Set<string>({json.dumps(cloud_pruned_admin, indent=2)});",
        "",
        f"export const ROUTE_FRIENDLY_NAMES: Record<string, string> = {json.dumps(friendly_names, indent=2)};",
        "",
        f"export const FILTER_VALUE_PAGE_LABELS: Record<string, string> = {json.dumps(filter_labels, indent=2)};",
        "",
        f"export const PLOTLY_PREWARM_PREFIXES = {json.dumps(plotly_prewarm)} as const;",
        "",
        f"export const MAP_PREWARM_PREFIXES = {json.dumps(map_prewarm)} as const;",
        "",
        f"export const HIDE_FILTER_BAR_PREFIXES = {json.dumps(hide_filter_bar)} as const;",
        "",
        f"export const COMPACT_FILTER_BAR_PREFIXES = {json.dumps(compact_filter_bar)} as const;",
        "",
        f"export const ADMIN_PAGE_PREFIXES = {json.dumps(admin_page_prefixes)} as const;",
        "",
        f"export const PUBLIC_PAGE_PREFIXES = {json.dumps(public_pages)} as const;",
        "",
        f"export const WIZARD_EXEMPT_PREFIXES = {json.dumps(wizard_exempt)} as const;",
        "",
        f"export const HIGH_SCALE_ANALYST_BLOCKED_PREFIXES = {json.dumps(hs_analyst_blocked)} as const;",
        "",
        f"export const CLOUD_ANALYST_BLOCKED_PREFIXES = {json.dumps(cloud_analyst_blocked)} as const;",
        "",
        f"export const CLOUD_RAW_SCAN_PREFIXES = {json.dumps(cloud_raw_scan)} as const;",
        "",
        f"export const CLOUD_ROLLUP_WORKER_PREFIXES = {json.dumps(cloud_rollup)} as const;",
        "",
        f"export const GENERATED_ROUTE_MANIFEST: readonly GeneratedRouteManifestEntry[] = {json.dumps(manifest, indent=2)};",
        "",
    ]
    return "\n".join(lines)


def render_static_export_policy(data: dict[str, Any]) -> str:
    routes: list[dict[str, Any]] = data["routes"]
    extra_prune = [str(p) for p in data.get("static_export_extra_prune_paths", [])]
    route_prune = _dedup([str(r["static_export_prune_path"]) for r in routes if r.get("static_export_prune_path")])
    tail = [
        p
        for p in extra_prune
        if p
        not in ("app/api", "app/js", "proxy.ts", "instrumentation.ts", "lib/proxy.test.ts", "lib/networkTrust.test.ts")
    ]
    head = [
        p
        for p in extra_prune
        if p in ("app/api", "app/js", "proxy.ts", "instrumentation.ts", "lib/proxy.test.ts", "lib/networkTrust.test.ts")
    ]
    prune_paths = _dedup([*head, *route_prune, *tail])
    auth_routes = _dedup([r["path"] for r in routes if r.get("auth_route")])
    early_hints = sorted({r["path"] for r in routes if r.get("early_hints_duckdb")})
    payload = {
        "prunePaths": prune_paths,
        "authenticationRoutes": auth_routes,
        "earlyHintsDuckdbRoutes": early_hints,
    }
    return json.dumps(payload, indent=2) + "\n"


def _rust_str_array(name: str, values: list[str]) -> str:
    items = "\n".join(f'    "{value}",' for value in values)
    return f"pub const {name}: &[&str] = &[\n{items}\n];"


def render_routes_rust(data: dict[str, Any]) -> str:
    routes: list[dict[str, Any]] = data["routes"]
    site_routes = [r["path"] for r in routes if r.get("analytics_site_route")]
    admin_roots = [r["path"] for r in routes if r.get("admin_page_root")]
    unauth_static = [r["path"] for r in routes if r.get("cloud_unauthenticated_static")]
    setup_pages = [r["path"] for r in routes if r.get("setup_page")]
    legacy_auth = [r["path"] for r in routes if r.get("legacy_auth_redirect")]
    known_segments = sorted({seg for r in routes for seg in str(r["path"]).split("/") if seg})
    blocks = [
        "// Generated by scripts/generate_route_catalog.py from catalog_data/routes.json. Do not edit.",
        "",
        _rust_str_array("ANALYTICS_SITE_ROUTES", site_routes),
        "",
        _rust_str_array("ADMIN_PAGE_ROOTS", admin_roots),
        "",
        _rust_str_array("UNAUTHENTICATED_STATIC_ROUTES", unauth_static),
        "",
        _rust_str_array("SETUP_PAGE_ROUTES", setup_pages),
        "",
        _rust_str_array("LEGACY_AUTH_REDIRECT_ROUTES", legacy_auth),
        "",
        _rust_str_array("KNOWN_ROUTE_SEGMENTS", known_segments),
        "",
    ]
    rendered = "\n".join(blocks)
    return subprocess.run(
        ["rustfmt", "--edition", "2021"],
        input=rendered,
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def render_vcl_routes_block(data: dict[str, Any]) -> str:
    routes: list[dict[str, Any]] = data["routes"]
    extra_pass = [str(p) for p in data.get("vcl_extra_pass_prefixes", [])]
    pass_auth = _dedup([*extra_pass, *(r["path"].lstrip("/") for r in routes if r.get("vcl_mode") == "pass_auth")])
    public_shell = _dedup([r["path"].lstrip("/") for r in routes if r.get("vcl_mode") == "public_shell"])
    admin_shell = _dedup([r["path"].lstrip("/") for r in routes if r.get("vcl_mode") == "admin_shell"])
    return "\n".join(
        [
            "  #ROUTES_BEGIN",
            f'  if (req.url.path ~ "^/({"|".join(pass_auth)})(\\.(html|txt)|/|$)") {{',
            "    return(pass);",
            "  }",
            "  # Compute serves these static shells to everyone; the APIs enforce data access.",
            f'  if (req.url.path ~ "^/({"|".join(public_shell)})(\\.(html|txt)|/|$)") {{',
            "    set req.url = req.url.path;",
            "    return(lookup);",
            "  }",
            f'  if (req.url.path ~ "^/({"|".join(admin_shell)})(\\.(html|txt)|/|$)") {{',
            '    if (req.http.x-fla-shell == "admin") {',
            "      set req.url = req.url.path;",
            "      return(lookup);",
            "    }",
            "    return(pass);",
            "  }",
            "  #ROUTES_END",
        ]
    )


def render_vcl_file(data: dict[str, Any], vcl_text: str) -> str:
    routes: list[dict[str, Any]] = data["routes"]
    extra_pass = [str(p) for p in data.get("vcl_extra_pass_prefixes", [])]
    pass_auth = _dedup([r["path"].lstrip("/") for r in routes if r.get("vcl_mode") == "pass_auth"])
    ratelimit_pass = _dedup(
        [
            *pass_auth,
            *(r["path"].lstrip("/") for r in routes if r.get("vcl_ratelimit_pass")),
            *reversed(extra_pass),
        ]
    )
    admin_roots = _dedup([r["path"].lstrip("/") for r in routes if r.get("admin_page_root")])
    unauth_static = _dedup([r["path"].lstrip("/") for r in routes if r.get("cloud_unauthenticated_static")])
    fetch_pass = _dedup([*extra_pass, *pass_auth, *admin_roots])
    cloud_catalog = json.loads(CLOUD_CATALOG_JSON_PATH.read_text(encoding="utf-8"))
    fos_regions = list((cloud_catalog.get("fos_regions") or {}).keys())
    if not fos_regions:
        raise ValueError(f"Missing fos_regions in {CLOUD_CATALOG_JSON_PATH}")

    replacements: list[tuple[re.Pattern[str], str, str]] = [
        (_VCL_ROUTES_BLOCK_RE, render_vcl_routes_block(data), "#ROUTES_BEGIN / #ROUTES_END"),
        (
            _VCL_RATELIMIT_BLOCK_RE,
            "\n".join(
                [
                    "      #ROUTES_RATELIMIT_BEGIN",
                    f'      req.url.path ~ "^/+({"|".join(ratelimit_pass)})(\\.(html|txt)|/|$)" ||',
                    "      #ROUTES_RATELIMIT_END",
                ]
            ),
            "#ROUTES_RATELIMIT_BEGIN / #ROUTES_RATELIMIT_END",
        ),
        (
            _VCL_ADMIN_1_BLOCK_RE,
            "\n".join(
                [
                    "      #ROUTES_ADMIN_1_BEGIN",
                    f'      req.url.path ~ "^/({"|".join(admin_roots)})(\\.(html|txt)|/|$)" &&',
                    "      #ROUTES_ADMIN_1_END",
                ]
            ),
            "#ROUTES_ADMIN_1_BEGIN / #ROUTES_ADMIN_1_END",
        ),
        (
            _VCL_UNAUTH_STATIC_BLOCK_RE,
            "\n".join(
                [
                    "    #ROUTES_UNAUTH_STATIC_BEGIN",
                    f'    req.url.path ~ "^/({"|".join(unauth_static)})(/|$)" ||',
                    "    #ROUTES_UNAUTH_STATIC_END",
                ]
            ),
            "#ROUTES_UNAUTH_STATIC_BEGIN / #ROUTES_UNAUTH_STATIC_END",
        ),
        (
            _VCL_ADMIN_2_BLOCK_RE,
            "\n".join(
                [
                    "    #ROUTES_ADMIN_2_BEGIN",
                    f'    req.url.path ~ "^/({"|".join(admin_roots)})(\\.(html|txt)|/|$)" &&',
                    "    #ROUTES_ADMIN_2_END",
                ]
            ),
            "#ROUTES_ADMIN_2_BEGIN / #ROUTES_ADMIN_2_END",
        ),
        (
            _VCL_FETCH_PASS_BLOCK_RE,
            "\n".join(
                [
                    "    #ROUTES_FETCH_PASS_BEGIN",
                    f'    req.url.path ~ "^/({"|".join(fetch_pass)})(\\.(html|txt)|/|$)" ||',
                    "    #ROUTES_FETCH_PASS_END",
                ]
            ),
            "#ROUTES_FETCH_PASS_BEGIN / #ROUTES_FETCH_PASS_END",
        ),
        (
            _VCL_FOS_REGIONS_BLOCK_RE,
            "\n".join(
                [
                    "      #FOS_REGIONS_BEGIN",
                    f'      if (req.http.x-fla-fos-region !~ "^({"|".join(fos_regions)})$") {{',
                    '        error 621 "Not Found";',
                    "      }",
                    "      #FOS_REGIONS_END",
                ]
            ),
            "#FOS_REGIONS_BEGIN / #FOS_REGIONS_END",
        ),
    ]
    out = vcl_text
    for pattern, block, label in replacements:
        if not pattern.search(out):
            raise ValueError(f"Missing {label} block in {VCL_PATH}")

        def _replace(_m: re.Match[str], b: str = block) -> str:
            return b

        out = pattern.sub(_replace, out, count=1)
    return out


def sync_all(*, check: bool = False) -> list[Path]:
    data = load_route_catalog()
    validate_route_catalog(data)
    targets: list[tuple[Path, str]] = [
        (TS_PATH, render_routes_ts(data)),
        (STATIC_EXPORT_POLICY_PATH, render_static_export_policy(data)),
        (RUST_PATH, render_routes_rust(data)),
        (VCL_PATH, render_vcl_file(data, VCL_PATH.read_text(encoding="utf-8"))),
    ]
    drifted: list[Path] = []
    for path, desired in targets:
        current = path.read_text(encoding="utf-8") if path.is_file() else ""
        if current != desired:
            drifted.append(path)
            if not check:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(desired, encoding="utf-8")
    return drifted


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Fail if generated route files are out of date.")
    args = parser.parse_args(argv)
    drifted = sync_all(check=args.check)
    if args.check and drifted:
        rel = ", ".join(str(p.relative_to(ROOT)) for p in drifted)
        print(f"Route catalog artifacts out of sync: {rel}", file=sys.stderr)
        print("Run: uv run python scripts/generate_route_catalog.py", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
