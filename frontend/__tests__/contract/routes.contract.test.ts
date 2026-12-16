/**
 * @vitest-environment jsdom
 */
import { describe, expect, it } from "vitest";
import { NAV_ICONS, friendlyPageName } from "@/components/AppLayoutChrome";
import { CLOUD_ROLLUP_WORKER_PREFIXES, matchesCloudRoute } from "@/lib/cloud-engine/boot-routes";
import { SECURITY_DIMENSION_BREAKDOWNS } from "@/lib/cloud-engine/security";
import { SCORING_OPTIONAL_COLUMNS } from "@/lib/cloud-engine/sessions";
import {
  areCatalogRequirementsMet,
  GENERATED_CLOUD_IP_SKETCH_FIELDS,
  GENERATED_CLOUD_REQUEST_DUCKDB_TYPES,
  GENERATED_CLOUD_SUMMARY_FIELDS,
  GENERATED_FIELD_GROUP_LABELS,
  GENERATED_SCORING_ATTACH_FIELDS,
  GENERATED_VIRTUAL_CSV_COLUMNS,
  GENERATED_VIRTUAL_FIELD_PREREQS,
  GENERATED_WIDGET_PREREQS,
} from "@/lib/generated/catalogMeta.generated";
import {
  ADMIN_PAGE_PREFIXES,
  COMPACT_FILTER_BAR_PREFIXES,
  GENERATED_ROUTE_MANIFEST,
  ROUTE_FRIENDLY_NAMES,
  SERVICE_NAV_SPECS,
  SYSTEM_NAV_SPECS,
} from "@/lib/generated/routes.generated";
import { SECURITY_SSR_SECTIONS } from "@/lib/ssr/upstream";
import { readFileSync } from "node:fs";
import path from "node:path";

describe("generated route catalog contracts", () => {
  it("maps every generated navigation icon name to a valid component", () => {
    for (const item of [...SERVICE_NAV_SPECS, ...SYSTEM_NAV_SPECS]) {
      expect(NAV_ICONS[item.icon], `Missing NAV_ICONS entry for ${item.icon}`).toBeDefined();
    }
  });

  it("includes /streaming rather than /cmcd in CLOUD_ROLLUP_WORKER_PREFIXES", () => {
    expect(matchesCloudRoute("/streaming", CLOUD_ROLLUP_WORKER_PREFIXES)).toBe(true);
    expect(matchesCloudRoute("/cmcd", CLOUD_ROLLUP_WORKER_PREFIXES)).toBe(false);
  });

  it("provides friendly names for High-Scale and Admin subpages", () => {
    expect(ROUTE_FRIENDLY_NAMES["/high-scale/request-facts"]).toBe("Request Facts");
    expect(friendlyPageName("/high-scale/request-facts")).toBe("Request Facts");
    expect(friendlyPageName("/admin/share")).toBe("Dashboard Sharing");
    expect(friendlyPageName("/admin/usage-log")).toBe("Usage Log");
    expect(friendlyPageName("/admin/rum")).toBe("RUM Admin");
    expect(friendlyPageName("/admin/session-scoring")).toBe("Session Scoring");
  });

  it("exports compact filter bar, admin page prefixes, and complete route manifest", () => {
    expect(COMPACT_FILTER_BAR_PREFIXES).toContain("/usage");
    expect(ADMIN_PAGE_PREFIXES).toContain("/admin");
    expect(ADMIN_PAGE_PREFIXES).toContain("/logs");
    expect(GENERATED_ROUTE_MANIFEST.length).toBeGreaterThanOrEqual(SERVICE_NAV_SPECS.length);
  });

  it("keeps security breakdown specs synchronized with cloud catalog summaries and SSR seed key", () => {
    const sketchSet = new Set(GENERATED_CLOUD_IP_SKETCH_FIELDS);
    const summarySet = new Set(GENERATED_CLOUD_SUMMARY_FIELDS);
    for (const spec of Object.values(SECURITY_DIMENSION_BREAKDOWNS)) {
      expect(summarySet.has(spec.field), `${spec.field} must be in GENERATED_CLOUD_SUMMARY_FIELDS`).toBe(true);
      expect(
        spec.field in GENERATED_CLOUD_REQUEST_DUCKDB_TYPES,
        `${spec.field} must be a valid DuckDB request field`,
      ).toBe(true);
      if (spec.includeUniqIp) {
        expect(sketchSet.has(spec.field), `${spec.field} needs cloud_ip_sketch=True in catalog.py`).toBe(true);
      }
    }

    const securityPageSrc = readFileSync(path.resolve(__dirname, "../../app/security/page.tsx"), "utf8");
    expect(securityPageSrc).toContain(`keyParts: [SECURITY_SSR_DEFAULTS.bucketSeconds, false]`);
    expect(SECURITY_SSR_SECTIONS).not.toContain("proxies");
  });

  it("derives virtual field prerequisites and scoring attach columns from catalog metadata", () => {
    for (const virtualKey of Object.keys(GENERATED_VIRTUAL_CSV_COLUMNS)) {
      expect(GENERATED_VIRTUAL_FIELD_PREREQS).toHaveProperty(virtualKey);
    }
    expect(Object.keys(SCORING_OPTIONAL_COLUMNS).sort()).toEqual(
      GENERATED_SCORING_ATTACH_FIELDS.map((f) => f.name)
        .filter((name) => name !== "edge_matrix_version")
        .sort(),
    );
  });

  it("evaluates declarative widget prerequisites and group labels", () => {
    expect(GENERATED_FIELD_GROUP_LABELS.A).toBe("Request Identity");
    expect(GENERATED_FIELD_GROUP_LABELS.L).toBe("Origin Metrics");

    expect(areCatalogRequirementsMet("origin_pop_latency", (id) => id === "ottfb")).toBe(false);
    expect(areCatalogRequirementsMet("origin_pop_latency", (id) => id === "ottfb" || id === "pop")).toBe(true);
    expect(areCatalogRequirementsMet("security_tls_fingerprints", (id) => id === "ja4")).toBe(false);
    expect(areCatalogRequirementsMet("security_tls_fingerprints", (id) => id === "tls_ciphers_sha")).toBe(true);
    expect(areCatalogRequirementsMet("dashboard_metric_req_size", (id) => id === "req_bytes")).toBe(false);
    expect(areCatalogRequirementsMet("dashboard_metric_req_size", (id) => ["req_bytes", "req_header_bytes"].includes(id))).toBe(true);
    expect(areCatalogRequirementsMet("security_tls_fingerprints", () => false)).toBe(false);
    expect(areCatalogRequirementsMet("unknown_widget_id", () => false)).toBe(true);

    for (const [widgetId, spec] of Object.entries(GENERATED_WIDGET_PREREQS)) {
      expect(
        (spec.required_fields?.length ?? 0) + (spec.required_any_fields?.length ?? 0),
        `${widgetId} must declare at least one field`,
      ).toBeGreaterThan(0);
      for (const grp of spec.required_groups ?? []) {
        expect(GENERATED_FIELD_GROUP_LABELS).toHaveProperty(grp);
      }
    }
  });
});
