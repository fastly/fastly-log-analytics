/**
 * @vitest-environment jsdom
 */
import { describe, expect, it } from "vitest";
import { NAV_ICONS, friendlyPageName } from "@/components/AppLayoutChrome";
import { CLOUD_ROLLUP_WORKER_PREFIXES, matchesCloudRoute } from "@/lib/cloud-engine/boot-routes";
import {
  ROUTE_FRIENDLY_NAMES,
  SERVICE_NAV_SPECS,
  SYSTEM_NAV_SPECS,
} from "@/lib/generated/routes.generated";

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
});
