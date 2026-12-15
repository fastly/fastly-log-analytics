import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { SERVICE_NAV_SPECS, SYSTEM_NAV_SPECS } from "@/lib/generated/routes.generated";

const frontendRoot = join(__dirname, "../../..");
const computeCloudSrc = join(frontendRoot, "../compute/cloud/src");
const read = (rel: string) => readFileSync(join(frontendRoot, rel), "utf8");

describe("analyst and admin page access", () => {
  it("keeps Data Management and Usage & Cost admin-only in nav config", () => {
    const dataMgmt = SERVICE_NAV_SPECS.find((item) => item.href === "/logs");
    const usage = SERVICE_NAV_SPECS.find((item) => item.href === "/usage");
    const admin = SYSTEM_NAV_SPECS.find((item) => item.href === "/admin");
    expect(dataMgmt?.name).toBe("Data Management");
    expect(dataMgmt?.analystVisible).toBe(false);
    expect(usage?.name).toBe("Usage & Cost");
    expect(usage?.analystVisible).toBe(false);
    expect(admin?.name).toBe("Admin");
    expect(admin?.analystVisible).toBe(false);
    expect(read("components/AppLayoutChrome.tsx")).toContain("getSystemNavigation");
  });

  it("redacts user and invite ids in Compute request.end logs and maps analyst-no-pii to analyst_masked", () => {
    const main = readFileSync(join(computeCloudSrc, "main.rs"), "utf8");
    expect(main).toContain("fn safe_path");
    expect(main).toContain('"/api/admin/users/:id"');
    expect(main).toContain('"/api/admin/invites/:id"');

    const auth = readFileSync(join(computeCloudSrc, "auth/mod.rs"), "utf8");
    expect(auth).toContain('"analyst-no-pii"');
    expect(auth).toContain('Self::AnalystNoPii => "analyst_masked"');
  });
});
