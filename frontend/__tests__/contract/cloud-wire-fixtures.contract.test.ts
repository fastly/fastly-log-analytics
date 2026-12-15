// @vitest-environment node
import { readdirSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { getResponseSchema, type OpenApiSpec, validateValueAgainstSchema } from "./openapi-schema";

const REPO_ROOT = resolve(__dirname, "../../..");
const WIRE_DIR = resolve(REPO_ROOT, "compute/cloud/tests/fixtures/wire");
const CLOUD_SPEC: OpenApiSpec = JSON.parse(
  readFileSync(resolve(REPO_ROOT, "frontend/lib/cloud-engine/cloud-openapi.json"), "utf8"),
);

const SCORING = "/api/services/{service_id}/scoring";

const FIXTURE_OPERATIONS: Record<string, { method: string; path: string }> = {
  get_rum_versions: { method: "GET", path: "/api/rum/versions" },
  get_auth_session: { method: "GET", path: "/api/auth/session" },
  get_admin_operational_logging: { method: "GET", path: "/api/admin/operational-logging" },
  patch_admin_operational_logging: { method: "PATCH", path: "/api/admin/operational-logging" },
  get_admin_usage_logged_traffic: { method: "GET", path: "/api/admin/usage/logged-traffic" },
  get_scoring_status: { method: "GET", path: `${SCORING}/status` },
  get_scoring_config: { method: "GET", path: `${SCORING}/config` },
  get_scoring_threshold: { method: "GET", path: `${SCORING}/threshold` },
  get_scoring_enforce_threshold: { method: "GET", path: `${SCORING}/enforce-threshold` },
  get_scoring_l2_enforce: { method: "GET", path: `${SCORING}/l2-enforce` },
  get_scoring_exclude_regex: { method: "GET", path: `${SCORING}/exclude-regex` },
  get_scoring_enforce_status_code: { method: "GET", path: `${SCORING}/enforce-status-code` },
  get_scoring_labels: { method: "GET", path: `${SCORING}/labels` },
  get_scoring_audit: { method: "GET", path: `${SCORING}/audit` },
};

function fixture(name: string): unknown {
  return JSON.parse(readFileSync(resolve(WIRE_DIR, `${name}.json`), "utf8"));
}

describe("Cloud wire fixtures match cloud-openapi.json", () => {
  it("maps every Rust wire fixture to a Cloud spec operation", () => {
    const files = readdirSync(WIRE_DIR)
      .filter((f) => f.endsWith(".json"))
      .map((f) => f.slice(0, -".json".length))
      .sort();
    expect(files).toEqual(Object.keys(FIXTURE_OPERATIONS).sort());
  });

  const schemed = Object.entries(FIXTURE_OPERATIONS).filter(
    ([, op]) => getResponseSchema(CLOUD_SPEC, op.method, op.path) !== null,
  );

  it.each(schemed)("%s validates against its 200 response schema", (name, op) => {
    const schema = getResponseSchema(CLOUD_SPEC, op.method, op.path)!;
    expect(
      validateValueAgainstSchema(CLOUD_SPEC, fixture(name), schema, `${op.method} ${op.path}`, { closedObjects: true }),
    ).toEqual([]);
  });

  it("lists the fixtures whose operation declares no 200 JSON schema", () => {
    const unschemed = Object.keys(FIXTURE_OPERATIONS).filter((name) => !schemed.some(([n]) => n === name));
    expect(unschemed).toEqual([
      "get_scoring_status",
      "get_scoring_config",
      "get_scoring_threshold",
      "get_scoring_enforce_threshold",
      "get_scoring_l2_enforce",
      "get_scoring_exclude_regex",
      "get_scoring_enforce_status_code",
      "get_scoring_labels",
      "get_scoring_audit",
    ]);
  });
});
