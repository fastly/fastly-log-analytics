// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import scoringDefaults from "../../../catalog_data/scoring_defaults.json";
import { cloudScoringControlBridge } from "./scoring-bridge";
import { resetCloudMetadataCache, seedCloudMetadata } from "./metadata-cache";
import { cloudScoringPreflight, invalidateScoringLabelsCache } from "./scoring-reads";
import * as scoringTrain from "./scoring-train";

describe("cloudScoringControlBridge", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("returns null for non-scoring paths, scan GET routes, and SSE job actions", async () => {
    expect(await cloudScoringControlBridge(new Request("http://localhost/api/sessions"))).toBeNull();
    expect(
      await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/analytics")),
    ).toBeNull();
    expect(
      await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/threshold-preview")),
    ).toBeNull();
    expect(
      await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/sessions/abc/events")),
    ).toBeNull();
    expect(
      await cloudScoringControlBridge(
        new Request("http://localhost/api/services/svc-1/scoring/enable", { method: "POST", body: "{}" }),
      ),
    ).toBeNull();
    expect(
      await cloudScoringControlBridge(
        new Request("http://localhost/api/services/svc-1/scoring/disable", { method: "POST", body: "{}" }),
      ),
    ).toBeNull();
    expect(
      await cloudScoringControlBridge(
        new Request("http://localhost/api/services/svc-1/scoring/teardown", { method: "POST", body: "{}" }),
      ),
    ).toBeNull();
  });

  it("falls back to the shared scoring_defaults.json values", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({})));
    const { default: code, min, max } = scoringDefaults.enforce_status_code;
    const base = "http://localhost/api/services/svc-1/scoring";

    const regex = await cloudScoringControlBridge(new Request(`${base}/exclude-regex`));
    expect(await regex?.json()).toMatchObject({
      default: scoringDefaults.default_asset_ext_regex,
      effective: scoringDefaults.default_asset_ext_regex,
      is_default: true,
    });

    const status = await cloudScoringControlBridge(new Request(`${base}/enforce-status-code`));
    expect(await status?.json()).toEqual({ current: code, default: code, effective: code, min, max, is_default: true });

    const putRegex = await cloudScoringControlBridge(
      new Request(`${base}/exclude-regex`, { method: "PUT", body: JSON.stringify({ regex: "" }) }),
    );
    expect(await putRegex?.json()).toMatchObject({ effective_regex: scoringDefaults.default_asset_ext_regex, is_default: true });

    const putCode = await cloudScoringControlBridge(
      new Request(`${base}/enforce-status-code`, { method: "PUT", body: "{}" }),
    );
    expect(await putCode?.json()).toMatchObject({ effective_status_code: code, is_default: true });
  });

  it("flattens GET /status scoring fields onto top level", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          service_id: "svc-1",
          enabled: true,
          scoring: {
            scoring_service_id: "scorer-123",
            scoring_service_name: "fla-scorer-svc-1",
            scoring_domain: "scorer.example.com",
            matrix_version: "2026-11-27-01",
            enabled_at: "2026-11-27T10:00:00Z",
            scoring_active_version: 4,
            scoring_activated_at: "2026-11-27T10:01:00Z",
          },
        }),
      ),
    );

    const res = await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/status"));
    expect(res?.status).toBe(200);
    expect(await res?.json()).toMatchObject({
      enabled: true,
      scoring_service_id: "scorer-123",
      scoring_service_name: "fla-scorer-svc-1",
      scoring_domain: "scorer.example.com",
      matrix_version: "2026-11-27-01",
      enabled_at: "2026-11-27T10:00:00Z",
      scoring_active_version: 4,
      scoring_activated_at: "2026-11-27T10:01:00Z",
    });
  });

  it("translates GET /config, GET/PUT/validate exclude-regex, enforce-threshold, enforce-status-code, and rotate-key", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = (init?.method ?? "GET").toUpperCase();
      if (url.endsWith("/scoring/config")) {
        return Response.json({
          status: {
            enabled: true,
            scoring: { scoring_service_id: "scorer-1", matrix_version: "v1" },
          },
          threshold: { threshold: 75 },
          enforce_threshold: { enforce_threshold: 80 },
          exclude_regex: { exclude_url_regex: "", effective_regex: "^/static" },
          enforce_status_code: { status_code: 403 },
        });
      }
      if (url.endsWith("/scoring/exclude-regex") && method === "GET") {
        return Response.json({
          exclude_url_regex: "^/health$",
          effective_regex: "^/health$",
          is_default: false,
        });
      }
      if (url.includes("/scoring/exclude-regex?") && method === "PUT") {
        expect(url).toContain("confirm=true");
        const parsed = JSON.parse(String(init?.body ?? "{}"));
        expect(parsed).toEqual({ exclude_url_regex: "^/api/" });
        return Response.json({ ok: true, exclude_url_regex: "^/api/", effective_regex: "^/api/" });
      }
      if (url.endsWith("/scoring/exclude-regex/validate") && method === "POST") {
        const parsed = JSON.parse(String(init?.body ?? "{}"));
        expect(parsed).toEqual({ exclude_url_regex: "^/ok" });
        return Response.json({ valid: true, cleaned: "^/ok", effective_regex: "^/ok" });
      }
      if (url.endsWith("/scoring/enforce-threshold") && method === "GET") {
        return Response.json({ enforce_threshold: 85 });
      }
      if (url.includes("/scoring/enforce-threshold?") && method === "PUT") {
        expect(url).toContain("confirm=true");
        const parsed = JSON.parse(String(init?.body ?? "{}"));
        expect(parsed).toEqual({ enforce_threshold: null });
        return Response.json({ ok: true, enforce_threshold: null });
      }
      if (url.includes("/scoring/enforce-status-code?") && method === "PUT") {
        expect(url).toContain("confirm=true");
        const parsed = JSON.parse(String(init?.body ?? "{}"));
        expect(parsed).toEqual({ status_code: 429 });
        return Response.json({ ok: true, status_code: 429 });
      }
      if (url.includes("/scoring/rotate-key?") && method === "POST") {
        expect(url).toContain("confirm=true");
        return Response.json({ ok: true, message: "AES-256 cookie key rotated." });
      }
      return Response.json({}, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    const cfgRes = await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/config"));
    expect(await cfgRes?.json()).toMatchObject({
      status: { scoring_service_id: "scorer-1", matrix_version: "v1" },
      exclude_regex: { current: "", effective: "^/static", is_default: true },
      enforce_status_code: { current: 403, default: 429, effective: 403, min: 400, max: 599, is_default: false },
      threshold: { threshold: 75, enforced: true },
    });

    const getRegex = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/exclude-regex"),
    );
    expect(await getRegex?.json()).toMatchObject({
      current: "^/health$",
      effective: "^/health$",
      is_default: false,
    });

    const putRegex = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/exclude-regex", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ regex: "^/api/" }),
      }),
    );
    expect(await putRegex?.json()).toMatchObject({
      ok: true,
      effective_regex: "^/api/",
      is_default: false,
      lint_warnings: [],
    });

    const valRegex = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/exclude-regex/validate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ regex: "^/ok" }),
      }),
    );
    expect(await valRegex?.json()).toEqual({
      ok: true,
      lint_warnings: [],
      error: null,
      reason: null,
      cleaned: "^/ok",
      effective_regex: "^/ok",
    });

    const getThresh = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/enforce-threshold"),
    );
    expect(await getThresh?.json()).toEqual({ threshold: 85, enforced: true, key: "enforce_threshold" });

    const putThresh = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/enforce-threshold", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ threshold: null }),
      }),
    );
    expect(await putThresh?.json()).toMatchObject({ ok: true, threshold: null, enforced: false });

    const putCode = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/enforce-status-code", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ status_code: null }),
      }),
    );
    expect(await putCode?.json()).toMatchObject({ ok: true, effective_status_code: 429, is_default: true });

    const rotRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/rotate-key", { method: "POST" }),
    );
    const rotBody = await rotRes?.json();
    expect(rotBody).toMatchObject({
      ok: true,
      message: "AES-256 cookie key rotated.",
      previous_key_grace: true,
    });
    expect(typeof rotBody.rotated_at).toBe("string");
  });

  it("maps labels (edge_sid <-> sid, created_by <-> flagged_by, neutral count) and audit entries", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        const method = (init?.method ?? "GET").toUpperCase();
        if (url.endsWith("/scoring/labels") && method === "GET") {
          return Response.json({
            labels: [
              { id: "l1", edge_sid: "sid-1", label: "good", created_by: "alice", notes: "" },
              { id: "l2", edge_sid: "sid-2", label: "neutral", created_by: "bob", notes: "hmm" },
            ],
            counts: { good: 1, bad: 0, total: 2 },
          });
        }
        if (url.endsWith("/scoring/labels") && method === "POST") {
          const sent = JSON.parse(String(init?.body ?? "{}"));
          expect(sent).toMatchObject({ edge_sid: "sid-3", label: "bad", created_by: "admin" });
          return Response.json({
            ok: true,
            label: { id: "l3", edge_sid: "sid-3", label: "bad", created_by: "admin", notes: "bot" },
          });
        }
        if (url.endsWith("/scoring/labels/l3") && method === "PATCH") {
          return Response.json({
            ok: true,
            label: { id: "l3", edge_sid: "sid-3", label: "good", created_by: "admin", notes: "ok" },
          });
        }
        if (url.endsWith("/scoring/labels/l3") && method === "DELETE") {
          return Response.json({ ok: true });
        }
        if (url.includes("/scoring/audit") && method === "GET") {
          return Response.json({
            entries: [{ timestamp: "2026-11-27T12:00:00Z", action: "key_rotated", actor: "admin", details: {} }],
          });
        }
        return Response.json({}, { status: 404 });
      }),
    );

    const listRes = await cloudScoringControlBridge(new Request("http://localhost/api/services/svc-1/scoring/labels"));
    expect(await listRes?.json()).toEqual({
      labels: [
        { id: "l1", service_id: "svc-1", sid: "sid-1", label: "good", flagged_by: "alice", notes: "" },
        { id: "l2", service_id: "svc-1", sid: "sid-2", label: "neutral", flagged_by: "bob", notes: "hmm" },
      ],
      counts: { good: 1, bad: 0, neutral: 1 },
    });

    const createRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sid: "sid-3", label: "bad", notes: "bot", flagged_by: "admin" }),
      }),
    );
    expect(await createRes?.json()).toMatchObject({ id: "l3", sid: "sid-3", label: "bad", flagged_by: "admin" });

    const patchRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels/l3", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ label: "good", notes: "ok" }),
      }),
    );
    expect(await patchRes?.json()).toMatchObject({ id: "l3", sid: "sid-3", label: "good", notes: "ok" });

    const delRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels/l3", { method: "DELETE" }),
    );
    expect(await delRes?.json()).toEqual({ status: "deleted", id: "l3" });

    const auditRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/audit?limit=50"),
    );
    expect(await auditRes?.json()).toEqual({
      audit: [{ id: 1, timestamp: "2026-11-27T12:00:00Z", action: "key_rotated", actor: "admin", details: {} }],
      limit: 50,
    });
  });

  it("runs retrainCloudScoring for OpenAPI POST /retrain and returns ScoringRetrainResponse, while passing through matrix payloads", async () => {
    const spy = vi.spyOn(scoringTrain, "retrainCloudScoring").mockResolvedValue({
      ok: true,
      version: "2026-11-27-001",
      kv_pushed: true,
      auc_against_labels: 0.91,
      stats: {
        sessions_in: 100,
        sessions_kept: 80,
        sessions_dropped_short: 12,
        sessions_dropped_fast: 8,
        transitions: 350,
        routes_seen: 24,
      },
    });

    const res = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/retrain?since_days=14", { method: "POST" }),
    );
    expect(spy).toHaveBeenCalledWith("svc-1", expect.objectContaining({ sinceDays: 14 }));
    expect(await res?.json()).toMatchObject({
      ok: true,
      matrix_version: "2026-11-27-001",
      since_days: 14,
      sessions_trained_on: 80,
      transitions: 350,
      vocab_size: 24,
      rejected: { too_few_events: 12, too_fast: 8, kept: 80, routes_seen: 24 },
      auc_against_labels: { auc: 0.91, threshold: 0.85, passed: true },
      default_min_auc: 0.85,
      local_matrix_saved: false,
      fos_matrix_published: true,
      matrix_kv_written: true,
      deploy_hint: null,
    });

    const passthrough = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/retrain", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ matrix: { version: "v1" } }),
      }),
    );
    expect(passthrough).toBeNull();
  });

  it("invalidates cached scoring labels after successful POST, PATCH, and DELETE label mutations", async () => {
    resetCloudMetadataCache();
    invalidateScoringLabelsCache();
    seedCloudMetadata(
      "/api/services",
      JSON.stringify({ services: [{ service_id: "svc-1", active_log_field_ids: ["edge_score"] }] }),
    );
    let labelGets = 0;
    let labelsPayload = [{ id: "l1", edge_sid: "sid-1", label: "good", created_by: "admin" }];
    let failPost = false;

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        const method = (init?.method ?? "GET").toUpperCase();
        if (url.endsWith("/scoring/labels") && method === "GET") {
          labelGets += 1;
          return Response.json({ labels: labelsPayload });
        }
        if (url.endsWith("/scoring/labels") && method === "POST") {
          if (failPost) return Response.json({ error: "boom" }, { status: 500 });
          labelsPayload = [
            ...labelsPayload,
            { id: "l2", edge_sid: "sid-2", label: "bad", created_by: "admin" },
          ];
          return Response.json({ ok: true, label: labelsPayload[1] });
        }
        if (url.endsWith("/scoring/labels/l1") && method === "PATCH") {
          labelsPayload = [{ ...labelsPayload[0], label: "bad" }, labelsPayload[1]];
          return Response.json({ ok: true, label: labelsPayload[0] });
        }
        if (url.endsWith("/scoring/labels/l1") && method === "DELETE") {
          labelsPayload = [labelsPayload[1]];
          return Response.json({ ok: true });
        }
        return Response.json({}, { status: 404 });
      }),
    );

    const evalReq = () => new Request("http://localhost/api/services/svc-1/scoring/evaluation");
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 1, n_bad: 0 });
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 1, n_bad: 0 });
    expect(labelGets).toBe(1);

    await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sid: "sid-2", label: "bad" }),
      }),
    );
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 1, n_bad: 1 });
    expect(labelGets).toBe(2);

    await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels/l1", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ label: "bad" }),
      }),
    );
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 0, n_bad: 2 });
    expect(labelGets).toBe(3);

    await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels/l1", { method: "DELETE" }),
    );
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 0, n_bad: 1 });
    expect(labelGets).toBe(4);

    failPost = true;
    await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sid: "sid-3", label: "good" }),
      }),
    );
    expect(await (await cloudScoringPreflight(evalReq()))?.json()).toMatchObject({ n_good: 0, n_bad: 1 });
    expect(labelGets).toBe(4);
    invalidateScoringLabelsCache();
    resetCloudMetadataCache();
  });

  it("shares the scoring labels cache between GET /labels and scoring preflight reads and preserves HTTP error status", async () => {
    invalidateScoringLabelsCache();
    resetCloudMetadataCache();
    seedCloudMetadata("/api/services", JSON.stringify({
      services: [{ service_id: "svc-1", active_log_field_ids: ["edge_score"] }],
    }));
    let labelGets = 0;
    let failGet = false;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (url.endsWith("/scoring/labels")) {
          labelGets += 1;
          if (failGet) {
            return Response.json({ error: "forbidden" }, { status: 403 });
          }
          return Response.json({
            labels: [{ id: "l1", edge_sid: "sid-1", label: "good", created_by: "alice", notes: "ok" }],
          });
        }
        return Response.json({}, { status: 404 });
      }),
    );

    const listRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels"),
    );
    expect(listRes?.status).toBe(200);
    expect(await listRes?.json()).toEqual({
      labels: [{ id: "l1", service_id: "svc-1", sid: "sid-1", label: "good", flagged_by: "alice", notes: "ok" }],
      counts: { good: 1, bad: 0, neutral: 0 },
    });

    const evalRes = await cloudScoringPreflight(
      new Request("http://localhost/api/services/svc-1/scoring/evaluation"),
    );
    expect(evalRes?.status).toBe(200);
    expect(await evalRes?.json()).toMatchObject({ n_good: 1, n_bad: 0 });
    expect(labelGets).toBe(1);

    invalidateScoringLabelsCache("svc-1");
    failGet = true;
    const errRes = await cloudScoringControlBridge(
      new Request("http://localhost/api/services/svc-1/scoring/labels"),
    );
    expect(errRes?.status).toBe(403);
    expect(await errRes?.json()).toEqual({ error: "forbidden" });
    invalidateScoringLabelsCache();
    resetCloudMetadataCache();
  });
});
