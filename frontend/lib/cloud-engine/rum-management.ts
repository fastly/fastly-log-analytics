import type { components } from "./cloud-api.generated";
import { adminServicePath, failure, parseStrictJsonText, readAdminService } from "./engine-utils";

type RunJob = (jobId: string, signal: AbortSignal) => Response;

const WRITABLE_RUM_CONFIG_KEYS = [
  "enabled",
  "endpoint_name",
  "log_period",
  "custom_condition",
  "faro_version",
  "capture_vitals",
  "capture_performance",
  "capture_errors",
  "capture_events",
  "sample_rate",
  "error_sample_rate",
  "capture_resources",
  "resource_sample_rate",
  "timing_allow_origins",
] as const;

export async function cloudRumMutation(request: Request, runJob: RunJob): Promise<Response | null> {
  const match = new URL(request.url).pathname.match(/^\/api\/services\/([^/]+)\/rum\/(enable|disable|upgrade|settings)$/);
  if (!match || request.method !== "POST") return null;
  const [, serviceId, action] = match;
  const optionalBody = action === "enable" || action === "disable";
  const body = await request.text();
  let input: Record<string, unknown> | null;
  if (body === "" && optionalBody) {
    input = {};
  } else {
    const parsed = parseStrictJsonText<Record<string, unknown> | null>(body);
    if (parsed instanceof Response) return parsed;
    input = parsed;
  }
  if (input === null && optionalBody) input = {};
  if (!input || typeof input !== "object" || Array.isArray(input)) return failure("invalid_input", 400);
  if (action === "disable" && (input.remove_cloud_files || input.remove_bucket)) {
    return failure("Cloud RUM disable preserves retained data and does not delete buckets", 400);
  }
  if (action === "upgrade" && (typeof input.version !== "string" || !input.version)) {
    return failure("version_required", 400);
  }
  const path = adminServicePath(serviceId);
  const current = await readAdminService<{ rum?: Record<string, unknown>; rum_retention_days?: number }>(
    new URL(path, request.url),
    request.signal,
    "Missing native RUM configuration or generation",
  );
  if (current.response) return current.response;
  if (!current.service.rum) return failure("Missing native RUM configuration or generation");
  const { service, generation } = current;
  const existingRum = service.rum!;
  const rum: Record<string, unknown> = {};
  for (const key of WRITABLE_RUM_CONFIG_KEYS) {
    if (key in existingRum) rum[key] = existingRum[key];
  }
  const reconcilePayload: Record<string, unknown> = {
    generation,
    rum,
    activate: input.activate !== false,
    dry_run: input.dry_run === true,
  };
  if (action === "enable" || action === "disable") rum.enabled = action === "enable";
  if (action === "upgrade") rum.faro_version = input.version;
  if (action === "settings") {
    for (const key of [
      "capture_vitals", "capture_performance", "capture_errors", "capture_events", "capture_resources",
      "sample_rate", "error_sample_rate", "resource_sample_rate", "custom_condition", "log_period",
    ]) {
      if (key in input && input[key] !== undefined && input[key] !== null) rum[key] = input[key];
    }
    const targetVersion = input.faro_version ?? input.version;
    if (typeof targetVersion === "string" && targetVersion.trim() !== "") {
      rum.faro_version = targetVersion;
    }
    if (typeof input.retention_days === "number" && Number.isInteger(input.retention_days)) {
      reconcilePayload.rum_retention_days = input.retention_days;
    }
  }
  const reconciled = await fetch(new Request(new URL(`${path}/reconcile`, request.url), {
    method: "POST",
    credentials: "include",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(reconcilePayload),
    signal: request.signal,
  }));
  if (!reconciled.ok) return reconciled;
  const { job } = await reconciled.json() as components["schemas"]["ControlJobResponse"];
  if (!job?.id) return failure("Missing native RUM reconcile job");
  const stream = runJob(job.id, request.signal);
  if (action !== "settings") return stream;
  const events = (await stream.text()).split("\n")
    .filter((line) => line.startsWith("data: "))
    .map((line) => JSON.parse(line.slice(6)) as {
      type?: string; error?: string; message?: string; job?: { status?: string };
    });
  const error = events.find((event) => event.type === "error");
  if (error) return failure(error.error ?? error.message ?? "RUM reconciliation failed");
  if (!events.some((event) => event.type === "done" && event.job?.status === "complete")) {
    return failure("RUM reconciliation did not complete");
  }
  return Response.json({ ok: true });
}
