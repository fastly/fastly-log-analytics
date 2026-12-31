import { abortError } from "./abort";
import type { components } from "./cloud-api.generated";
import { dashboardCacheIdentity } from "./dashboard/sources";
import { fetchCloudMetadata, versionedCloudStaticUrl } from "./metadata-cache";
import type { ProductRole } from "@/types/product-role";

type LiveServicesSnapshot = { status: number; contentType: string | null; body: string };
type InFlightLiveServices = {
  controller: AbortController;
  users: number;
  value: Promise<LiveServicesSnapshot>;
};

const inFlightLiveServices = new Map<string | null, InFlightLiveServices>();

async function fetchLiveServices(signal: AbortSignal): Promise<Response> {
  signal.throwIfAborted();
  const identity = dashboardCacheIdentity();
  let entry = inFlightLiveServices.get(identity);
  if (!entry) {
    const controller = new AbortController();
    let value: Promise<LiveServicesSnapshot>;
    try {
      value = fetch("/api/services", { signal: controller.signal }).then(async (response) => ({
        status: response.status,
        contentType: response.headers.get("content-type"),
        body: await response.text(),
      }));
    } catch (err) {
      value = Promise.reject(err);
    }
    const created: InFlightLiveServices = { controller, users: 0, value };
    inFlightLiveServices.set(identity, created);
    const forget = () => {
      if (inFlightLiveServices.get(identity) === created) {
        inFlightLiveServices.delete(identity);
      }
    };
    void value.then(forget, forget);
    entry = created;
  }
  const shared = entry;
  shared.users += 1;
  let onAbort!: () => void;
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason ?? abortError());
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    const snapshot = await Promise.race([shared.value, aborted]);
    signal.throwIfAborted();
    const body = snapshot.status === 204 || snapshot.status === 205 || snapshot.status === 304
      ? null
      : snapshot.body;
    return new Response(body, {
      status: snapshot.status,
      headers: snapshot.contentType ? { "content-type": snapshot.contentType } : undefined,
    });
  } finally {
    signal.removeEventListener("abort", onAbort);
    shared.users -= 1;
    if (shared.users === 0 && signal.aborted) {
      shared.controller.abort(signal.reason ?? abortError());
      if (inFlightLiveServices.get(identity) === shared) {
        inFlightLiveServices.delete(identity);
      }
    }
  }
}

export interface CloudServiceStatusOptions {
  role?: ProductRole;
  isAnalyst?: boolean;
}

export async function cloudServiceStatus(
  request: Request,
  options?: CloudServiceStatusOptions,
): Promise<Response | null> {
  const path = new URL(request.url).pathname;
  const match = path.match(/^\/api\/services\/([^/]+)\/rum\/(status|versions)$/);
  if (!match || request.method !== "GET") return null;
  // Bootstrap and the page's scans already read the services list; share that answer.
  const response = await fetchCloudMetadata("/api/services", request.signal);
  if (!response.ok) return response;
  const payload = await response.json() as { services?: Array<{
    service_id: string;
    capture?: string;
    rum?: Record<string, unknown>;
    scoring?: Record<string, unknown>;
    rum_enabled?: boolean;
    rum_log_period?: number;
    rum_retention_days?: number;
    rum_deployed_vcl_sha?: string | null;
    rum_current_vcl_sha?: string | null;
    rum_vcl_drift?: boolean;
    faro_version?: string;
  }> };
  let targetServiceId: string;
  try {
    targetServiceId = decodeURIComponent(match[1]);
  } catch {
    return Response.json({ detail: { error: "invalid_service_id" } }, { status: 400 });
  }
  let service = payload.services?.find((item) => item.service_id === targetServiceId);
  if (!service) return Response.json({ detail: { error: "service_not_found" } }, { status: 404 });
  const role = options?.role ?? "analyst_masked";
  const isAnalyst = Boolean(options?.isAnalyst || role === "analyst" || role === "analyst_masked");
  if (
    service.capture === "attached" &&
    (service.rum?.enabled === true || service.rum_enabled === true) &&
    (match[2] === "versions" || !isAnalyst)
  ) {
    // Bootstrap skips live snippet probes, so bypass its seeded metadata entry for attached faro_version.
    const live = await fetchLiveServices(request.signal);
    if (!live.ok) return live;
    const livePayload = await live.json() as typeof payload;
    const liveService = livePayload.services?.find((item) => item.service_id === targetServiceId);
    if (!liveService) return Response.json({ detail: { error: "service_not_found" } }, { status: 404 });
    service = liveService;
  }
  if (match[2] === "versions") {
    const versions = await fetch(versionedCloudStaticUrl("/api/rum/versions"), { signal: request.signal });
    if (!versions.ok) return versions;
    const available = await versions.json() as components["schemas"]["RumVersionsResponse"];
    const current = service.rum?.faro_version ?? service.faro_version ?? null;
    const managedExternally = service.capture === "attached";
    return Response.json({
      available: available.versions,
      current,
      latest: available.default,
      update_available: !managedExternally && current !== null && current !== available.default,
      ...(managedExternally ? { managed_externally: true } : {}),
    });
  }
  const config = service.rum;
  const enabled = config?.enabled === true || service.rum_enabled === true;
  const enabledAt = (config?.enabled_at as string | null | undefined) ?? null;
  if (isAnalyst) {
    return Response.json({
      enabled,
      enabled_at: enabledAt,
    });
  }
  const deployedSha = (service.rum_deployed_vcl_sha as string | null | undefined)
    ?? (config?.deployed_vcl_sha as string | null | undefined)
    ?? null;
  const currentSha = (service.rum_current_vcl_sha as string | null | undefined) ?? deployedSha;
  const vclDrift = enabled
    ? (typeof service.rum_vcl_drift === "boolean"
      ? service.rum_vcl_drift
      : Boolean(deployedSha && currentSha && deployedSha !== currentSha))
    : false;
  return Response.json({
    ...config,
    enabled,
    enabled_at: enabledAt,
    deployed_vcl_sha: deployedSha,
    current_vcl_sha: currentSha,
    vcl_drift: vclDrift,
    log_period: (config?.log_period as number | undefined) ?? service.rum_log_period,
    retention_days: service.rum_retention_days,
    supports_storage_purge: false,
  });
}
