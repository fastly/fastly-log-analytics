export function failure(message: string, status = 502): Response {
  return Response.json({ detail: { error: message } }, { status });
}

export function toNum(v: unknown, fallback = 0): number {
  if (typeof v === "number") return Number.isFinite(v) ? v : fallback;
  if (typeof v === "bigint") return Number(v);
  if (typeof v === "string" && v.trim() !== "") {
    const n = Number(v);
    return Number.isFinite(n) ? n : fallback;
  }
  return fallback;
}

export function roundTo(v: number, digits = 2): number {
  const factor = 10 ** digits;
  return Math.round(v * factor) / factor;
}

export function parseEpochMs(val: string | number | undefined): number | null {
  if (val === undefined || val === null || val === "") return null;
  if (typeof val === "number") {
    if (!Number.isFinite(val)) return null;
    return val < 1e12 ? Math.floor(val * 1000) : Math.floor(val);
  }
  const num = Number(val);
  if (Number.isFinite(num)) {
    return num < 1e12 ? Math.floor(num * 1000) : Math.floor(num);
  }
  const parsed = Date.parse(val);
  return Number.isFinite(parsed) ? parsed : null;
}

export function decodePct(value: string): string {
  if (!value.includes("%")) return value;
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

export function adminServicePath(serviceId: string): string {
  return `/api/admin/services/${encodeURIComponent(serviceId)}`;
}

export function parseStrictJsonText<T>(text: string): T | Response {
  try {
    return JSON.parse(text) as T;
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    return failure("invalid_json", 400);
  }
}

export async function readAdminService<T extends Record<string, unknown>>(
  target: RequestInfo | URL,
  signal: AbortSignal,
  missingMessage = "Missing native service configuration or generation",
  requireService = true,
): Promise<{ service: T; generation: string; response?: never } | { response: Response; service?: never; generation?: never }> {
  const response = await fetch(target, { credentials: "include", signal });
  if (!response.ok) return { response };
  const payload = (await response.json()) as { service?: T; generation?: string };
  if ((requireService && !payload.service) || !payload.generation) {
    return { response: failure(missingMessage) };
  }
  return { service: (payload.service ?? {}) as T, generation: payload.generation };
}

export async function patchAdminService<T extends Record<string, unknown>>(
  serviceId: string,
  body: Record<string, unknown>,
  signal: AbortSignal,
  missingMessage = "Missing native service configuration or generation",
): Promise<{ service: T; generation: string; response?: never } | { response: Response; service?: never; generation?: never }> {
  const response = await fetch(adminServicePath(serviceId), {
    method: "PATCH",
    credentials: "include",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  if (!response.ok) return { response };
  const payload = (await response.json()) as { service?: T; generation?: string };
  if (!payload.service || !payload.generation) {
    return { response: failure(missingMessage) };
  }
  return { service: payload.service, generation: payload.generation };
}

export async function readJsonObjectBody(req: Request): Promise<Record<string, unknown>> {
  if (req.method !== "POST") return {};
  try {
    const parsed = await req.clone().json();
    return parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}
