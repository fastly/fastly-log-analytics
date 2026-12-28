import type { FiltersPayload } from "@/types/api";
import { compileFiltersToSql, duckSqlString, type DuckDBColumnType } from "./dashboard/duckdb";
import { normalizeFilterMode, type DashboardFilter } from "./dashboard/filters";
import { GENERATED_VIRTUAL_CSV_COLUMNS } from "../generated/catalogMeta.generated";
import { parseEpochMs } from "./engine-utils";

type WireFilterSpec = { mode?: string; values?: unknown[] };
type WireFilters = Record<string, WireFilterSpec | WireFilterSpec[] | unknown[] | null | undefined>;

export async function readRequestParams(request: Request): Promise<Record<string, unknown>> {
  const urlParams = Object.fromEntries(new URL(request.url).searchParams);
  if (request.method !== "POST") return urlParams;
  const body = await request.clone().json().catch(() => ({}));
  return {
    ...urlParams,
    ...(body && typeof body === "object" && !Array.isArray(body) ? body : {}),
  };
}

export function filtersPayloadToPredicates(
  filters: FiltersPayload | WireFilters | string | null | undefined,
  customFilters?: FiltersPayload | WireFilters | string | null,
): DashboardFilter[] {
  const out: DashboardFilter[] = [];
  for (const rawSource of [filters, customFilters]) {
    let source: unknown = rawSource;
    if (typeof source === "string") {
      const trimmed = source.trim();
      if (!trimmed) continue;
      try {
        source = JSON.parse(trimmed);
      } catch {
        continue;
      }
    }
    if (!source || typeof source !== "object" || Array.isArray(source)) continue;
    for (const [field, entry] of Object.entries(source as WireFilters)) {
      if (field === "filter_mode" || !entry) continue;
      if (Array.isArray(entry)) {
        const isSpecList =
          entry.length > 0 &&
          entry.every(
            (item) =>
              item !== null &&
              typeof item === "object" &&
              !Array.isArray(item) &&
              ("values" in item || "mode" in item),
          );
        if (isSpecList) {
          for (const spec of entry as WireFilterSpec[]) {
            if (!spec || !Array.isArray(spec.values)) continue;
            const mode = normalizeFilterMode(spec.mode);
            for (const rawValue of spec.values) {
              const value = String(rawValue);
              if (value) out.push({ field, value, mode });
            }
          }
        } else {
          for (const rawValue of entry) {
            const value = String(rawValue);
            if (value) out.push({ field, value, mode: "include" });
          }
        }
        continue;
      }
      if (!Array.isArray(entry.values)) continue;
      const mode = normalizeFilterMode(entry.mode);
      for (const rawValue of entry.values) {
        const value = String(rawValue);
        if (value) out.push({ field, value, mode });
      }
    }
  }
  return out;
}

/** Extract canonical un-suffixed filter column names (excluding ``filter_mode``), or null if non-object. */
export function extractFilterFieldNames(
  filters: unknown,
  customFilters?: unknown,
): string[] | null {
  const names: string[] = [];
  for (const rawSource of [filters, customFilters]) {
    if (rawSource == null || rawSource === "") continue;
    let source: unknown = rawSource;
    if (typeof source === "string") {
      try {
        source = JSON.parse(source);
      } catch {
        return null;
      }
    }
    if (typeof source !== "object" || Array.isArray(source)) return null;
    for (const key of Object.keys(source as Record<string, unknown>)) {
      if (key === "filter_mode") continue;
      names.push(GENERATED_VIRTUAL_CSV_COLUMNS[key] ?? key);
    }
  }
  return [...new Set(names)];
}

export function dashboardFiltersToSql(
  filters: readonly DashboardFilter[],
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>,
): string {
  return compileFiltersToSql(filters, false, [], customColumnTypes);
}

export function analyticsFiltersToSql(
  filters: FiltersPayload | WireFilters | null | undefined,
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>,
  customFilters?: FiltersPayload | WireFilters | null,
): string {
  return dashboardFiltersToSql(filtersPayloadToPredicates(filters, customFilters), customColumnTypes);
}

export function serviceScopeSql(
  serviceId: string | null | undefined,
  tableName: "requests" | "client_vitals" | "client_errors" = "requests",
): string {
  if (!serviceId) return "1=1";
  const lit = duckSqlString(String(serviceId));
  return `(service_id = ${lit} OR NOT EXISTS (SELECT 1 FROM ${tableName} WHERE service_id IS NOT NULL LIMIT 1))`;
}

export function rangeServiceSql(
  params: {
    start_time?: string | number;
    end_time?: string | number;
    service_id?: string;
  },
  prefix: readonly string[] = ["1=1"],
): string {
  const clauses = [...prefix];
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  if (startMs !== null) clauses.push(`ts_ms >= ${startMs}`);
  if (endMs !== null) clauses.push(`ts_ms < ${endMs}`);
  if (params.service_id) {
    clauses.push(serviceScopeSql(params.service_id));
  }
  return clauses.join(" AND ");
}

export const ANCHOR_QUANTUM_SECONDS = 60;
export const ALIGN_MIN_WINDOW_HOURS = 4;
const HOUR_MS = 3_600_000;

export const FIXED_RANGE_TOKEN_MS: Readonly<Record<string, number>> = {
  "1h": 3_600_000,
  "3h": 3 * 3_600_000,
  "6h": 6 * 3_600_000,
  "12h": 12 * 3_600_000,
  "24h": 24 * 3_600_000,
  "3d": 3 * 86_400_000,
  "7d": 7 * 86_400_000,
  "30d": 30 * 86_400_000,
};

const formatUtcSeconds = (ms: number) => new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");

/**
 * Aligns a `>= 4h` relative preset window to completed UTC hours so left-edge
 * queries never straddle mid-hour inside a closed `hour_bundle`. Returns null
 * for shorter windows, explicit custom windows, explicit `end_time` without an
 * anchor, or already hour-aligned bounds.
 */
export function alignCompletedHourWindow(
  params: Record<string, unknown>,
  start: string,
  end: string,
): { start: string; end: string } | null {
  const startMs = Date.parse(start);
  const endMs = Date.parse(end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return null;
  const windowMs = endMs - startMs;
  if (windowMs < ALIGN_MIN_WINDOW_HOURS * HOUR_MS) return null;
  const hasRangeToken =
    typeof params.range_token === "string" && Object.hasOwn(FIXED_RANGE_TOKEN_MS, params.range_token);
  if (!hasRangeToken) return null;
  const nonEmpty = (v: unknown) => (typeof v === "string" ? v.trim() !== "" : v != null);
  const hasTokenAnchor = resolveRangeTokenWindow(params.range_token, params.anchor) !== null;
  const hasExplicitEnd = nonEmpty(params.end_time) || nonEmpty(params.end) || nonEmpty(params.clamp_end);
  if (!hasTokenAnchor && hasExplicitEnd) return null;
  const alignedEndMs = Math.floor(endMs / HOUR_MS) * HOUR_MS;
  if (alignedEndMs === endMs) return null;
  const alignedStartMs = alignedEndMs - windowMs;
  if (alignedStartMs % HOUR_MS !== 0) return null;
  return { start: formatUtcSeconds(alignedStartMs), end: formatUtcSeconds(alignedEndMs) };
}

export function isEmptyRollupManifest(
  manifest: {
    raw: { files: readonly unknown[]; complete: boolean };
    summaries: { files: readonly unknown[]; complete: boolean };
  } | undefined,
): boolean {
  return Boolean(
    manifest &&
    manifest.raw.complete &&
    manifest.summaries.complete &&
    manifest.raw.files.length === 0 &&
    manifest.summaries.files.length === 0,
  );
}

/** True only when a completed (non-partial) rollup response explicitly reports zero requests. */
export function isEmptyRollupAnswer(answer: unknown): boolean {
  if (!answer || typeof answer !== "object" || Array.isArray(answer)) return false;
  const r = answer as Record<string, unknown>;
  if ("residual" in r && r.residual) return false;
  if (r.no_data === true) return true;
  const obj = (v: unknown): Record<string, unknown> | null =>
    v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : null;
  if (typeof r.total_requests === "number") return r.total_requests === 0;
  for (const key of ["overview", "summary", "waterfall", "health", "caching", "network", "quality", "req_size_dist"] as const) {
    const section = obj(r[key]);
    if (section && typeof section.total_requests === "number") return section.total_requests === 0;
  }
  const ipv6 = obj(r.ipv6_adoption);
  if (ipv6 && typeof ipv6.total === "number") return ipv6.total === 0;
  const summary = obj(r.summary);
  if (summary && summary.has_data === false) {
    const statusCodes = obj(r.status_codes);
    const rows = statusCodes && Array.isArray(statusCodes.rows) ? statusCodes.rows : null;
    return rows === null || rows.length === 0;
  }
  return false;
}

/** Resolve a fixed relative ``range_token`` + quantized ``anchor`` into UTC ``[start, end)`` strings. */
export function resolveRangeTokenWindow(
  rangeToken: unknown,
  anchor: unknown,
): { start: string; end: string } | null {
  if (typeof rangeToken !== "string" || !Object.hasOwn(FIXED_RANGE_TOKEN_MS, rangeToken)) {
    return null;
  }
  if (typeof anchor !== "string" || anchor.trim() === "") {
    return null;
  }
  const parsedMs = Date.parse(anchor);
  if (!Number.isFinite(parsedMs)) {
    return null;
  }
  const epochSec = Math.floor(parsedMs / 1000);
  const rem = ((epochSec % ANCHOR_QUANTUM_SECONDS) + ANCHOR_QUANTUM_SECONDS) % ANCHOR_QUANTUM_SECONDS;
  const endMs = (epochSec - rem) * 1000;
  const startMs = endMs - FIXED_RANGE_TOKEN_MS[rangeToken];
  return { start: formatUtcSeconds(startMs), end: formatUtcSeconds(endMs) };
}

export function queryRange(
  params: Record<string, unknown>,
  defaultHours: number,
): { start: string; end: string } {
  const tokenWindow = resolveRangeTokenWindow(params.range_token, params.anchor);
  if (tokenWindow) return tokenWindow;
  const nonEmpty = (v: unknown) => (typeof v === "string" ? v.trim() !== "" : v != null);
  const rawEnd = nonEmpty(params.end_time)
    ? params.end_time
    : nonEmpty(params.end)
      ? params.end
      : nonEmpty(params.clamp_end)
        ? params.clamp_end
        : new Date().toISOString();
  const end = String(rawEnd);
  const endMs = Date.parse(end);
  const tokenMs =
    typeof params.range_token === "string" && Object.hasOwn(FIXED_RANGE_TOKEN_MS, params.range_token)
      ? FIXED_RANGE_TOKEN_MS[params.range_token]
      : defaultHours * 3_600_000;
  const rawStart = nonEmpty(params.start_time) ? params.start_time : nonEmpty(params.start) ? params.start : null;
  const start = String(
    rawStart ??
      new Date((Number.isFinite(endMs) ? endMs : Date.now()) - tokenMs).toISOString(),
  );
  return { start, end };
}

export function queryOrHeaderServiceId(request: Request, query: URLSearchParams): string | null {
  return query.get("service_id") ?? request.headers.get("x-service-id");
}

export function bodyOrHeaderServiceId(
  request: Request,
  body: { service_id?: unknown },
  decode: (raw: string) => string,
): string | undefined {
  const raw = body.service_id ?? request.headers.get("x-service-id");
  return raw ? decode(String(raw)) : undefined;
}

export function bodyQueryOrHeaderServiceId(
  request: Request,
  body: { service_id?: unknown },
  query: URLSearchParams,
): string | undefined {
  return (
    (typeof body.service_id === "string" && body.service_id) ||
    query.get("service_id") ||
    request.headers.get("x-service-id") ||
    undefined
  );
}

export function explicitBodyOrHeaderServiceId(request: Request, body: { service_id?: unknown }): string | undefined {
  return typeof body.service_id === "string" && body.service_id.length > 0
    ? body.service_id
    : (request.headers.get("x-service-id") ?? undefined);
}
