import {
  GENERATED_CANONICAL_SYSTEM_FIELD_NAMES,
  GENERATED_CLOUD_REQUEST_DUCKDB_TYPES,
  GENERATED_IP_PII_FIELDS,
  GENERATED_SESSION_PII_FIELDS,
  GENERATED_VIRTUAL_CSV_COLUMNS,
} from "../generated/catalogMeta.generated";
import { streamCloudRange } from "./chunk-runner";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { getRealtimeCursor, resetRealtimeCursors, setRealtimeCursor } from "./control-room-cursors";
import { fetchCloudMetadata } from "./metadata-cache";
import { maskIp } from "./pii-mask";
import { scrubIpText } from "./query";
import { CloudBudgetError, ensureCloudRange } from "./range-loader";

export const CONTROL_ROOM_SCAN_BYTES = 8 * 1024 * 1024;
export const CONTROL_ROOM_SCAN_FILES = 256;
const DEFAULT_RECENT_ERROR_WINDOW_SECONDS = 300;
const RECENT_ERROR_WINDOWS_SECONDS = [DEFAULT_RECENT_ERROR_WINDOW_SECONDS, 120, 60, 30] as const;
const MAX_RECENT_ERROR_CHUNKS = 8;
const RECENT_ERROR_LIMIT = 20;

const CORRELATE_ALIAS_MAP: Record<string, string> = {
  path: "url",
  user_agent: "ua",
  client_ip: "ip",
  country_code: "country",
  country: "country",
  ...GENERATED_VIRTUAL_CSV_COLUMNS,
};

const KNOWN_CORRELATE_COLUMNS: Record<string, string> = {
  ...Object.fromEntries(
    Object.keys(GENERATED_CLOUD_REQUEST_DUCKDB_TYPES).map((col) => [col.toLowerCase(), col]),
  ),
  ...Object.fromEntries(
    GENERATED_CANONICAL_SYSTEM_FIELD_NAMES.map((col) => [col.toLowerCase(), col]),
  ),
  ...CORRELATE_ALIAS_MAP,
};

const VALID_CUSTOM_DIM_RE = /^[a-z][a-z0-9_]{0,47}$/;
const WAF_MULTI_VALUE_COLS = new Set(["waf_sig", "ngwaf_signals", ...Object.values(GENERATED_VIRTUAL_CSV_COLUMNS)]);
const IP_DIMENSIONS = new Set<string>(["client_ip", "ip", ...GENERATED_IP_PII_FIELDS]);
const SESSION_PII_DIMENSIONS = new Set<string>(GENERATED_SESSION_PII_FIELDS);

async function resolveCorrelateColumn(
  dimKey: string,
  serviceId: string,
  signal: AbortSignal,
): Promise<string | null> {
  const known = KNOWN_CORRELATE_COLUMNS[dimKey];
  if (known) return known;
  if (!VALID_CUSTOM_DIM_RE.test(dimKey)) return null;
  if (getDuckDBEngine().getCustomColumnTypes().has(dimKey)) return dimKey;
  try {
    const res = await fetchCloudMetadata(
      `/api/log-fields/catalog?service_id=${encodeURIComponent(serviceId)}`,
      signal,
    );
    if (!res.ok) return null;
    const payload = (await res.json().catch(() => null)) as {
      fields?: Array<{ id?: string; is_custom?: boolean }>;
    } | null;
    if ((payload?.fields ?? []).some((f) => f.is_custom && f.id === dimKey)) {
      return dimKey;
    }
  } catch {
    return null;
  }
  return null;
}

export { getRealtimeCursor, resetRealtimeCursors, setRealtimeCursor };

export interface ControlRoomPrivacyOptions {
  maskIps: boolean;
  isNoPiiRole: boolean;
}

function isForbiddenError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const status = (error as { status?: unknown }).status;
  if (status === 403) return true;
  const message = error instanceof Error ? error.message : String(error);
  return /\b403\b|forbidden/i.test(message);
}

function computeLagSeconds(latestLogAt: string): number {
  const parsed = Date.parse(latestLogAt);
  if (!Number.isFinite(parsed)) return 0;
  return Math.max(0, Math.floor((Date.now() - parsed) / 1000));
}

function rowTimestampMs(value: unknown): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.length > 0) {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return ms;
  }
  return Number.NEGATIVE_INFINITY;
}

function rowTimestampIso(value: unknown, fallbackIso: string): string {
  if (typeof value === "number" && Number.isFinite(value)) {
    return new Date(value).toISOString();
  }
  if (typeof value === "string" && value.length > 0) {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return new Date(ms).toISOString();
  }
  return fallbackIso;
}

async function readLatestLogAt(signal: AbortSignal): Promise<{ latestLogAt: string | null; response?: Response }> {
  const res = await fetchCloudMetadata("/api/log-extents", signal);
  if (!res.ok) return { latestLogAt: null, response: res };
  const payload = (await res.json().catch(() => null)) as { latest_log_at?: string | null } | null;
  const raw = payload?.latest_log_at;
  if (typeof raw !== "string" || !raw || !Number.isFinite(Date.parse(raw))) {
    return { latestLogAt: null };
  }
  return { latestLogAt: raw };
}

export async function cloudRealtimeSeed(request: Request, serviceId: string): Promise<Response> {
  const upstream = await fetch(`/api/realtime/seed?service_id=${encodeURIComponent(serviceId)}`, {
    method: "GET",
    credentials: "include",
    cache: "no-store",
    signal: request.signal,
  });
  if (!upstream.ok) return upstream;
  const body = (await upstream.json().catch(() => null)) as {
    ticks?: unknown[];
    cursor?: unknown;
  } | null;
  const cursor = typeof body?.cursor === "number" ? body.cursor : Number(body?.cursor ?? 0);
  if (Number.isFinite(cursor) && cursor > getRealtimeCursor(serviceId)) {
    setRealtimeCursor(serviceId, cursor);
  }
  const ticks = Array.isArray(body?.ticks) ? body.ticks : [];
  return Response.json({ ticks });
}

export async function cloudControlRoomRecentErrors(
  request: Request,
  serviceId: string,
  opts: ControlRoomPrivacyOptions,
): Promise<Response> {
  if (opts.isNoPiiRole) {
    return Response.json({
      errors: [],
      window_seconds: 0,
      latest_log_at: null,
      lag_seconds: null,
      pii_restricted: true,
    });
  }

  const { latestLogAt, response } = await readLatestLogAt(request.signal);
  if (response) return response;
  if (!latestLogAt) {
    return Response.json({
      errors: [],
      window_seconds: 0,
      latest_log_at: null,
      lag_seconds: null,
    });
  }

  const latestMs = Date.parse(latestLogAt);
  const lagSeconds = computeLagSeconds(latestLogAt);
  const toIso = new Date(latestMs + 1000).toISOString();

  const runWindow = async (windowSeconds: number) => {
    const fromIso = new Date(latestMs - windowSeconds * 1000).toISOString();
    const fromMs = Date.parse(fromIso);
    const toMs = Date.parse(toIso);
    const collected: Array<{
      sortTs: number;
      tsMs: unknown;
      status: number;
      rawUrl: string;
      pop: string;
      rawIp: string;
    }> = [];
    let chunksVisited = 0;
    let truncatedByChunkCap = false;

    // Disable streamCloudRange's internal time bisection so only disjoint fileKeys
    // chunks run here and the outer loop owns window narrowing + window_truncated.
    const { wasChunked } = await streamCloudRange(
      fromIso,
      toIso,
      request.signal,
      ["request"],
      {
        serviceId,
        projection: {
          columns: ["timestamp", "ts_ms", "status", "url", "pop", "ip"],
          maxBytes: CONTROL_ROOM_SCAN_BYTES,
          maxFiles: CONTROL_ROOM_SCAN_FILES,
          preferRanges: true,
        },
      },
      async (read) => {
        chunksVisited += 1;
        const present = await read.getPresentColumns();
        const hasTsMs = present.has("ts_ms");
        const hasTimestamp = present.has("timestamp");
        if ((!hasTsMs && !hasTimestamp) || !present.has("status")) {
          return;
        }
        const urlExpr = present.has("url") ? 'COALESCE(CAST("url" AS VARCHAR), \'\')' : "''";
        const popExpr = present.has("pop") ? 'COALESCE(CAST("pop" AS VARCHAR), \'\')' : "''";
        const ipExpr = present.has("ip") ? 'COALESCE(CAST("ip" AS VARCHAR), \'\')' : "''";
        const tsSelectExpr = hasTsMs ? 'CAST("ts_ms" AS DOUBLE)' : 'epoch_ms("timestamp")::DOUBLE';
        const tsWhereExpr = hasTsMs ? '"ts_ms"' : 'epoch_ms("timestamp")';
        const sql = `
          SELECT
            ${tsSelectExpr} AS ts_ms,
            TRY_CAST("status" AS INTEGER) AS status,
            ${urlExpr} AS url,
            ${popExpr} AS pop,
            ${ipExpr} AS client_ip
          FROM requests
          WHERE ${tsWhereExpr} >= ${fromMs}
            AND ${tsWhereExpr} < ${toMs}
            AND TRY_CAST("status" AS INTEGER) BETWEEN 400 AND 599
          ORDER BY ${tsWhereExpr} DESC, TRY_CAST("status" AS INTEGER) DESC
          LIMIT ${RECENT_ERROR_LIMIT}
        `;
        const rows = await read.executeSql<Record<string, unknown>>(sql, [], request.signal);
        for (const row of rows) {
          collected.push({
            sortTs: rowTimestampMs(row.ts_ms),
            tsMs: row.ts_ms,
            status: Number(row.status ?? 0),
            rawUrl: String(row.url ?? ""),
            pop: String(row.pop ?? ""),
            rawIp: String(row.client_ip ?? ""),
          });
        }
      },
      {
        minChunkMs: windowSeconds * 1000 + 2000,
        newestFirst: true,
        shouldStop: () => {
          if (chunksVisited >= MAX_RECENT_ERROR_CHUNKS) {
            truncatedByChunkCap = true;
            return true;
          }
          return false;
        },
      },
    );

    const ordered = wasChunked
      ? [...collected].sort((a, b) => b.sortTs - a.sortTs || b.status - a.status).slice(0, RECENT_ERROR_LIMIT)
      : collected.slice(0, RECENT_ERROR_LIMIT);
    const errors = ordered.map((row, idx) => {
      const ts = rowTimestampIso(row.tsMs, latestLogAt);
      return {
        event_id: `${ts}-${idx}-${String(row.status)}`,
        timestamp: ts,
        status: row.status,
        url: opts.maskIps && row.rawUrl ? scrubIpText(row.rawUrl) : row.rawUrl,
        pop: row.pop,
        client_ip: opts.maskIps && row.rawIp ? maskIp(row.rawIp) : row.rawIp,
      };
    });
    return { errors, truncated: truncatedByChunkCap };
  };

  for (const windowSeconds of RECENT_ERROR_WINDOWS_SECONDS) {
    try {
      const { errors, truncated } = await runWindow(windowSeconds);
      return Response.json({
        errors,
        window_seconds: windowSeconds,
        latest_log_at: latestLogAt,
        lag_seconds: lagSeconds,
        ...(windowSeconds < DEFAULT_RECENT_ERROR_WINDOW_SECONDS ? { window_truncated: true } : {}),
        ...(truncated ? { truncated: true } : {}),
      });
    } catch (error) {
      if (isForbiddenError(error)) {
        return Response.json({
          errors: [],
          window_seconds: 0,
          latest_log_at: latestLogAt,
          lag_seconds: lagSeconds,
          pii_restricted: true,
        });
      }
      if (error instanceof CloudBudgetError) {
        continue;
      }
      throw error;
    }
  }

  return Response.json({
    errors: [],
    window_seconds: 0,
    latest_log_at: latestLogAt,
    lag_seconds: lagSeconds,
    budget_exceeded: true,
  });
}

export async function cloudControlRoomCorrelate(
  request: Request,
  serviceId: string,
  opts: ControlRoomPrivacyOptions,
): Promise<Response> {
  let body: {
    dimension?: unknown;
    window_minutes?: unknown;
    window_seconds?: unknown;
    limit?: unknown;
  };
  try {
    body = (await request.clone().json()) as typeof body;
  } catch {
    return Response.json(
      { detail: { error: "invalid_json", message: "Invalid JSON request body." } },
      { status: 400 },
    );
  }

  const rawDimension = typeof body?.dimension === "string" ? body.dimension.trim() : "";
  const dimKey = rawDimension.toLowerCase();
  const targetCol = await resolveCorrelateColumn(dimKey, serviceId, request.signal);
  if (!targetCol) {
    return Response.json(
      { detail: { error: "unknown_dimension", dimension: rawDimension } },
      { status: 400 },
    );
  }

  const rawWindowSeconds =
    body?.window_seconds !== undefined
      ? Number(body.window_seconds)
      : Number(body?.window_minutes ?? 5) * 60;
  if (!Number.isFinite(rawWindowSeconds) || rawWindowSeconds < 60 || rawWindowSeconds > 86_400) {
    return Response.json(
      {
        detail: {
          error: "invalid_window",
          message: "Correlation window must be between 60 and 86400 seconds.",
        },
      },
      { status: 400 },
    );
  }
  const windowSeconds = Math.trunc(rawWindowSeconds);

  const rawLimit = body?.limit === undefined ? 10 : Number(body.limit);
  const limit = Number.isFinite(rawLimit) ? Math.min(50, Math.max(1, Math.trunc(rawLimit))) : 10;

  const isPiiDim =
    targetCol !== "oip" &&
    (IP_DIMENSIONS.has(dimKey) ||
      IP_DIMENSIONS.has(targetCol.toLowerCase()) ||
      SESSION_PII_DIMENSIONS.has(dimKey) ||
      SESSION_PII_DIMENSIONS.has(targetCol.toLowerCase()));
  if (isPiiDim && (opts.maskIps || opts.isNoPiiRole)) {
    return Response.json(
      {
        detail: {
          error: "pii_policy_violation",
          message: `Correlating by '${rawDimension}' is disabled when IP masking is active.`,
        },
      },
      { status: 403 },
    );
  }

  if (opts.isNoPiiRole) {
    return Response.json({
      dimension: rawDimension,
      top: [],
      freshness: { latest_log_at: null, lag_seconds: 0 },
      pii_restricted: true,
    });
  }

  const { latestLogAt, response } = await readLatestLogAt(request.signal);
  if (response) return response;
  if (!latestLogAt) {
    return Response.json({
      dimension: rawDimension,
      top: [],
      freshness: { latest_log_at: null, lag_seconds: 0 },
    });
  }

  const latestMs = Date.parse(latestLogAt);
  const lagSeconds = computeLagSeconds(latestLogAt);
  const freshness = { latest_log_at: latestLogAt, lag_seconds: lagSeconds };
  const fromIso = new Date(latestMs - windowSeconds * 1000).toISOString();
  const toIso = new Date(latestMs + 1000).toISOString();
  const candidateCols =
    targetCol === "waf_sig"
      ? ["timestamp", "ts_ms", "status", "waf_sig", "ngwaf_signals"]
      : ["timestamp", "ts_ms", "status", targetCol];

  try {
    const read = await ensureCloudRange(fromIso, toIso, request.signal, ["request"], {
      serviceId,
      projection: {
        columns: candidateCols,
        maxBytes: CONTROL_ROOM_SCAN_BYTES,
        maxFiles: CONTROL_ROOM_SCAN_FILES,
        preferRanges: true,
      },
    });
    try {
      const present = await read.getPresentColumns();
      const hasTsMs = present.has("ts_ms");
      const hasTimestamp = present.has("timestamp");
      const actualCol =
        targetCol === "waf_sig"
          ? present.has("waf_sig")
            ? "waf_sig"
            : present.has("ngwaf_signals")
              ? "ngwaf_signals"
              : null
          : present.has(targetCol)
            ? targetCol
            : null;
      if (!actualCol || (!hasTsMs && !hasTimestamp) || !present.has("status")) {
        return Response.json({ dimension: rawDimension, top: [], freshness });
      }

      const fromMs = Date.parse(fromIso);
      const toMs = Date.parse(toIso);
      const tsPred = hasTsMs
        ? `"ts_ms" >= ${fromMs} AND "ts_ms" < ${toMs}`
        : `epoch_ms("timestamp") >= ${fromMs} AND epoch_ms("timestamp") < ${toMs}`;
      const isMultiValue = WAF_MULTI_VALUE_COLS.has(actualCol);
      const sql = isMultiValue
        ? `
        SELECT
          TRIM(tag) AS value,
          COUNT(*)::DOUBLE AS count
        FROM (
          SELECT UNNEST(STRING_SPLIT(CAST("${actualCol}" AS VARCHAR), ',')) AS tag
          FROM requests
          WHERE ${tsPred}
            AND TRY_CAST("status" AS INTEGER) BETWEEN 400 AND 599
            AND "${actualCol}" IS NOT NULL
        ) sub
        WHERE TRIM(tag) <> ''
        GROUP BY 1
        ORDER BY count DESC, value ASC
        LIMIT ${limit}
      `
        : `
        SELECT
          CAST("${actualCol}" AS VARCHAR) AS value,
          COUNT(*)::DOUBLE AS count
        FROM requests
        WHERE ${tsPred}
          AND TRY_CAST("status" AS INTEGER) BETWEEN 400 AND 599
          AND "${actualCol}" IS NOT NULL
          AND TRIM(CAST("${actualCol}" AS VARCHAR)) <> ''
        GROUP BY 1
        ORDER BY count DESC, value ASC
        LIMIT ${limit}
      `;
      const rows = await read.executeSql<Record<string, unknown>>(sql, [], request.signal);
      let top: Array<{ value: string; count: number }>;
      if (WAF_MULTI_VALUE_COLS.has(actualCol)) {
        const counts = new Map<string, number>();
        for (const row of rows) {
          const rawVal = String(row.value ?? "");
          const count = Math.max(0, Math.trunc(Number(row.count ?? 0)));
          if (count <= 0) continue;
          for (const part of rawVal.split(",")) {
            const rawToken = part.trim();
            if (!rawToken) continue;
            const token = opts.maskIps ? scrubIpText(rawToken) : rawToken;
            counts.set(token, (counts.get(token) ?? 0) + count);
          }
        }
        top = [...counts.entries()]
          .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
          .slice(0, limit)
          .map(([value, count]) => ({ value, count }));
      } else if (opts.maskIps) {
        const counts = new Map<string, number>();
        for (const row of rows) {
          const rawVal = String(row.value ?? "").trim();
          const count = Math.max(0, Math.trunc(Number(row.count ?? 0)));
          if (!rawVal || count <= 0) continue;
          const scrubbed = scrubIpText(rawVal);
          counts.set(scrubbed, (counts.get(scrubbed) ?? 0) + count);
        }
        top = [...counts.entries()]
          .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
          .slice(0, limit)
          .map(([value, count]) => ({ value, count }));
      } else {
        top = rows
          .map((row) => ({
            value: String(row.value ?? "").trim(),
            count: Math.max(0, Math.trunc(Number(row.count ?? 0))),
          }))
          .filter((row) => row.value.length > 0 && row.count > 0)
          .slice(0, limit);
      }

      return Response.json({ dimension: rawDimension, top, freshness });
    } finally {
      read.release?.();
    }
  } catch (error) {
    if (isForbiddenError(error)) {
      return Response.json({
        dimension: rawDimension,
        top: [],
        freshness,
        pii_restricted: true,
      });
    }
    if (error instanceof CloudBudgetError) {
      return Response.json({
        dimension: rawDimension,
        top: [],
        freshness,
        budget_exceeded: true,
      });
    }
    throw error;
  }
}
