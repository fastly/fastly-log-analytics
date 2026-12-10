import { Hll } from "./dashboard/hll";
import { roundTo, toNum } from "./engine-utils";

export type CloudDimensionBreakdownSpec<
  TSection extends string = string,
  TRow = unknown,
> = {
  section: TSection;
  field: string;
  keyField: string;
  limit: number;
  includeUniqIp: boolean;
  includeSharePct: boolean;
  tieBreakAsc: boolean;
  requireAvailableColumn?: boolean;
  rejectOnCustomClientIp?: boolean;
  readonly _rowType?: TRow;
};

export type DimensionSqlContext = {
  whereSql: string;
  params: unknown[];
  ipCol: string;
  availableColumns?: ReadonlySet<string>;
};

export type ChunkedDimensionEntry = {
  reqs: number;
  ips: Hll;
};

export function buildDimensionBreakdownSql<TSection extends string, TRow>(
  spec: CloudDimensionBreakdownSpec<TSection, TRow>,
  ctx: DimensionSqlContext,
): { sql: string; params: unknown[] } {
  const { whereSql, params, ipCol } = ctx;
  const col = spec.field;
  const key = spec.keyField;

  if (!spec.includeSharePct) {
    const ipSelect = spec.includeUniqIp ? `,\n      COUNT(DISTINCT ${ipCol}) AS ip_count` : "";
    const orderBy = spec.tieBreakAsc
      ? `request_count DESC, ${key} ASC`
      : "request_count DESC";
    const sql = `
    SELECT
      CAST(${col} AS VARCHAR) AS ${key}${ipSelect},
      COUNT(*) AS request_count
    FROM logs
    WHERE (${whereSql})
      AND ${col} IS NOT NULL
      AND CAST(${col} AS VARCHAR) != ''
    GROUP BY ${key}
    ORDER BY ${orderBy}
    LIMIT ${spec.limit}
  `.trim();
    return { sql, params };
  }

  const ipSelect = spec.includeUniqIp ? `,\n        COUNT(DISTINCT ${ipCol}) AS ip_count` : "";
  const ipOut = spec.includeUniqIp ? "\n      counts.ip_count AS ip_count," : "";
  const orderBy = spec.tieBreakAsc
    ? `counts.request_count DESC, counts.${key} ASC`
    : "counts.request_count DESC";
  const sql = `
    WITH counts AS (
      SELECT
        CAST(${col} AS VARCHAR) AS ${key}${ipSelect},
        COUNT(*) AS request_count
      FROM logs
      WHERE (${whereSql})
        AND ${col} IS NOT NULL
        AND CAST(${col} AS VARCHAR) != ''
      GROUP BY ${key}
    ),
    tot AS (
      SELECT COALESCE(SUM(request_count), 0) AS total_requests FROM counts
    )
    SELECT
      counts.${key} AS ${key},${ipOut}
      counts.request_count AS request_count,
      CASE
        WHEN tot.total_requests > 0
        THEN ROUND(counts.request_count * 100.0 / tot.total_requests, 2)
        ELSE 0.0
      END AS share_pct
    FROM counts, tot
    ORDER BY ${orderBy}
    LIMIT ${spec.limit}
  `.trim();
  return { sql, params };
}

export function shapeDimensionBreakdownRows<TSection extends string, TRow>(
  spec: CloudDimensionBreakdownSpec<TSection, TRow>,
  rows: readonly Record<string, unknown>[],
): TRow[] {
  return rows.map((r) => {
    const row: Record<string, unknown> = {
      [spec.keyField]: String(r[spec.keyField] ?? ""),
      request_count: Math.trunc(toNum(r.request_count)),
    };
    if (spec.includeUniqIp) {
      row.ip_count = Math.trunc(toNum(r.ip_count));
    }
    if (spec.includeSharePct) {
      row.share_pct = toNum(r.share_pct);
    }
    return row as unknown as TRow;
  });
}

export function buildChunkedBreakdownSql(
  spec: Pick<CloudDimensionBreakdownSpec, "field" | "keyField" | "includeUniqIp">,
  whereSql: string,
  ipCol: string,
): string {
  const col = spec.field;
  const key = spec.keyField;
  if (spec.includeUniqIp) {
    return `SELECT CAST(${col} AS VARCHAR) AS ${key}, CAST(${ipCol} AS VARCHAR) AS ip, COUNT(*) AS cnt
         FROM logs WHERE (${whereSql}) AND ${col} IS NOT NULL AND CAST(${col} AS VARCHAR) != ''
         GROUP BY 1, 2`;
  }
  return `SELECT CAST(${col} AS VARCHAR) AS ${key}, COUNT(*) AS cnt
         FROM logs WHERE (${whereSql}) AND ${col} IS NOT NULL AND CAST(${col} AS VARCHAR) != ''
         GROUP BY 1`;
}

export function accumulateChunkedBreakdownRows(
  spec: Pick<CloudDimensionBreakdownSpec, "keyField" | "includeUniqIp">,
  acc: Map<string, ChunkedDimensionEntry>,
  rows: readonly Record<string, unknown>[],
): void {
  for (const r of rows) {
    const k = String(r[spec.keyField] ?? "");
    const cnt = Math.trunc(toNum(r.cnt));
    let entry = acc.get(k);
    if (!entry) {
      entry = { reqs: 0, ips: new Hll() };
      acc.set(k, entry);
    }
    entry.reqs += cnt;
    if (spec.includeUniqIp && r.ip != null && String(r.ip) !== "") {
      entry.ips.add(String(r.ip));
    }
  }
}

export function finalizeChunkedBreakdown<TSection extends string, TRow>(
  spec: CloudDimensionBreakdownSpec<TSection, TRow>,
  acc: Map<string, ChunkedDimensionEntry>,
): TRow[] {
  let totalReqs = 0;
  if (spec.includeSharePct) {
    for (const entry of acc.values()) totalReqs += entry.reqs;
  }
  return [...acc.entries()]
    .sort((a, b) => {
      const diff = b[1].reqs - a[1].reqs;
      if (diff !== 0 || !spec.tieBreakAsc) return diff;
      return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;
    })
    .slice(0, spec.limit)
    .map(([k, entry]) => {
      const row: Record<string, unknown> = {
        [spec.keyField]: k,
        request_count: entry.reqs,
      };
      if (spec.includeUniqIp) {
        row.ip_count = Math.round(entry.ips.count());
      }
      if (spec.includeSharePct) {
        row.share_pct = totalReqs > 0 ? roundTo((entry.reqs * 100) / totalReqs, 2) : 0.0;
      }
      return row as unknown as TRow;
    });
}

export type RollupBreakdownSummary = {
  fields: Map<string, Map<string, number>>;
  totals: Map<string, { count: number; truncated: boolean }>;
  ipSketches: Map<string, Map<string, Hll>>;
  hasFieldIpTotals?: boolean;
  ipTotals?: Map<string, number>;
  ipCoverage?: Map<string, boolean>;
};

export function dimensionBreakdownFromRollup<TSection extends string, TRow>(
  spec: CloudDimensionBreakdownSpec<TSection, TRow>,
  files: readonly { summary: RollupBreakdownSummary }[],
  helpers: {
    hasCustomField: (field: string) => boolean;
    sumField: (field: string) => Map<string, number>;
    fieldCut: (field: string) => boolean;
    approximate: string[];
    lowerBound: string[];
  },
): TRow[] | null {
  if (spec.rejectOnCustomClientIp && helpers.hasCustomField("client_ip")) {
    return null;
  }

  let totalNonEmpty = 0;
  if (spec.includeSharePct) {
    for (const { summary } of files) {
      const total = summary.totals.get(spec.field);
      if (!total) continue;
      const empty = summary.fields.get(spec.field)?.get("");
      if (empty === undefined && total.truncated) return null;
      totalNonEmpty += total.count - (empty ?? 0);
    }
  }

  const top = [...helpers.sumField(spec.field)]
    .filter(([value]) => value !== "")
    .sort(([a, x], [b, y]) => y - x || (spec.tieBreakAsc ? (a < b ? -1 : a > b ? 1 : 0) : 0))
    .slice(0, spec.limit);

  if (
    spec.includeUniqIp &&
    top.length > 0 &&
    files.some(
      ({ summary }) =>
        (summary.totals.get(spec.field)?.count ?? 0) > 0 &&
        (summary.fields.get(spec.field)?.size ?? 0) > 0 &&
        summary.ipCoverage?.get(spec.field) !== true,
    )
  ) {
    return null;
  }

  const rows = top.map(([keyVal, request_count]) => {
    const row: Record<string, unknown> = {
      [spec.keyField]: keyVal,
      request_count,
    };
    if (spec.includeUniqIp) {
      const merged = new Hll();
      for (const { summary } of files) {
        const sketch = summary.ipSketches.get(spec.field)?.get(keyVal);
        if (sketch) merged.merge(sketch);
      }
      row.ip_count = merged.count();
    }
    if (spec.includeSharePct) {
      row.share_pct = totalNonEmpty > 0 ? roundTo((request_count * 100) / totalNonEmpty, 2) : 0.0;
    }
    return row as unknown as TRow;
  });

  if (spec.includeUniqIp) {
    helpers.approximate.push(`${spec.section}.ip_count`);
  }
  if (helpers.fieldCut(spec.field)) {
    helpers.lowerBound.push(`${spec.section}.request_count`);
  }

  return rows;
}
