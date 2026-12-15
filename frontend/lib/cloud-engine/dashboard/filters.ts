import { CARD_FIELDS } from "./summaries";
import {
  GENERATED_CLOUD_REQUEST_DUCKDB_TYPES,
  GENERATED_VIRTUAL_CSV_COLUMNS,
} from "@/lib/generated/catalogMeta.generated";
import { parseFilterToken } from "@/lib/filterToken";
import type { Schema } from "@/types/api";

export type FilterMode = NonNullable<Schema<"FilterSpec">["mode"]>;

export function normalizeFilterMode(mode: unknown): FilterMode {
  switch (mode) {
    case "exclude":
    case "~":
    case "!~":
    case ">":
    case "<":
    case ">=":
    case "<=":
      return mode;
    default:
      return "include";
  }
}

export type DashboardFilter = {
  field: string;
  value: string;
  mode: FilterMode;
};

/** URL form: `+field:value` includes, `-field:value` excludes. */
export function serializeFilter(filter: DashboardFilter): string {
  return `${filter.mode === "include" ? "+" : "-"}${filter.field}:${filter.value}`;
}

/** `customFields` are the custom card ids that may be filtered on too. */
export function parseFilter(
  text: string,
  customFields: readonly string[] = [],
): DashboardFilter | null {
  const parsed = parseFilterToken(text);
  if (!parsed) return null;
  const { field, value, mode } = parsed;
  if (
    (!CARD_FIELDS.includes(field) &&
      !Object.hasOwn(GENERATED_CLOUD_REQUEST_DUCKDB_TYPES, field) &&
      !Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field) &&
      !customFields.includes(field)) ||
    value === ""
  ) {
    return null;
  }
  return { field, value, mode };
}

export function parseFilters(
  texts: readonly string[],
  customFields: readonly string[] = [],
): DashboardFilter[] {
  const seen = new Set<string>();
  const filters: DashboardFilter[] = [];
  for (const text of texts) {
    const filter = parseFilter(text, customFields);
    if (!filter) continue;
    const key = serializeFilter(filter);
    if (seen.has(key)) continue;
    seen.add(key);
    filters.push(filter);
  }
  return filters;
}

export type Matcher = (value: unknown) => boolean;

/**
 * Canonical text of a cell value, shared by every filter path. Numbers use
 * JavaScript's shortest form, so a DOUBLE 3600 is "3600", never "3600.0".
 */
export function filterText(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "number" && Number.isNaN(value)) return null;
  return String(value);
}

const NUMERIC_PATTERN = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/;

/** The number an exact filter value denotes, or null when it is not numeric. */
export function numericFilterValue(pattern: string): number | null {
  if (!NUMERIC_PATTERN.test(pattern)) return null;
  const parsed = Number(pattern);
  return Number.isFinite(parsed) ? parsed : null;
}

/**
 * Exact patterns compare numeric cells numerically; wildcard patterns and
 * non-numeric cells compare against `filterText`.
 */
export function createValueMatcher(pattern: string): Matcher {
  if (!pattern.includes("*")) {
    const numeric = numericFilterValue(pattern);
    return (value) => {
      if (typeof value === "number" || typeof value === "bigint") {
        return numeric !== null && Number(value) === numeric;
      }
      return filterText(value) === pattern;
    };
  }
  const source = pattern
    .split("*")
    .map((part) => part.replace(/[.+?^${}()|[\]\\]/g, "\\$&"))
    .join(".*");
  const regex = new RegExp(`^${source}$`, "s");
  return (value) => {
    const text = filterText(value);
    return text !== null && regex.test(text);
  };
}

const CONN_REQUESTS_BUCKET_BOUNDS: Record<string, [number, number]> = {
  "2\u20135": [2, 5],
  "2-5": [2, 5],
  "6\u201320": [6, 20],
  "6-20": [6, 20],
  "21+": [21, Infinity],
};

/**
 * Field-aware twin of `createValueMatcher`: expands `conn_requests` display
 * bucket labels (`"2–5"`, `"6–20"`, `"21+"`) into numeric range matches so
 * clicking a bucket row in TopTenTable filters raw numeric rows accurately.
 */
export function createFieldValueMatcher(field: string, pattern: string): Matcher {
  if (field === "conn_requests" && !pattern.includes("*")) {
    const bounds = CONN_REQUESTS_BUCKET_BOUNDS[pattern];
    if (bounds) {
      const [lo, hi] = bounds;
      return (value) => {
        if (typeof value === "number" || typeof value === "bigint") {
          const n = Number(value);
          return Number.isFinite(n) && n >= lo && n <= hi;
        }
        const text = filterText(value);
        if (text === null) return false;
        if (CONN_REQUESTS_BUCKET_BOUNDS[text] === bounds) return true;
        const numeric = numericFilterValue(text);
        return numeric !== null && numeric >= lo && numeric <= hi;
      };
    }
  }
  return createValueMatcher(pattern);
}

export function isExcludeFilterMode(mode: FilterMode): boolean {
  return mode === "exclude" || mode === "!~";
}

export function createFieldFilterMatcher(
  field: string,
  pattern: string,
  mode: FilterMode = "include",
): Matcher {
  if (mode === "~" || mode === "!~") {
    try {
      const regex = new RegExp(pattern, "s");
      return (value) => {
        const text = filterText(value);
        return text !== null && regex.test(text);
      };
    } catch {
      return () => false;
    }
  }
  if (mode === ">" || mode === "<" || mode === ">=" || mode === "<=") {
    const numTarget = numericFilterValue(pattern);
    return (value) => {
      if (typeof value === "number" || typeof value === "bigint") {
        if (numTarget === null) return false;
        const n = Number(value);
        if (Number.isNaN(n)) return false;
        return mode === ">"
          ? n > numTarget
          : mode === "<"
            ? n < numTarget
            : mode === ">="
              ? n >= numTarget
              : n <= numTarget;
      }
      const text = filterText(value);
      if (text === null) return false;
      return mode === ">"
        ? text > pattern
        : mode === "<"
          ? text < pattern
          : mode === ">="
            ? text >= pattern
            : text <= pattern;
    };
  }
  return createFieldValueMatcher(field, pattern);
}

export type RowFilter = {
  /** Columns the filter needs; a missing column never matches. */
  fields: string[];
  accepts: (read: (field: string) => unknown) => boolean;
};

export function isEdgeValue(value: unknown): boolean {
  return (
    value === true ||
    value === 1 ||
    (typeof value === "bigint" && value === BigInt(1)) ||
    value === "true" ||
    value === "1"
  );
}

/**
 * Include filters OR within a field and AND across fields; any matching
 * exclude filter drops the row. Null values match nothing, so they are
 * dropped by includes and kept by excludes.
 */
export function compileFilters(
  filters: readonly DashboardFilter[],
): RowFilter | null {
  if (filters.length === 0) return null;
  const includes = new Map<string, Matcher[]>();
  const excludes = new Map<string, Matcher[]>();
  for (const { field, value, mode } of filters) {
    const target = isExcludeFilterMode(mode) ? excludes : includes;
    const list = target.get(field) ?? [];
    list.push(createFieldFilterMatcher(field, value, mode));
    target.set(field, list);
  }
  const fields = [
    ...new Set(
      filters.map((f) =>
        Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, f.field)
          ? GENERATED_VIRTUAL_CSV_COLUMNS[f.field]
          : f.field,
      ),
    ),
  ];
  const virtualMatches = (field: string, value: unknown, matcher: Matcher): boolean => {
    if (!Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)) {
      return matcher(value);
    }
    const text = filterText(value);
    if (text === null) return false;
    return text
      .split(",")
      .map((part) => part.trim())
      .some((tok) => tok !== "" && matcher(tok));
  };
  return {
    fields,
    accepts(read) {
      for (const [field, matchers] of includes) {
        const readField = Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)
          ? GENERATED_VIRTUAL_CSV_COLUMNS[field]
          : field;
        const value = read(readField);
        if (filterText(value) === null || !matchers.some((m) => virtualMatches(field, value, m)))
          return false;
      }
      for (const [field, matchers] of excludes) {
        const readField = Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)
          ? GENERATED_VIRTUAL_CSV_COLUMNS[field]
          : field;
        const value = read(readField);
        if (filterText(value) !== null && matchers.some((m) => virtualMatches(field, value, m)))
          return false;
      }
      return true;
    },
  };
}
