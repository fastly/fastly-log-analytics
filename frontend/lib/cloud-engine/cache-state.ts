/**
 * The one classifier for Fastly's logged `fastly.info.state` (the `cache` log
 * field), in TS and as DuckDB SQL, both generated from
 * `catalog_data/fastly_cache_states.json`. Worker-safe: pure data and functions.
 */
import spec from "../../../catalog_data/fastly_cache_states.json";

export type CacheOutcome = "hit" | "miss" | "pass" | "synthetic" | "error" | "other";
export type CacheOrigin = "none" | "fetched" | "unknown";
type SuffixFlag = "clustered" | "collapsed" | "refreshed";

export interface CacheStateClass {
  outcome: CacheOutcome;
  origin: CacheOrigin;
  clustered: boolean;
  collapsed: boolean;
  refreshed: boolean;
}

type Entry = { outcome: CacheOutcome; origin: CacheOrigin };

export const CACHE_OUTCOMES = spec.outcomes as readonly CacheOutcome[];
const BASE_STATES = Object.entries(spec.base_states) as [string, Entry][];
const BASE_STATE_MAP = new Map(BASE_STATES);
const BASE_PREFIXES = Object.entries(spec.base_prefixes) as [string, Entry][];
const UNKNOWN = spec.unknown_state as Entry;
const SUFFIXES = Object.entries(spec.suffixes) as [string, SuffixFlag][];
const REFRESH_SUFFIXES = SUFFIXES.filter(([, flag]) => flag === "refreshed").map(([suffix]) => suffix);

// The SQL matches state and suffix together in one regex, which equals strip-then-look-up only under these.
for (const [state] of BASE_STATES) {
  if (SUFFIXES.some(([suffix]) => state.endsWith(`-${suffix}`))) throw new Error(`cache state ${state} ends with a suffix`);
  if (BASE_PREFIXES.some(([prefix]) => state.startsWith(prefix))) throw new Error(`cache state ${state} matches a prefix`);
}
for (const [a] of BASE_PREFIXES) {
  if (BASE_PREFIXES.some(([b]) => a !== b && a.startsWith(b))) throw new Error(`cache prefix ${a} overlaps another`);
}

const UNKNOWN_CLASS: CacheStateClass = Object.freeze({
  outcome: UNKNOWN.outcome, origin: UNKNOWN.origin, clustered: false, collapsed: false, refreshed: false,
});

function classifyNormalized(norm: string): CacheStateClass {
  if (norm === "") return UNKNOWN_CLASS;
  const flags = { clustered: false, collapsed: false, refreshed: false };
  let base = norm;
  for (let stripped = true; stripped;) {
    stripped = false;
    for (const [suffix, flag] of SUFFIXES) {
      if (base.endsWith(`-${suffix}`)) {
        base = base.slice(0, -suffix.length - 1);
        flags[flag] = true;
        stripped = true;
      }
    }
  }
  const entry = BASE_STATE_MAP.get(base) ?? BASE_PREFIXES.find(([prefix]) => base.startsWith(prefix))?.[1] ?? UNKNOWN;
  const origin = flags.refreshed && entry.origin === "none" ? "fetched" : entry.origin;
  return Object.freeze({ outcome: entry.outcome, origin, ...flags });
}

const ASCII_SPACE = " \t\n\v\f\r";
const EDGE_SPACE = /^[ \t\n\v\f\r]+|[ \t\n\v\f\r]+$/g;
const ASCII_LOWER = "abcdefghijklmnopqrstuvwxyz";

/** Whether a logged state is empty once its ASCII edge whitespace is trimmed, as the spec trims it. */
export const isBlankCacheState = (value: string) => value.replace(EDGE_SPACE, "") === "";

/** Uppercases ASCII a-z only, as the spec's `normalize` does; other characters are left as they are. */
export const asciiUpper = (value: string) => value.replace(/[a-z]+/g, (run) => run.toUpperCase());

/** `asciiUpper` in DuckDB SQL: `upper()` would case-fold non-ASCII letters too. */
export const asciiUpperSql = (expr: string) =>
  `translate(${expr}, '${ASCII_LOWER}', '${ASCII_LOWER.toUpperCase()}')`;

const MEMO_MAX = 1024;
const memo = new Map<string, CacheStateClass>();

/** What a logged `fastly.info.state` says happened. Non-strings are unknown. */
export function classifyCacheState(state: unknown): CacheStateClass {
  if (typeof state !== "string") return UNKNOWN_CLASS;
  let out = memo.get(state);
  if (!out) {
    out = classifyNormalized(asciiUpper(state.replace(EDGE_SPACE, "")));
    if (memo.size >= MEMO_MAX) memo.clear();
    memo.set(state, out);
  }
  return out;
}

export const cacheOutcome = (state: unknown): CacheOutcome => classifyCacheState(state).outcome;
export const cacheOrigin = (state: unknown): CacheOrigin => classifyCacheState(state).origin;

const sqlLiteral = (value: string) => `'${value.replaceAll("'", "''")}'`;
const regexEscape = (value: string) => value.replace(/[\\^$.*+?()[\]{}|]/g, "\\$&");
const alternation = (values: readonly string[]) => values.map(regexEscape).join("|");
const tailRegex = (suffixes: readonly string[]) => `(?:-(?:${alternation(suffixes)}))`;
const ALL_TAIL = tailRegex(SUFFIXES.map(([suffix]) => suffix));
const NON_REFRESH_TAIL = tailRegex(SUFFIXES.map(([suffix]) => suffix).filter((s) => !REFRESH_SUFFIXES.includes(s)));

function normalizedSql(column: string): string {
  const raw = `CAST(${column} AS VARCHAR)`;
  const normalized = asciiUpperSql(`trim(COALESCE(${raw}, ''), ${sqlLiteral(ASCII_SPACE)})`);
  // DuckDB-Wasm's translate is expensive per row. Canonical states already need neither trim nor folding.
  return `(CASE WHEN regexp_full_match(${raw}, '[A-Z-]+') THEN ${raw} ELSE ${normalized} END)`;
}

function refreshedSql(norm: string): string {
  return REFRESH_SUFFIXES.length
    ? `regexp_matches(${norm}, ${sqlLiteral(`-(?:${alternation(REFRESH_SUFFIXES)})${ALL_TAIL}*$`)})`
    : "FALSE";
}

/** Whether the state's base is one of `states` or starts with one of `prefixes`; never NULL. */
function baseMatchSql(norm: string, entries: (e: Entry) => boolean, excludeRefreshed = false): string {
  const states = BASE_STATES.filter(([, e]) => entries(e)).map(([state]) => state);
  const prefixes = BASE_PREFIXES.filter(([, e]) => entries(e)).map(([prefix]) => prefix);
  if (!states.length && !prefixes.length) return "FALSE";
  if (!prefixes.length) {
    const tail = excludeRefreshed ? NON_REFRESH_TAIL : ALL_TAIL;
    return `regexp_matches(${norm}, ${sqlLiteral(`^(?:${alternation(states)})${tail}*$`)})`;
  }
  const base = `regexp_replace(${norm}, ${sqlLiteral(`${ALL_TAIL}+$`)}, '')`;
  const parts = [...(states.length ? [`(?:${alternation(states)})$`] : []), `(?:${alternation(prefixes)})`];
  const match = `regexp_matches(${base}, ${sqlLiteral(`^(?:${parts.join("|")})`)})`;
  return excludeRefreshed ? `(${match} AND NOT ${refreshedSql(norm)})` : match;
}

/** DuckDB predicate: the state at `column` classifies as one of `outcomes`. Never NULL. */
export function cacheOutcomeInSql(column: string, outcomes: readonly CacheOutcome[]): string {
  const norm = normalizedSql(column);
  const wanted = new Set(outcomes);
  if (wanted.has(UNKNOWN.outcome)) {
    const others = baseMatchSql(norm, (e) => !wanted.has(e.outcome));
    return others === "FALSE" ? "TRUE" : `(NOT ${others})`;
  }
  return baseMatchSql(norm, (e) => wanted.has(e.outcome));
}

/** DuckDB expression: the state's outcome name (`hit`, `miss`, ...). */
export function cacheOutcomeSql(column: string): string {
  const norm = normalizedSql(column);
  const whens = CACHE_OUTCOMES.filter((o) => o !== UNKNOWN.outcome)
    .map((o) => [o, baseMatchSql(norm, (e) => e.outcome === o)] as const)
    .filter(([, sql]) => sql !== "FALSE")
    .map(([o, sql]) => `WHEN ${sql} THEN ${sqlLiteral(o)}`);
  return `(CASE ${whens.join(" ")} ELSE ${sqlLiteral(UNKNOWN.outcome)} END)`;
}

/** DuckDB predicate: no origin request was made for the state at `column`. Never NULL. */
export function cacheNoOriginSql(column: string): string {
  return baseMatchSql(normalizedSql(column), (e) => e.origin === "none", true);
}

/** DuckDB expression: the state's origin value (`none`, `fetched` or `unknown`). */
export function cacheOriginSql(column: string): string {
  const norm = normalizedSql(column);
  const none = baseMatchSql(norm, (e) => e.origin === "none", true);
  const fetched = baseMatchSql(norm, (e) => e.origin === "fetched" || e.origin === "none");
  return `(CASE WHEN ${none} THEN 'none' WHEN ${fetched} THEN 'fetched' ELSE 'unknown' END)`;
}

export type CacheRatioName = keyof typeof spec.ratios;
type RatioSpec = { numerator: readonly CacheOutcome[]; denominator: readonly CacheOutcome[] };
export const CACHE_RATIOS = spec.ratios as Record<CacheRatioName, RatioSpec>;

type OutcomeCounts = Partial<Record<CacheOutcome, number>>;

/** A spec ratio's numerator and denominator from per-outcome counts (missing outcomes count 0). */
export function cacheRatioCounts(counts: OutcomeCounts, name: CacheRatioName = "hit_ratio") {
  const { numerator, denominator } = CACHE_RATIOS[name];
  const total = (outcomes: readonly CacheOutcome[]) => outcomes.reduce((sum, o) => sum + (counts[o] ?? 0), 0);
  return { numerator: total(numerator), denominator: total(denominator) };
}

/** A spec ratio from per-outcome counts, times `scale`; null when its denominator is 0. */
export function cacheRatio(counts: OutcomeCounts, name: CacheRatioName = "hit_ratio", scale = 1): number | null {
  const { numerator, denominator } = cacheRatioCounts(counts, name);
  return denominator > 0 ? (numerator * scale) / denominator : null;
}

/** DuckDB predicates for a spec ratio's numerator and denominator rows. */
export function cacheRatioPartsSql(column: string, name: CacheRatioName = "hit_ratio") {
  const { numerator, denominator } = CACHE_RATIOS[name];
  return { numerator: cacheOutcomeInSql(column, numerator), denominator: cacheOutcomeInSql(column, denominator) };
}

/**
 * DuckDB aggregate: a spec ratio over the rows (and `rowFilter`, when given), times
 * `scale` (100 for percent); NULL when its denominator is 0.
 */
export function cacheRatioSql(column: string, name: CacheRatioName = "hit_ratio", scale = 1, rowFilter?: string): string {
  const { numerator, denominator } = cacheRatioPartsSql(column, name);
  const where = (pred: string) => `FILTER (WHERE ${rowFilter ? `(${rowFilter}) AND ` : ""}${pred})`;
  return `(COUNT(*) ${where(numerator)} * ${Number(scale).toFixed(1)} / NULLIF(COUNT(*) ${where(denominator)}, 0))`;
}
