export type BotRow = { id: string; name: string; category: string; request_count: number };

export type WellKnownBot = {
  id: string;
  name: string;
  category: string;
  patterns: RegExp[];
  patternTexts: readonly string[];
  referralStems: readonly string[];
  verificationDomains: readonly string[];
  aliases: readonly string[];
};

/** High-Scale classifies the top 2,000 user agents by request count. */
export const BOT_UA_CLASSIFY_LIMIT = 2000;
const UA_CACHE_LIMIT = 10_000;

let catalog: Promise<WellKnownBot[]> | undefined;
let cachedBots: readonly WellKnownBot[] | undefined;
let cachedGeneration: string | null | undefined;
let inFlightSourceConfig:
  | Promise<{ enabledUaSourceIds: readonly string[]; generation: string | null } | null>
  | undefined;
const matchCache = new Map<string, readonly WellKnownBot[]>();

// Python str.title(): upper-case the first letter of every letter run.
export function titleCase(id: string): string {
  return id
    .replace(/-/g, " ")
    .replace(/[A-Za-z]+/g, (w) => w[0].toUpperCase() + w.slice(1).toLowerCase());
}

function compile(pattern: string): RegExp[] {
  try {
    return [new RegExp(pattern, "i")];
  } catch {
    return [];
  }
}

export function applyBotSourceConfiguration(
  all: WellKnownBot[],
  enabledUaSourceIds: readonly string[],
): WellKnownBot[] {
  return enabledUaSourceIds.includes("well-known-bots") ? all : [];
}

function classifierUrl(): string {
  if (process.env.NEXT_PUBLIC_API_URL) {
    return `${process.env.NEXT_PUBLIC_API_URL}/api/bot-sources/classifier`;
  }
  const loc = (globalThis as { location?: { origin?: string; protocol?: string } }).location;
  if (
    loc?.origin &&
    loc.origin !== "null" &&
    (loc.protocol === "http:" ||
      loc.protocol === "https:" ||
      loc.origin.startsWith("http://") ||
      loc.origin.startsWith("https://"))
  ) {
    return `${loc.origin}/api/bot-sources/classifier`;
  }
  if (typeof window !== "undefined") {
    return "/api/bot-sources/classifier";
  }
  const port = process.env.NEXT_PUBLIC_BACKEND_PORT || "8000";
  const base = process.env.API_PROXY_URL || `http://127.0.0.1:${port}`;
  return `${base}/api/bot-sources/classifier`;
}

async function fetchEnabledUaSourceIds(): Promise<{
  enabledUaSourceIds: readonly string[];
  generation: string | null;
} | null> {
  if (typeof fetch !== "function") return null;
  try {
    const response = await fetch(classifierUrl(), { credentials: "same-origin" });
    if (!response.ok) return null;
    const value = (await response.json()) as {
      enabled_ua_source_ids?: unknown;
      generation?: unknown;
    };
    if (!Array.isArray(value.enabled_ua_source_ids)) return null;
    if (value.generation !== null && typeof value.generation !== "string") return null;
    return {
      enabledUaSourceIds: value.enabled_ua_source_ids.filter(
        (id): id is string => typeof id === "string",
      ),
      generation: value.generation,
    };
  } catch {
    return null;
  }
}

function loadEnabledUaSourceIds(): Promise<{
  enabledUaSourceIds: readonly string[];
  generation: string | null;
} | null> {
  // Coalesce concurrent section loads (for example /security sections) without masking
  // subsequent sequential config/generation changes.
  if (!inFlightSourceConfig) {
    inFlightSourceConfig = fetchEnabledUaSourceIds().finally(() => {
      inFlightSourceConfig = undefined;
    });
  }
  return inFlightSourceConfig;
}

// The seed is ~40 KB, so it loads only when a page first classifies.
export async function loadWellKnownBots(): Promise<WellKnownBot[]> {
  const config = await loadEnabledUaSourceIds();
  if (!config) {
    cachedBots = [];
    cachedGeneration = undefined;
    matchCache.clear();
    return [];
  }
  if (cachedBots && cachedGeneration === config.generation) return [...cachedBots];
  catalog ??= import("./well-known-bots.generated").then(({ WELL_KNOWN_BOTS }) => {
    const parsed = WELL_KNOWN_BOTS.map(([id, category, patterns, referralStems, verificationDomains, aliases]) => ({
      id,
      name: titleCase(id),
      category,
      patterns: patterns.flatMap(compile),
      patternTexts: patterns,
      referralStems,
      verificationDomains,
      aliases,
    }));
    return parsed;
  });
  const configured = applyBotSourceConfiguration(await catalog, config.enabledUaSourceIds);
  cachedBots = configured;
  cachedGeneration = config.generation;
  matchCache.clear();
  return configured;
}

export function resetBotSourceCacheForTests(): void {
  catalog = undefined;
  cachedBots = undefined;
  cachedGeneration = undefined;
  inFlightSourceConfig = undefined;
  matchCache.clear();
}

/** Returns already-loaded well-known bots synchronously, or undefined before `loadWellKnownBots()` settles. */
export function getCachedWellKnownBots(): readonly WellKnownBot[] | undefined {
  return cachedBots;
}

/** Synchronous twin of `classifyUserAgentCounts` given preloaded bot rules, returning both rows and distinct matched requests. */
export function classifyUserAgentCountsSync(
  rows: Iterable<readonly [ua: string, count: number]>,
  n: number,
  all: readonly WellKnownBot[],
): { top: BotRow[]; matchedRequests: number } {
  const counts = new Map<string, BotRow>();
  let matchedRequests = 0;
  for (const [ua, count] of rows) {
    const matches = matchWellKnownBots(all, ua);
    if (!matches.length) continue;
    matchedRequests += count;
    for (const bot of matches) {
      let row = counts.get(bot.id);
      if (!row) {
        row = { id: bot.id, name: bot.name, category: bot.category, request_count: 0 };
        counts.set(bot.id, row);
      }
      row.request_count += count;
    }
  }
  return {
    top: [...counts.values()]
      .sort((a, b) => b.request_count - a.request_count || a.id.localeCompare(b.id))
      .slice(0, n),
    matchedRequests,
  };
}

/** Every entry whose patterns match the user agent, in catalog order. */
export function matchWellKnownBots(all: readonly WellKnownBot[], ua: string): readonly WellKnownBot[] {
  if (!ua) return [];
  const cached = matchCache.get(ua);
  if (cached) return cached;
  const matched = all.filter((bot) => bot.patterns.some((p) => p.test(ua)));
  if (matchCache.size >= UA_CACHE_LIMIT) matchCache.clear();
  matchCache.set(ua, matched);
  return matched;
}

/**
 * Cloud port of backend classify_ua_counts: every well-known bot whose
 * patterns match a user agent gains that user agent's count.
 */
export async function classifyUserAgentCounts(
  rows: Iterable<readonly [ua: string, count: number]>,
  n: number,
): Promise<BotRow[]> {
  const all = await loadWellKnownBots();
  const counts = new Map<string, BotRow>();
  for (const [ua, count] of rows) {
    for (const bot of matchWellKnownBots(all, ua)) {
      let row = counts.get(bot.id);
      if (!row) {
        row = { id: bot.id, name: bot.name, category: bot.category, request_count: 0 };
        counts.set(bot.id, row);
      }
      row.request_count += count;
    }
  }
  return [...counts.values()]
    .sort((a, b) => b.request_count - a.request_count || a.id.localeCompare(b.id))
    .slice(0, n);
}
