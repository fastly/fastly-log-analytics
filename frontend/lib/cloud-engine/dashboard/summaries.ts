import {
  GENERATED_BOOLEAN_CARD_FIELDS,
  GENERATED_CANONICAL_SYSTEM_FIELD_NAMES,
  GENERATED_CARD_FIELDS,
  GENERATED_CARD_LABELS,
  GENERATED_CLOUD_CARD_CATEGORIES,
  GENERATED_NUMBER_CARD_FIELDS,
  GENERATED_SYSTEM_FIELD_PREFIXES,
} from "../../generated/catalogMeta.generated";
import { compactTag, fnv1a64, parseCompactTags } from "../parquet-key";
import type { FileRollupData, Scalar } from "./engine";
import { Hll } from "./hll";
import type { ManifestFile } from "./manifest";

export type CardTint = { bg: string; border: string; dot: string };

export type CardCategory = {
  id: string;
  label: string;
  cardIds: string[];
  tint: CardTint;
};

// v3 CARD_CATEGORIES derived from catalogMeta.generated.ts (generated from backend/core/catalog.py).
export const CARD_CATEGORIES: CardCategory[] = GENERATED_CLOUD_CARD_CATEGORIES;

export const CARD_LABELS: Record<string, string> = GENERATED_CARD_LABELS;

export const CARD_FIELDS = GENERATED_CARD_FIELDS;
export type CardField = (typeof CARD_FIELDS)[number];

/** A custom log field marked "Show in dashboard" (session `custom_dashboard_cards`). */
export type CustomCard = {
  id: string;
  label: string;
  type: "string" | "number" | "bigint" | "boolean";
};

export const CUSTOM_DUCKDB_TYPES = {
  string: "VARCHAR",
  number: "DOUBLE",
  bigint: "BIGINT",
  boolean: "BOOLEAN",
} as const;

export function integerScalar(value: bigint): number | string {
  const numeric = Number(value);
  return Number.isSafeInteger(numeric) ? numeric : String(value);
}

const SYSTEM_EXACT = new Set<string>(GENERATED_CANONICAL_SYSTEM_FIELD_NAMES);
const SYSTEM_PREFIXES = [...GENERATED_SYSTEM_FIELD_PREFIXES, "rum_", "lt_", "_"];

/**
 * v3 useDashboardCardDefinitions: system-managed CMCD, edge, and RUM fields
 * never get a card, nor do duplicates of a built-in card. Underscore fields
 * such as `_bot_name` render from the bots section instead.
 */
export function customCards(cards: readonly CustomCard[] | undefined) {
  const builtIn = new Set<string>(CARD_FIELDS);
  const seen = new Set<string>();
  return (cards ?? []).filter((card) => {
    if (
      builtIn.has(card.id) ||
      seen.has(card.id) ||
      SYSTEM_EXACT.has(card.id) ||
      SYSTEM_PREFIXES.some((prefix) => card.id.startsWith(prefix))
    ) {
      return false;
    }
    seen.add(card.id);
    return true;
  });
}

/** Stable key of the custom fields a run aggregates, in request order. */
export function customFieldsKey(
  cards: readonly Pick<CustomCard, "id" | "type">[],
): string {
  return cards.map((card) => `${card.id}:${card.type}`).join(",");
}

/** `flp_summary` written by compute/cloud/src/ingest/summary.rs `SUMMARY_VERSION`. */
export const SUPPORTED_SUMMARY_VERSIONS: ReadonlySet<string> = new Set(["3", "4"]);
export const SUMMARY_VERSION = "4";

export const COUNT_EPS = 1e-9;

export function countsEqual(a: number, b: number): boolean {
  return Math.abs(a - b) <= COUNT_EPS * Math.max(1, Math.abs(b));
}

export function parseSummaryMinSampleProb(
  kvMetadata: readonly { key: string; value?: string }[] | undefined,
): number | undefined {
  const raw = kvMetadata?.find((kv) => kv.key === "flp_summary_min_sample_prob")?.value;
  if (raw === undefined || raw === "") return undefined;
  const prob = Number(raw);
  return Number.isFinite(prob) && prob > 0 && prob < 1 ? prob : undefined;
}

export function samplingMeta(minSampleProb: number | undefined): {
  sampling?: { weighted: true; min_sample_prob: number };
} {
  return minSampleProb !== undefined && Number.isFinite(minSampleProb) && minSampleProb > 0 && minSampleProb < 1
    ? { sampling: { weighted: true, min_sample_prob: minSampleProb } }
    : {};
}

const BOOLEAN_FIELDS = new Set(GENERATED_BOOLEAN_CARD_FIELDS);
const NUMBER_FIELDS = new Set(GENERATED_NUMBER_CARD_FIELDS);

export function normalizeDashboardValue(
  field: string,
  value: Scalar | null | undefined,
): Scalar | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string" && value === "") return null;
  if (field === "ttl" || field === "age") {
    const n = Number(value);
    return Number.isFinite(n) ? Math.round(n) : null;
  }
  if (field === "conn_requests") {
    const n = Number(value);
    if (!Number.isFinite(n) || n <= 0) return null;
    if (n === 1) return "1";
    if (n <= 5) return "2–5";
    if (n <= 20) return "6–20";
    return "21+";
  }
  return value;
}

/** A custom field a run aggregates and its value type. */
export type CustomField = Pick<CustomCard, "id" | "type">;

/** Summaries store every value as text; this restores the raw column's type. */
export function summaryValue(
  field: string,
  value: string,
  type?: CustomField["type"],
): Scalar | null {
  if (type === "bigint") return /^-?\d+$/.test(value) ? integerScalar(BigInt(value)) : null;
  if (type === "boolean" || (!type && BOOLEAN_FIELDS.has(field))) return value === "true";
  if (type === "number" || (!type && NUMBER_FIELDS.has(field))) {
    const n = Number(value);
    return value === "" || Number.isNaN(n) ? null : n;
  }
  return normalizeDashboardValue(field, value);
}

/** FNV-1a 64 over each name followed by `\n` (`compute/cloud/src/ingest/bundle.rs` `fingerprint`). */
export function fingerprint(names: readonly string[]): bigint {
  return fnv1a64(names);
}

/** `c{count}-n{rows}-h{fp}.parquet` of the sorted source names. */
function covering(names: string[], rows: number): string {
  const sorted = [...names].sort();
  return `c${sorted.length}-n${rows}-h${fingerprint(sorted).toString(16).padStart(16, "0")}.parquet`;
}

const RAW_WINDOW =
  /(?:^|\/)processed\/request\/(year=\d+\/month=\d+\/day=\d+\/)hour=(\d{2})\/window=(\d+-\d+-[^/]*-n(\d+))\.parquet$/;
const RAW_COMPACT =
  /(?:^|\/)processed\/request\/(year=\d+\/month=\d+\/day=\d+\/)hour=(\d{2})\/(?:catalog1\/[0-9a-f]{64}\/)?compact=(\d+-\d+-c(\d+)-n(\d+)(?:-[0-9a-f]+)?)\.parquet$/;
const RAW_DAY_COMPACT =
  /(?:^|\/)processed\/request\/(year=\d+\/month=\d+\/day=\d+\/)(?:catalog1\/[0-9a-f]{64}\/)?compact=(\d+-\d+-c(\d+)-n(\d+)(?:-[0-9a-f]+)?)\.parquet$/;

export const isDayCompactKey = (key: string): boolean => RAW_DAY_COMPACT.test(key);
export const isHourCompactKey = (key: string): boolean => RAW_COMPACT.test(key);
const HOUR_MS = 3_600_000;
const QUARTER_MS = 900_000;

function utcHourKey(ms: number): string {
  const d = new Date(ms);
  const y = d.getUTCFullYear();
  const m = String(d.getUTCMonth() + 1).padStart(2, "0");
  const day = String(d.getUTCDate()).padStart(2, "0");
  const hh = String(d.getUTCHours()).padStart(2, "0");
  return `year=${y}/month=${m}/day=${day}/hour=${hh}/`;
}
const WINDOW_SUMMARY =
  /(?:^|\/)processed\/summary\/request\/(year=\d+\/month=\d+\/day=\d+\/hour=\d{2}\/)summary=([^/]+)\.parquet$/;
const HOUR_BUNDLE =
  /(?:^|\/)processed\/summary_bundle\/request\/(?:sha256=[0-9a-f]{64}\/)?(year=\d+\/month=\d+\/day=\d+\/)hour_bundle=(\d{2})-(c(\d+)-n(\d+)-h[0-9a-f]{16}\.parquet)$/;
const OPEN_BUNDLE =
  /(?:^|\/)processed\/summary_bundle\/request\/(?:sha256=[0-9a-f]{64}\/)?(year=\d+\/month=\d+\/day=\d+\/)open_bundle=(\d{2})-(\d+)-(c(\d+)-n(\d+)-h[0-9a-f]{16}\.parquet)$/;
const SUB_BUNDLE =
  /(?:^|\/)processed\/summary_bundle\/request\/(?:sha256=[0-9a-f]{64}\/)?(year=\d+\/month=\d+\/day=\d+\/)sub_bundle=(\d{2})-(00|15|30|45)-(c(\d+)-n(\d+)-h[0-9a-f]{16}\.parquet)$/;
const DAY_BUNDLE =
  /(?:^|\/)processed\/summary_bundle\/request\/(?:sha256=[0-9a-f]{64}\/)?(year=\d+\/month=\d+\/day=\d+\/)day_bundle=(c(\d+)-n(\d+)-h[0-9a-f]{16}\.parquet)$/;

export type SummaryUse = { file: ManifestFile; covers: ManifestFile[] };

export type SummaryPlan = {
  summaries: SummaryUse[];
  /** Window files no summary answers exactly. */
  raw: ManifestFile[];
};

type RawWindow = {
  file: ManifestFile;
  day: string;
  hour: string;
  suffix: string;
  rows: number;
  sources: number;
  compacted: boolean;
};

/**
 * Picks the summaries that answer raw windows wholly inside [fromMs, toMs).
 * A window summary answers its own window; a bundle is used only when its name
 * proves it covers exactly the remaining windows of its hour or day, so a late,
 * missing or extra window sends that hour or day back to raw Parquet.
 */
export function planSummaries(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): SummaryPlan {
  const interior = new Map<string, RawWindow>();
  const rawIds = new Map<string, string>();
  const partialHours = new Set<string>();
  const partialDays = new Set<string>();
  const dayCompactHours = new Set<string>();
  const compactSpansByHour = new Map<string, { startMs: number; endMs: number }[]>();
  const invalidCompactHours = new Set<string>();
  const interiorDayCompacts: {
    id: string;
    file: ManifestFile;
    day: string;
    rows: number;
    sources: number;
    startMs: number;
    endMs: number;
  }[] = [];
  // Earliest start of an hour's raw files outside the range: an open bundle
  // ending at or before it cannot hold their rows.
  const outsideFrom = new Map<string, number>();
  for (const file of rawFiles) {
    const windowMatch = RAW_WINDOW.exec(file.key);
    const compactMatch = windowMatch ? null : RAW_COMPACT.exec(file.key);
    const dayCompactMatch =
      windowMatch || compactMatch ? null : RAW_DAY_COMPACT.exec(file.key);
    if (dayCompactMatch) {
      const day = dayCompactMatch[1];
      const startMs = Date.parse(file.start);
      const endMs = Date.parse(file.end);
      if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
        partialDays.add(day);
        for (let h = 0; h < 24; h++) {
          const hk = `${day}hour=${String(h).padStart(2, "0")}/`;
          partialHours.add(hk);
          dayCompactHours.add(hk);
        }
        continue;
      }
      for (let hMs = Math.floor(startMs / HOUR_MS) * HOUR_MS; hMs < endMs; hMs += HOUR_MS) {
        const hk = utcHourKey(hMs);
        partialHours.add(hk);
        dayCompactHours.add(hk);
      }
      if (startMs < fromMs || endMs > toMs) {
        partialDays.add(day);
        continue;
      }
      const id = `${day}compact=${dayCompactMatch[2]}`;
      rawIds.set(file.key, id);
      interiorDayCompacts.push({
        id,
        file,
        day,
        rows: Number(dayCompactMatch[4]),
        sources: Number(dayCompactMatch[3]),
        startMs,
        endMs,
      });
      continue;
    }
    if (!windowMatch && !compactMatch) continue;
    const day = (windowMatch ?? compactMatch)![1];
    const hour = (windowMatch ?? compactMatch)![2];
    if (compactMatch) {
      const hourKey = `${day}hour=${hour}/`;
      const startMs = Date.parse(file.start);
      const endMs = Date.parse(file.end);
      if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
        invalidCompactHours.add(hourKey);
      } else {
        compactSpansByHour.set(hourKey, [
          ...(compactSpansByHour.get(hourKey) ?? []),
          { startMs, endMs },
        ]);
      }
    }
    if (Date.parse(file.start) < fromMs || Date.parse(file.end) > toMs) {
      const hourKey = `${day}hour=${hour}/`;
      partialHours.add(hourKey);
      partialDays.add(day);
      outsideFrom.set(
        hourKey,
        Math.min(outsideFrom.get(hourKey) ?? Infinity, Date.parse(file.start)),
      );
      continue;
    }
    if (windowMatch) {
      const id = `${day}hour=${hour}/${windowMatch[3]}`;
      rawIds.set(file.key, id);
      interior.set(id, {
        file,
        day,
        hour,
        suffix: windowMatch[3],
        rows: Number(windowMatch[4]),
        sources: 1,
        compacted: false,
      });
    } else if (compactMatch) {
      const id = `${day}hour=${hour}/compact=${compactMatch[3]}`;
      rawIds.set(file.key, id);
      interior.set(id, {
        file,
        day,
        hour,
        suffix: compactMatch[3],
        rows: Number(compactMatch[5]),
        sources: Number(compactMatch[4]),
        compacted: true,
      });
    }
  }
  const claimed = new Set<string>();
  const summaries: SummaryUse[] = [];
  const byKind = (re: RegExp) =>
    summaryFiles.flatMap((file) => {
      const match = re.exec(file.key);
      return match ? [{ file, match }] : [];
    });
  const unclaimed = (pred: (w: RawWindow) => boolean) =>
    [...interior].filter(([id, w]) => !claimed.has(id) && pred(w));
  const claim = (file: ManifestFile, windows: [string, RawWindow][]) => {
    for (const [id] of windows) claimed.add(id);
    summaries.push({ file, covers: windows.map(([, w]) => w.file) });
  };
  const hourBundleName = (windows: RawWindow[]) =>
    covering(
      windows.map((w) => `summary=${w.suffix}.parquet`),
      windows.reduce((sum, w) => sum + w.rows, 0),
    );

  const openBundles = byKind(OPEN_BUNDLE).sort(
    (a, b) =>
      Number(b.match[3]) - Number(a.match[3]) ||
      Number(b.match[5]) - Number(a.match[5]),
  );
  // Discovery lists an open bundle with only the windows its coverage leaves out, so the
  // windows without a listed summary are the set it must name exactly; late windows sorting
  // inside its range stay with their own summaries.
  const listedWindows = new Set(
    byKind(WINDOW_SUMMARY).map(({ match }) => `${match[1]}${match[2]}`),
  );
  for (const { file, match } of openBundles) {
    if (dayCompactHours.has(`${match[1]}hour=${match[2]}/`)) continue;
    const endMs = Number(match[3]);
    const windows = unclaimed(
      (w) =>
        w.day === match[1] &&
        w.hour === match[2] &&
        Date.parse(w.file.end) <= endMs,
    );
    if (windows.length === 0) continue;
    const unlisted = windows.filter(([id]) => !listedWindows.has(id));
    if (
      unlisted.length > 0 &&
      unlisted.every(([, w]) => !w.compacted) &&
      unlisted.reduce((sum, [, w]) => sum + w.rows, 0) === Number(match[6]) &&
      hourBundleName(unlisted.map(([, w]) => w)) === match[4]
    ) {
      claim(file, unlisted);
      continue;
    }
    const rowsOf = (set: [string, RawWindow][]) => set.reduce((sum, [, w]) => sum + w.rows, 0);
    // Under steady ingest, windows ending at the bundle's last slot may land after it
    // was built: those carry their own listed summaries, and the bundle holds the rest.
    const held = rowsOf(windows) === Number(match[6]) ? windows
      : unlisted.some(([, w]) => w.compacted) && rowsOf(unlisted) === Number(match[6]) ? unlisted : null;
    if (!held) continue;
    const list = held.map(([, w]) => w);
    const hasCompact = list.some((w) => w.compacted);
    // A live tail window that starts after the bundle and crosses `toMs`
    // leaves the bundle's own rows wholly inside the range.
    const matchesOpen = hasCompact
      ? endMs <= toMs &&
        endMs <= (outsideFrom.get(`${match[1]}hour=${match[2]}/`) ?? Infinity) &&
        list.reduce((sum, w) => sum + w.sources, 0) <= Number(match[5])
      : hourBundleName(list) === match[4];
    if (matchesOpen) {
      claim(file, held);
    }
  }
  const rowsOf = (set: [string, RawWindow][]) => set.reduce((sum, [, w]) => sum + w.rows, 0);
  const subBundles = byKind(SUB_BUNDLE).sort(
    (a, b) =>
      Number(b.match[5]) - Number(a.match[5]) ||
      Number(b.match[6]) - Number(a.match[6]) ||
      (a.file.key < b.file.key ? 1 : a.file.key > b.file.key ? -1 : 0),
  );
  const claimedSubQuarters = new Set<number>();
  const hasStraddlingCompact = (hourKey: string, qStart: number, qEnd: number) =>
    invalidCompactHours.has(hourKey) ||
    (compactSpansByHour.get(hourKey) ?? []).some(
      (span) =>
        span.startMs < qEnd &&
        span.endMs > qStart &&
        (span.startMs < qStart || span.endMs > qEnd),
    );
  for (const { file, match } of subBundles) {
    const hourKey = `${match[1]}hour=${match[2]}/`;
    if (dayCompactHours.has(hourKey)) continue;
    const qStart = Date.parse(file.start);
    const qEnd = Date.parse(file.end);
    if (!Number.isFinite(qStart) || !Number.isFinite(qEnd) || qEnd <= qStart) continue;
    if (qStart < fromMs || qEnd > toMs) continue;
    if (qStart % QUARTER_MS !== 0 || qEnd - qStart !== QUARTER_MS) continue;
    if (utcHourKey(qStart) !== hourKey || new Date(qStart).getUTCMinutes() !== Number(match[3])) {
      continue;
    }
    if (claimedSubQuarters.has(qStart)) continue;
    const windows = unclaimed((w) => {
      if (w.day !== match[1] || w.hour !== match[2]) return false;
      const wStart = Date.parse(w.file.start);
      const wEnd = Date.parse(w.file.end);
      return Number.isFinite(wStart) && Number.isFinite(wEnd) && wStart >= qStart && wEnd <= qEnd;
    });
    if (windows.length === 0) continue;
    const unlisted = windows.filter(([id]) => !listedWindows.has(id));
    if (
      unlisted.length > 0 &&
      unlisted.every(([, w]) => !w.compacted) &&
      rowsOf(unlisted) === Number(match[6]) &&
      hourBundleName(unlisted.map(([, w]) => w)) === match[4]
    ) {
      claim(file, unlisted);
      claimedSubQuarters.add(qStart);
      continue;
    }
    const held = rowsOf(windows) === Number(match[6])
      ? windows
      : unlisted.some(([, w]) => w.compacted) && rowsOf(unlisted) === Number(match[6])
        ? unlisted
        : null;
    if (!held) continue;
    const list = held.map(([, w]) => w);
    const hasCompact = list.some((w) => w.compacted);
    const matchesSub = hasCompact
      ? !hasStraddlingCompact(hourKey, qStart, qEnd) &&
        list.reduce((sum, w) => sum + w.sources, 0) <= Number(match[5])
      : hourBundleName(list) === match[4];
    if (matchesSub) {
      claim(file, held);
      claimedSubQuarters.add(qStart);
    }
  }
  for (const { file, match } of byKind(WINDOW_SUMMARY)) {
    const id = `${match[1]}${match[2]}`;
    if (interior.has(id) && !claimed.has(id)) {
      claim(file, [[id, interior.get(id)!]]);
    }
  }
  for (const { file, match } of byKind(HOUR_BUNDLE)) {
    if (dayCompactHours.has(`${match[1]}hour=${match[2]}/`)) continue;
    const windows = unclaimed((w) => w.day === match[1] && w.hour === match[2]);
    if (windows.length === 0) continue;
    const list = windows.map(([, w]) => w);
    const hasCompact = list.some((w) => w.compacted);
    const matchesHour = hasCompact
      ? !partialHours.has(`${match[1]}hour=${match[2]}/`) &&
        list.reduce((sum, w) => sum + w.sources, 0) <= Number(match[4]) &&
        list.reduce((sum, w) => sum + w.rows, 0) === Number(match[5])
      : hourBundleName(list) === match[3];
    if (matchesHour) {
      claim(file, windows);
    }
  }
  for (const { file, match } of byKind(DAY_BUNDLE)) {
    const windows = unclaimed((w) => w.day === match[1]);
    const dayCompacts = interiorDayCompacts.filter(
      (dc) => dc.day === match[1] && !claimed.has(dc.id),
    );
    if (windows.length === 0 && dayCompacts.length === 0) continue;
    if (dayCompacts.length > 0) {
      const bundleStart = Date.parse(file.start);
      const bundleEnd = Date.parse(file.end);
      const dayAlreadyClaimed =
        [...interior].some(([id, w]) => w.day === match[1] && claimed.has(id)) ||
        interiorDayCompacts.some((dc) => dc.day === match[1] && claimed.has(dc.id));
      if (
        partialDays.has(match[1]) ||
        dayAlreadyClaimed ||
        bundleStart < fromMs ||
        bundleEnd > toMs
      ) {
        continue;
      }
      const totalRows =
        windows.reduce((sum, [, w]) => sum + w.rows, 0) +
        dayCompacts.reduce((sum, dc) => sum + dc.rows, 0);
      const touchedHours = new Set<string>();
      for (const [, w] of windows) touchedHours.add(`${w.day}hour=${w.hour}/`);
      for (const dc of dayCompacts) {
        for (let hMs = Math.floor(dc.startMs / HOUR_MS) * HOUR_MS; hMs < dc.endMs; hMs += HOUR_MS) {
          touchedHours.add(utcHourKey(hMs));
        }
      }
      if (
        Number(match[3]) >= 1 &&
        Number(match[3]) <= touchedHours.size &&
        totalRows === Number(match[4])
      ) {
        for (const [id] of windows) claimed.add(id);
        for (const dc of dayCompacts) claimed.add(dc.id);
        summaries.push({
          file,
          covers: [...windows.map(([, w]) => w.file), ...dayCompacts.map((dc) => dc.file)],
        });
      }
      continue;
    }
    const hours = new Map<string, RawWindow[]>();
    for (const [, w] of windows) {
      hours.set(w.hour, [...(hours.get(w.hour) ?? []), w]);
    }
    const list = windows.map(([, w]) => w);
    const rows = list.reduce((sum, w) => sum + w.rows, 0);
    const hasCompact = list.some((w) => w.compacted);
    const matchesDay = hasCompact
      ? !partialDays.has(match[1]) &&
        hours.size === Number(match[3]) &&
        rows === Number(match[4])
      : covering(
          [...hours].map(
            ([hour, hourList]) =>
              `hour_bundle=${hour}-${hourBundleName(hourList)}`,
          ),
          rows,
        ) === match[2];
    if (matchesDay) {
      claim(file, windows);
    }
  }
  return {
    summaries,
    raw: rawFiles.filter((file) => {
      const id = rawIds.get(file.key);
      return !id || !claimed.has(id);
    }),
  };
}

/** Plans day bundles, hour bundles, open/quarter sub bundles, then window summaries, so the fewest files answer. */
export function planCoarsestFirst(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): { summaries: SummaryUse[]; raw: ManifestFile[] } {
  const days = summaryFiles.filter((f) => f.key.includes("/day_bundle="));
  const hours = summaryFiles.filter((f) => f.key.includes("/hour_bundle="));
  const open = summaryFiles.filter((f) => f.key.includes("/open_bundle="));
  const subs = summaryFiles.filter((f) => f.key.includes("/sub_bundle="));
  const windows = summaryFiles.filter((f) => f.key.includes("/summary="));
  const p1 = planSummaries(rawFiles, days, fromMs, toMs);
  const p2 = planSummaries(p1.raw, hours, fromMs, toMs);
  // Window summaries ride along so open and sub bundles' set proofs see which are listed.
  const p2b = planSummaries(p2.raw, [...open, ...subs, ...windows], fromMs, toMs);
  const p3 = planSummaries(p2b.raw, windows, fromMs, toMs);
  const p4 = planSummaries(p3.raw, summaryFiles, fromMs, toMs);
  return {
    summaries: [
      ...p1.summaries,
      ...p2.summaries,
      ...p2b.summaries,
      ...p3.summaries,
      ...p4.summaries,
    ],
    raw: p4.raw,
  };
}

/**
 * Answers compacted raw files of an open hour from the window summaries the
 * ingest worker wrote beside each window, so a page need not wait for the
 * hour bundle. A compact whose name tags (sorted FNV-1a of its sources' file
 * names, `telemetry/compact.rs` `compact_key`) all resolve to window summaries
 * with matching rows is answered by exactly those summaries. Compacts merged
 * from compacts name compacts that no longer exist, so an hour's remaining ones
 * are answered together only when the hour is wholly in range and its unused
 * window summaries hold exactly their rows. Several summaries answer one
 * compact, so callers must treat the plan as all or nothing.
 */
export function planCompactsFromWindows(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): SummaryPlan {
  type Window = { file: ManifestFile; rows: number; used: boolean };
  type OpenBundle = {
    file: ManifestFile;
    count: number;
    rows: number;
    endMs: number;
  };
  type HourBundleEntry = {
    file: ManifestFile;
    sources: number;
    rows: number;
    startMs: number;
    endMs: number;
    used: boolean;
  };
  const windowsByHour = new Map<string, Map<string, Window>>();
  const openByHour = new Map<string, OpenBundle>();
  const hourBundlesByHour = new Map<string, HourBundleEntry>();
  for (const file of summaryFiles) {
    const hourMatch = HOUR_BUNDLE.exec(file.key);
    if (hourMatch) {
      const hourKey = `${hourMatch[1]}hour=${hourMatch[2]}/`;
      const sources = Number(hourMatch[4]);
      const rows = Number(hourMatch[5]);
      const prev = hourBundlesByHour.get(hourKey);
      if (
        !prev ||
        sources > prev.sources ||
        (sources === prev.sources && (rows > prev.rows || (rows === prev.rows && file.key >= prev.file.key)))
      ) {
        hourBundlesByHour.set(hourKey, {
          file,
          sources,
          rows,
          startMs: Date.parse(file.start),
          endMs: Date.parse(file.end),
          used: false,
        });
      }
      continue;
    }
    const openMatch = OPEN_BUNDLE.exec(file.key);
    if (openMatch) {
      const hourKey = `${openMatch[1]}hour=${openMatch[2]}/`;
      const endMs = Number(openMatch[3]);
      const count = Number(openMatch[5]);
      const rows = Number(openMatch[6]);
      const prev = openByHour.get(hourKey);
      if (
        !prev ||
        endMs > prev.endMs ||
        (endMs === prev.endMs && count > prev.count)
      ) {
        openByHour.set(hourKey, { file, count, rows, endMs });
      }
      continue;
    }
    const match = WINDOW_SUMMARY.exec(file.key);
    const rows = match && /-n(\d+)$/.exec(match[2]);
    if (!match || !rows) continue;
    const hour = windowsByHour.get(match[1]) ?? new Map<string, Window>();
    hour.set(`window=${match[2]}.parquet`, {
      file,
      rows: Number(rows[1]),
      used: false,
    });
    windowsByHour.set(match[1], hour);
  }
  const partialHours = new Set<string>();
  const liveWindowNames = new Map<string, Set<string>>();
  const tagIndexes = new Map<string, Map<string, Window>>();
  const windowsByTag = (hourKey: string, wide: boolean) => {
    const id = `${hourKey}${wide}`;
    let index = tagIndexes.get(id);
    if (!index) {
      index = new Map();
      for (const [name, w] of windowsByHour.get(hourKey) ?? []) {
        index.set(compactTag(name, wide), w);
      }
      tagIndexes.set(id, index);
    }
    return index;
  };
  const daysWithDayCompacts = new Set<string>();
  const otherRawByHour = new Map<string, { startMs: number; endMs: number }[]>();
  const merged = new Map<
    string,
    { file: ManifestFile; rows: number; sources: number }[]
  >();
  const summaries: SummaryUse[] = [];
  const claimed = new Set<string>();
  for (const file of rawFiles) {
    const compact = RAW_COMPACT.exec(file.key);
    const rawWin = compact ? null : RAW_WINDOW.exec(file.key);
    const dayCompact = compact || rawWin ? null : RAW_DAY_COMPACT.exec(file.key);
    if (dayCompact) {
      const day = dayCompact[1];
      daysWithDayCompacts.add(day);
      const startMs = Date.parse(file.start);
      const endMs = Date.parse(file.end);
      if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
        for (let h = 0; h < 24; h++) {
          const hk = `${day}hour=${String(h).padStart(2, "0")}/`;
          partialHours.add(hk);
          otherRawByHour.set(hk, [...(otherRawByHour.get(hk) ?? []), { startMs: NaN, endMs: NaN }]);
        }
      } else {
        for (let hMs = Math.floor(startMs / HOUR_MS) * HOUR_MS; hMs < endMs; hMs += HOUR_MS) {
          const hk = utcHourKey(hMs);
          partialHours.add(hk);
          otherRawByHour.set(hk, [...(otherRawByHour.get(hk) ?? []), { startMs, endMs }]);
        }
      }
      continue;
    }
    const match = compact ?? rawWin;
    if (!match) continue;
    const hourKey = `${match[1]}hour=${match[2]}/`;
    if (rawWin) {
      const names = liveWindowNames.get(hourKey) ?? new Set<string>();
      names.add(`window=${rawWin[3]}.parquet`);
      liveWindowNames.set(hourKey, names);
      const startMs = Date.parse(file.start);
      const endMs = Date.parse(file.end);
      otherRawByHour.set(hourKey, [
        ...(otherRawByHour.get(hourKey) ?? []),
        { startMs, endMs },
      ]);
      if (startMs < fromMs) partialHours.add(hourKey);
      continue;
    }
    const startMs = Date.parse(file.start);
    const endMs = Date.parse(file.end);
    if (startMs < fromMs || endMs > toMs) {
      partialHours.add(hourKey);
      otherRawByHour.set(hourKey, [
        ...(otherRawByHour.get(hourKey) ?? []),
        { startMs, endMs },
      ]);
      continue;
    }
    if (!compact) continue;
    const name = /^\d+-\d+-c(\d+)-n(\d+)-([0-9a-f]+)$/.exec(compact[3]);
    const sources = Number(compact[4]);
    const rows = Number(compact[5]);
    const tags = name ? parseCompactTags(name[3], sources) : null;
    const named = tags
      ? [...tags.tags].map((tag) => windowsByTag(hourKey, tags.wide).get(tag))
      : [];
    if (
      named.length > 0 &&
      named.every((w) => w && !w.used) &&
      named.reduce((sum, w) => sum + w!.rows, 0) === rows
    ) {
      for (const w of named) {
        w!.used = true;
        summaries.push({ file: w!.file, covers: [file] });
      }
      claimed.add(file.key);
    } else {
      merged.set(hourKey, [
        ...(merged.get(hourKey) ?? []),
        { file, rows, sources },
      ]);
    }
  }
  for (const [hourKey, compacts] of merged) {
    const liveNames = liveWindowNames.get(hourKey);
    if (partialHours.has(hourKey)) {
      const sorted = [...compacts].sort((a, b) => {
        const aStart = Date.parse(a.file.start);
        const bStart = Date.parse(b.file.start);
        const aEnd = Date.parse(a.file.end);
        const bEnd = Date.parse(b.file.end);
        return (
          (Number.isFinite(aStart) ? aStart : Infinity) -
            (Number.isFinite(bStart) ? bStart : Infinity) ||
          (Number.isFinite(aEnd) ? aEnd : Infinity) -
            (Number.isFinite(bEnd) ? bEnd : Infinity)
        );
      });
      type Cluster = {
        compacts: typeof compacts;
        startMs: number;
        endMs: number;
        rows: number;
        sources: number;
      };
      const clusters: Cluster[] = [];
      for (const c of sorted) {
        const startMs = Date.parse(c.file.start);
        const endMs = Date.parse(c.file.end);
        const prev = clusters[clusters.length - 1];
        if (
          prev &&
          Number.isFinite(startMs) &&
          Number.isFinite(prev.endMs) &&
          startMs < prev.endMs
        ) {
          prev.compacts.push(c);
          prev.endMs = Number.isFinite(endMs)
            ? Math.max(prev.endMs, endMs)
            : NaN;
          prev.rows += c.rows;
          prev.sources += c.sources;
        } else {
          clusters.push({
            compacts: [c],
            startMs,
            endMs,
            rows: c.rows,
            sources: c.sources,
          });
        }
      }
      const otherRaw = otherRawByHour.get(hourKey) ?? [];
      let openUsed = false;
      for (const cluster of clusters) {
        if (
          !Number.isFinite(cluster.startMs) ||
          !Number.isFinite(cluster.endMs) ||
          cluster.endMs <= cluster.startMs ||
          cluster.startMs < fromMs ||
          cluster.endMs > toMs
        ) {
          continue;
        }
        if (
          otherRaw.some(
            (o) =>
              !Number.isFinite(o.startMs) ||
              !Number.isFinite(o.endMs) ||
              (o.startMs < cluster.endMs && o.endMs > cluster.startMs),
          )
        ) {
          continue;
        }
        const unused = [...(windowsByHour.get(hourKey)?.entries() ?? [])]
          .filter(([name, w]) => !w.used && !liveNames?.has(name))
          .map(([, w]) => w);
        let invalidOrStraddling = false;
        const wCluster: Window[] = [];
        for (const w of unused) {
          const wStart = Date.parse(w.file.start);
          const wEnd = Date.parse(w.file.end);
          if (!Number.isFinite(wStart) || !Number.isFinite(wEnd)) {
            invalidOrStraddling = true;
            break;
          }
          if (
            wStart < cluster.endMs &&
            wEnd > cluster.startMs &&
            (wStart < cluster.startMs || wEnd > cluster.endMs)
          ) {
            invalidOrStraddling = true;
            break;
          }
          if (wStart >= cluster.startMs && wEnd <= cluster.endMs) {
            wCluster.push(w);
          }
        }
        if (invalidOrStraddling) continue;
        if (
          wCluster.length >= cluster.sources &&
          wCluster.reduce((sum, w) => sum + w.rows, 0) === cluster.rows
        ) {
          const covers = cluster.compacts.map((c) => c.file);
          for (const w of wCluster) {
            w.used = true;
            summaries.push({ file: w.file, covers });
          }
          for (const c of cluster.compacts) claimed.add(c.file.key);
        } else {
          const open = !openUsed ? openByHour.get(hourKey) : undefined;
          if (open) {
            const openStart = Date.parse(open.file.start);
            const openEnd = Date.parse(open.file.end);
            if (
              Number.isFinite(openStart) &&
              Number.isFinite(openEnd) &&
              openEnd > openStart &&
              openStart >= cluster.startMs &&
              openEnd <= cluster.endMs &&
              wCluster.every((w) => {
                const wStart = Date.parse(w.file.start);
                const wEnd = Date.parse(w.file.end);
                return (
                  wEnd <= openStart ||
                  wStart >= openEnd ||
                  (wStart >= openStart && wEnd <= openEnd)
                );
              })
            ) {
              const wDisjoint = wCluster.filter((w) => {
                const ws = Date.parse(w.file.start);
                const we = Date.parse(w.file.end);
                return we <= openStart || ws >= openEnd;
              });
              if (
                open.count + wDisjoint.length >= cluster.sources &&
                open.rows + wDisjoint.reduce((sum, w) => sum + w.rows, 0) ===
                  cluster.rows
              ) {
                const covers = cluster.compacts.map((c) => c.file);
                summaries.push({ file: open.file, covers });
                for (const w of wDisjoint) {
                  w.used = true;
                  summaries.push({ file: w.file, covers });
                }
                for (const c of cluster.compacts) claimed.add(c.file.key);
                openUsed = true;
              }
            }
          }
        }
      }
      continue;
    }
    const unused = [...(windowsByHour.get(hourKey)?.entries() ?? [])]
      .filter(([name, w]) => !w.used && !liveNames?.has(name))
      .map(([, w]) => w);
    const rows = compacts.reduce((sum, c) => sum + c.rows, 0);
    const sources = compacts.reduce((sum, c) => sum + c.sources, 0);
    const unusedRows = unused.reduce((sum, w) => sum + w.rows, 0);
    if (unused.length >= sources && unusedRows === rows) {
      const covers = compacts.map((c) => c.file);
      for (const w of unused) {
        w.used = true;
        summaries.push({ file: w.file, covers });
      }
      for (const c of compacts) claimed.add(c.file.key);
      continue;
    }
    const open = openByHour.get(hourKey);
    if (
      open &&
      Date.parse(open.file.start) >= fromMs &&
      Date.parse(open.file.end) <= toMs &&
      open.count + unused.length >= sources &&
      open.rows + unusedRows === rows
    ) {
      const covers = compacts.map((c) => c.file);
      summaries.push({ file: open.file, covers });
      for (const w of unused) {
        w.used = true;
        summaries.push({ file: w.file, covers });
      }
      for (const c of compacts) claimed.add(c.file.key);
    }
  }
  for (const day of daysWithDayCompacts) {
    type DayRawItem = {
      file: ManifestFile;
      hourStartMs: number;
      hourEndMs: number;
      rows: number;
      sources: number;
      isDayCompact: boolean;
    };
    const items: DayRawItem[] = [];
    const blockedSpans: { hourStartMs: number; hourEndMs: number }[] = [];
    let invalidDay = false;
    for (const file of rawFiles) {
      const compact = RAW_COMPACT.exec(file.key);
      const rawWin = compact ? null : RAW_WINDOW.exec(file.key);
      const dayCompact = compact || rawWin ? null : RAW_DAY_COMPACT.exec(file.key);
      const match = compact ?? rawWin ?? dayCompact;
      if (!match || match[1] !== day) continue;
      const startMs = Date.parse(file.start);
      const endMs = Date.parse(file.end);
      if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
        invalidDay = true;
        break;
      }
      const hourStartMs = Math.floor(startMs / HOUR_MS) * HOUR_MS;
      const hourEndMs = Math.ceil(endMs / HOUR_MS) * HOUR_MS;
      if (startMs < fromMs || endMs > toMs || claimed.has(file.key)) {
        blockedSpans.push({ hourStartMs, hourEndMs });
        continue;
      }
      items.push({
        file,
        hourStartMs,
        hourEndMs,
        rows: dayCompact
          ? Number(dayCompact[4])
          : compact
            ? Number(compact[5])
            : Number(rawWin![4]),
        sources: dayCompact
          ? Number(dayCompact[3])
          : compact
            ? Number(compact[4])
            : 1,
        isDayCompact: Boolean(dayCompact),
      });
    }
    if (invalidDay || items.length === 0) continue;
    items.sort((a, b) => a.hourStartMs - b.hourStartMs || a.hourEndMs - b.hourEndMs);
    type DayCluster = {
      files: ManifestFile[];
      hourStartMs: number;
      hourEndMs: number;
      rows: number;
      sources: number;
      hasDayCompact: boolean;
    };
    const clusters: DayCluster[] = [];
    for (const item of items) {
      const prev = clusters[clusters.length - 1];
      if (prev && item.hourStartMs < prev.hourEndMs) {
        prev.files.push(item.file);
        prev.hourEndMs = Math.max(prev.hourEndMs, item.hourEndMs);
        prev.rows += item.rows;
        prev.sources += item.sources;
        prev.hasDayCompact ||= item.isDayCompact;
      } else {
        clusters.push({
          files: [item.file],
          hourStartMs: item.hourStartMs,
          hourEndMs: item.hourEndMs,
          rows: item.rows,
          sources: item.sources,
          hasDayCompact: item.isDayCompact,
        });
      }
    }
    for (const cluster of clusters) {
      if (!cluster.hasDayCompact || cluster.hourStartMs < fromMs || cluster.hourEndMs > toMs) {
        continue;
      }
      if (
        blockedSpans.some(
          (b) => b.hourStartMs < cluster.hourEndMs && b.hourEndMs > cluster.hourStartMs,
        )
      ) {
        continue;
      }
      const hbs: HourBundleEntry[] = [];
      let conflict = false;
      for (let hMs = cluster.hourStartMs; hMs < cluster.hourEndMs; hMs += HOUR_MS) {
        const hk = utcHourKey(hMs);
        if ([...(windowsByHour.get(hk)?.values() ?? [])].some((w) => w.used)) {
          conflict = true;
          break;
        }
        const hb = hourBundlesByHour.get(hk);
        if (
          hb &&
          !hb.used &&
          Number.isFinite(hb.startMs) &&
          Number.isFinite(hb.endMs) &&
          hb.startMs >= cluster.hourStartMs &&
          hb.endMs <= cluster.hourEndMs
        ) {
          hbs.push(hb);
        }
      }
      if (
        conflict ||
        hbs.length === 0 ||
        hbs.reduce((sum, hb) => sum + hb.sources, 0) < cluster.sources ||
        hbs.reduce((sum, hb) => sum + hb.rows, 0) !== cluster.rows
      ) {
        continue;
      }
      for (const hb of hbs) {
        hb.used = true;
        summaries.push({ file: hb.file, covers: cluster.files });
      }
      for (const f of cluster.files) claimed.add(f.key);
    }
  }
  return {
    summaries,
    raw: rawFiles.filter((file) => !claimed.has(file.key)),
  };
}

const MAX_WINDOWS_PER_COMPACT = 10;

/**
 * Reverts `planCompactsFromWindows` groups that fan out past 10 loose window
 * summaries per covered compact when the summaries are not smaller on the wire
 * than the raw compact(s) (or when sizes are unavailable).
 */
export function capCompactWindowFanout(
  coarse: { summaries: readonly SummaryUse[]; raw: readonly ManifestFile[] },
  compacted: SummaryPlan,
  isUnbundled: (key: string) => boolean = (key) => key.includes("/summary="),
): { summaries: SummaryUse[]; raw: ManifestFile[] } {
  const keptCompactGroups: SummaryUse[][] = [];
  const revertedRawKeys = new Set<string>();
  for (const group of groupByCovers(compacted.summaries)) {
    const unbundledCount = group.filter((u) => isUnbundled(u.file.key)).length;
    const covers = group[0].covers;
    if (unbundledCount > Math.max(1, covers.length) * MAX_WINDOWS_PER_COMPACT) {
      const allSizesKnown =
        covers.length > 0 &&
        covers.every((f) => Number.isFinite(f.size) && f.size > 0) &&
        group.every((u) => Number.isFinite(u.file.size) && u.file.size > 0);
      const summaryBytes = group.reduce((sum, u) => sum + u.file.size, 0);
      const compactBytes = covers.reduce((sum, f) => sum + f.size, 0);
      if (!allSizesKnown || summaryBytes >= compactBytes) {
        for (const use of group) {
          for (const rawFile of use.covers) revertedRawKeys.add(rawFile.key);
        }
        continue;
      }
    }
    keptCompactGroups.push(group);
  }
  const keptSummaries = keptCompactGroups.flat();
  let raw = compacted.raw;
  if (revertedRawKeys.size > 0) {
    const activeCoveredKeys = new Set<string>([
      ...coarse.summaries.flatMap((use) => use.covers.map((f) => f.key)),
      ...keptSummaries.flatMap((use) => use.covers.map((f) => f.key)),
    ]);
    const keptRawKeys = new Set(compacted.raw.map((file) => file.key));
    const seen = new Set<string>();
    raw = coarse.raw.filter((file) => {
      if (seen.has(file.key)) return false;
      const keep =
        keptRawKeys.has(file.key) ||
        (revertedRawKeys.has(file.key) && !activeCoveredKeys.has(file.key));
      if (!keep) return false;
      seen.add(file.key);
      return true;
    });
  }
  return { summaries: keptSummaries, raw };
}

/**
 * Plans like `planRollup`: coarsest summaries first, then an open hour's compacts from the
 * window summaries (or open bundle) holding their rows. Uses answering the same raw files are
 * grouped, since only all of a group or none of it answers them.
 */
export function planFilteredSummaries(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): { groups: SummaryUse[][]; raw: ManifestFile[] } {
  const coarse = planCoarsestFirst(rawFiles, summaryFiles, fromMs, toMs);
  const used = new Set(coarse.summaries.map((use) => use.file.key));
  const compacted = planCompactsFromWindows(
    coarse.raw,
    summaryFiles.filter((file) => !used.has(file.key)),
    fromMs,
    toMs,
  );
  const capped = capCompactWindowFanout(coarse, compacted);
  return {
    groups: [
      ...coarse.summaries.map((use) => [use]),
      ...groupByCovers(capped.summaries),
    ],
    raw: capped.raw,
  };
}

/** Groups uses that answer the same raw files: all of a group answers them or none does. */
export function groupByCovers(uses: readonly SummaryUse[]): SummaryUse[][] {
  const groups = new Map<string, SummaryUse[]>();
  for (const use of uses) {
    const key = use.covers.map((file) => file.key).sort().join("\n");
    groups.set(key, [...(groups.get(key) ?? []), use]);
  }
  return [...groups.values()];
}

export type DecodedSummary = {
  rollup: FileRollupData;
  /** Source fields present in every row represented by the summary. */
  sourceFields?: ReadonlySet<string>;
  /** Cards requiring raw data: captured built-ins or custom fields without a total. */
  missingFields?: string[];
  /** Card fields whose values were cut to the top K in some source. */
  truncated: string[];
  /** Distinct client IPs across the summary. */
  ipSketch: Hll | null;
  /**
   * Per pivot field, the same rollup of only the rows with each value
   * (`rollupToDecodedSummary` with `slices`); undefined when they were not read.
   */
  slices?: ReadonlyMap<string, PivotSlices>;
};

/** One pivot field's slices of a summary (compute/cloud/src/ingest/summary.rs `PIVOT_FIELDS`). */
export type PivotSlices = {
  /** Rows with a non-null value, including values cut from `values`. */
  total: number;
  /** Some value was cut, so `values` misses rows. */
  truncated: boolean;
  /** Keyed by the stored text of the value. */
  values: ReadonlyMap<string, DecodedSummary>;
};

/**
 * Fields whose values summaries slice the dashboard rollups by
 * (compute/cloud/src/ingest/summary.rs `PIVOT_FIELDS`).
 */
export const PIVOT_FIELDS: readonly string[] = ["status"];

/** Summary groups holding the pivot slices. */
export const SLICE_GROUPS = [
  "pivot_totals",
  "slice_overview",
  "slice_ts",
  "slice_totals",
  "slice_fields",
];

export const SUMMARY_COLUMNS = [
  "bundle",
  "bucket",
  "field",
  "value",
  "count",
  "truncated",
  "requests",
  "status_4xx",
  "status_5xx",
  "hits",
  "miss_requests",
  "cache_state_v2_requests",
  "cache_total",
  "resp_bytes_sum",
];

/** The columns that key slice rows, read with `SUMMARY_COLUMNS` when slices are wanted. */
export const SLICE_COLUMNS = ["pivot", "pivot_value"];
