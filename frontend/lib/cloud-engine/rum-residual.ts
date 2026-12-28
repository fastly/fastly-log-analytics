import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { readColumns } from "./dashboard/parquet";
import { toFiniteNumber } from "./residual-primitives";
import type { RumBucketAgg, RumMetricAgg, RumPageAgg, RumSummary } from "./rum-rollup";

const BUCKET_MS = 300_000;

export const RUM_VITALS_COLUMNS = [
  "timestamp", "metric_name", "metric_value", "pathname", "browser", "os", "device", "cid", "req_id", "sample_rate",
] as const;

export const RUM_ERROR_COLUMNS = [
  "timestamp", "pathname", "error_message", "error_file", "error_line", "error_col", "cid", "req_id", "sample_rate",
] as const;

const BOUNDS: Record<string, readonly [good: number, poor: number]> = {
  CLS: [0.1, 0.25],
  INP: [200, 500],
  FCP: [1800, 3000],
  TTFB: [800, 1800],
};
const DEFAULT_BOUNDS = [2500, 4000] as const;

/** Rounds halves away from zero, as Rust's `f64::round` does. */
function round(value: number): number {
  return Math.sign(value) * Math.round(Math.abs(value));
}

function text(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function sampleRateWeight(rate: unknown): [number, number] {
  const sampleRate = toFiniteNumber(rate);
  if (sampleRate !== null && sampleRate > 0 && sampleRate < 1) {
    const weight = 1 / sampleRate;
    if (Number.isFinite(weight)) return [sampleRate, weight];
  }
  return [1, 1];
}

/**
 * Adds raw RUM rows to a `RumSummary` exactly as `write_summary` in
 * `compute/cloud/src/ingest/rum_summary.rs` counts them, for the parts of a
 * range that no summary file fits inside.
 */
export class RumRows {
  /** The ids each sketch holds, so an id repeated on a page view's rows is hashed once. */
  private readonly ids = new Map<Hll, Set<string>>();

  constructor(
    private readonly out: RumSummary,
    private readonly fromMs: number,
    private readonly toMs: number,
  ) {}

  async addVitals(file: ArrayBuffer): Promise<void> {
    await this.eachRow(file, RUM_VITALS_COLUMNS, (cell, ts) => {
      const name = text(cell("metric_name")) ?? "";
      // A resource timing measures one request, not the page view: it is read raw.
      if (name === "ttlb") return;
      const metric = name.replace(/[a-z]+/g, (letters) => letters.toUpperCase());
      const bucket = this.bucket(ts);
      const w = this.noteSampling(cell("sample_rate"));

      const cid = text(cell("cid"));
      this.out.vitalsCount += w;
      bucket.vitalsCount += w;
      if (cid !== null) {
        this.addId((this.out.vitalsCidHll ??= new Hll()), cid);
        this.addId((bucket.vitalsCidHll ??= new Hll()), cid);
      }
      this.addBeacon(bucket, ["all", "vitals", metric.startsWith("EVENT_") ? "interaction" : "pageview"],
        text(cell("req_id")), cid, ts);

      const value = toFiniteNumber(cell("metric_value"));
      const scaled = value === null ? null : round(value * (metric === "CLS" ? 1_000_000 : 1_000));
      for (const metrics of [this.out.metrics, bucket.metrics]) addMetric(metrics, metric, value, scaled, w);

      const page = this.page(text(cell("pathname")) ?? "/");
      page.count += w;
      if (value !== null && scaled !== null) {
        if (metric === "LCP") (page.lcp ??= new Histogram()).add(scaled, w);
        else if (metric === "CLS") (page.cls ??= new Histogram()).add(scaled, w);
        else if (metric === "INP") (page.inp ??= new Histogram()).add(scaled, w);
        else if (metric === "PAGE_LOAD") {
          page.loadSumMs += Math.min(Math.max(value, 0), 1e12) * w;
          page.loadCount += w;
        }
      }
      for (const dim of ["browser", "os", "device"] as const) {
        const label = text(cell(dim)) ?? "Unknown";
        this.out.envs[dim].set(label, (this.out.envs[dim].get(label) ?? 0) + w);
      }
    });
  }

  async addErrors(file: ArrayBuffer): Promise<void> {
    await this.eachRow(file, RUM_ERROR_COLUMNS, (cell, ts) => {
      const bucket = this.bucket(ts);
      const w = this.noteSampling(cell("sample_rate"));
      this.page(text(cell("pathname")) || "/").errors += w;

      const cid = text(cell("cid"));
      this.addBeacon(bucket, ["all", "error"], text(cell("req_id")), cid, ts);
      this.out.errorsCount += w;
      bucket.errorsCount += w;
      if (cid !== null) {
        this.addId((this.out.errorsCidHll ??= new Hll()), cid);
        this.addId((bucket.errorsCidHll ??= new Hll()), cid);
      }
      const message = text(cell("error_message"));
      if (message !== null) this.addId((this.out.errorsMsgHll ??= new Hll()), message);

      const source = text(cell("error_file")) ?? "";
      const key = JSON.stringify([message ?? "Unknown Error", source]);
      let error = this.out.errors.get(key);
      if (!error) {
        error = {
          message: message ?? "Unknown Error", source, count: 0, minLine: null, minCol: null, cidHll: null, lastTsMs: null,
        };
        this.out.errors.set(key, error);
      }
      error.count += w;
      const line = toFiniteNumber(cell("error_line"));
      const col = toFiniteNumber(cell("error_col"));
      if (line !== null) error.minLine = Math.min(error.minLine ?? line, line);
      if (col !== null) error.minCol = Math.min(error.minCol ?? col, col);
      error.lastTsMs = Math.max(error.lastTsMs ?? ts, ts);
      if (cid !== null) this.addId((error.cidHll ??= new Hll()), cid);
    });
  }

  private async eachRow(
    file: ArrayBuffer,
    columns: readonly string[],
    add: (cell: (name: string) => unknown, tsMs: number) => void,
  ): Promise<void> {
    const read = await readColumns(file, columns, true);
    let row = 0;
    const cell = (name: string) => read.columns.get(name)?.[row];
    for (; row < read.rows; row++) {
      const ts = toFiniteNumber(cell("timestamp"));
      if (ts !== null && ts >= this.fromMs && ts < this.toMs) add(cell, ts);
    }
  }

  private noteSampling(rate: unknown): number {
    const [sampleRate, weight] = sampleRateWeight(rate);
    if (sampleRate < 1) this.out.minSampleRate = Math.min(this.out.minSampleRate, sampleRate);
    return weight;
  }

  private bucket(ts: number): RumBucketAgg {
    const start = Math.floor(ts / BUCKET_MS) * BUCKET_MS;
    let bucket = this.out.buckets.get(start);
    if (!bucket) {
      bucket = {
        vitalsCount: 0, vitalsCidHll: null, errorsCount: 0, errorsCidHll: null, beaconHlls: new Map(), metrics: new Map(),
      };
      this.out.buckets.set(start, bucket);
    }
    return bucket;
  }

  private page(path: string): RumPageAgg {
    let page = this.out.pages.get(path);
    if (!page) {
      page = { count: 0, errors: 0, loadSumMs: 0, loadCount: 0, lcp: null, cls: null, inp: null };
      this.out.pages.set(path, page);
    }
    return page;
  }

  private addBeacon(
    bucket: RumBucketAgg,
    categories: readonly string[],
    reqId: string | null,
    cid: string | null,
    ts: number,
  ): void {
    const id = reqId || (cid ? `${cid}_${round(ts / 1000)}` : null);
    if (id === null) return;
    for (const category of categories) {
      let hll = bucket.beaconHlls.get(category);
      if (!hll) bucket.beaconHlls.set(category, (hll = new Hll()));
      this.addId(hll, id);
    }
  }

  private addId(hll: Hll, id: string): void {
    let ids = this.ids.get(hll);
    if (!ids) this.ids.set(hll, (ids = new Set()));
    if (ids.has(id)) return;
    ids.add(id);
    hll.add(id);
  }
}

function addMetric(
  metrics: Map<string, RumMetricAgg>,
  name: string,
  value: number | null,
  scaled: number | null,
  weight: number,
): void {
  let metric = metrics.get(name);
  if (!metric) metrics.set(name, (metric = { count: 0, good: 0, poor: 0, hist: null }));
  metric.count += weight;
  if (value === null || scaled === null) return;
  const [good, poor] = BOUNDS[name] ?? DEFAULT_BOUNDS;
  if (value <= good) metric.good += weight;
  if (value > poor) metric.poor += weight;
  (metric.hist ??= new Histogram()).add(scaled, weight);
}
