/**
 * Lightweight 1-D quantile sketch for streaming scan-and-merge across DuckDB chunks.
 * Keeps exact sorted samples up to `EXACT_LIMIT`, then compresses into bounded
 * weighted centroids (t-digest / linear interpolation) so small chunks stay exact
 * and arbitrarily large ranges merge in O(1) memory.
 */

const EXACT_LIMIT = 512;
const MAX_CENTROIDS = 128;

export type Centroid = { mean: number; weight: number };

export class TDigest {
  private exact: number[] | null = [];
  private centroids: Centroid[] = [];
  private totalWeight = 0;
  private totalSum = 0;
  private minVal = Infinity;
  private maxVal = -Infinity;

  add(value: number, weight = 1): void {
    if (!Number.isFinite(value) || !Number.isFinite(weight) || weight <= 0) return;
    this.totalWeight += weight;
    this.totalSum += value * weight;
    if (value < this.minVal) this.minVal = value;
    if (value > this.maxVal) this.maxVal = value;

    if (this.exact !== null && weight === 1) {
      this.exact.push(value);
      if (this.exact.length <= EXACT_LIMIT) return;
      this.centroids = this.exact.map((v) => ({ mean: v, weight: 1 }));
      this.exact = null;
      this.compress();
      return;
    }

    if (this.exact !== null) {
      this.centroids = this.exact.map((v) => ({ mean: v, weight: 1 }));
      this.exact = null;
    }
    this.centroids.push({ mean: value, weight });
    if (this.centroids.length > MAX_CENTROIDS * 4) {
      this.compress();
    }
  }

  addMany(values: Iterable<number>): void {
    for (const v of values) this.add(v);
  }

  merge(other: TDigest): void {
    if (other.totalWeight === 0) return;
    if (other.exact !== null) {
      for (const v of other.exact) this.add(v);
      return;
    }
    if (this.exact !== null) {
      this.centroids = this.exact.map((v) => ({ mean: v, weight: 1 }));
      this.exact = null;
    }
    this.totalWeight += other.totalWeight;
    this.totalSum += other.totalSum;
    if (other.minVal < this.minVal) this.minVal = other.minVal;
    if (other.maxVal > this.maxVal) this.maxVal = other.maxVal;
    for (const c of other.centroids) {
      this.centroids.push({ mean: c.mean, weight: c.weight });
    }
    if (this.centroids.length > MAX_CENTROIDS * 2) {
      this.compress();
    }
  }

  count(): number {
    return this.totalWeight;
  }

  sum(): number {
    return this.totalSum;
  }

  mean(): number | null {
    return this.totalWeight > 0 ? this.totalSum / this.totalWeight : null;
  }

  min(): number | null {
    return this.totalWeight > 0 ? this.minVal : null;
  }

  max(): number | null {
    return this.totalWeight > 0 ? this.maxVal : null;
  }

  quantile(q: number): number | null {
    if (this.totalWeight === 0) return null;
    const clamped = Math.min(1, Math.max(0, q));
    if (clamped === 0) return this.minVal;
    if (clamped === 1) return this.maxVal;

    if (this.exact !== null) {
      const sorted = [...this.exact].sort((a, b) => a - b);
      const pos = clamped * (sorted.length - 1);
      const lo = Math.floor(pos);
      const hi = Math.ceil(pos);
      if (lo === hi) return sorted[lo];
      return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
    }

    this.compress();
    const cs = this.centroids;
    if (cs.length === 0) return null;
    if (cs.length === 1) return cs[0].mean;

    const index = clamped * this.totalWeight;
    let weightSoFar = 0;
    for (let i = 0; i < cs.length; i++) {
      const c = cs[i];
      const nextWeight = weightSoFar + c.weight;
      if (index <= nextWeight) {
        if (i === 0 && index < c.weight / 2) {
          const half = c.weight / 2;
          return half > 0
            ? this.minVal + ((c.mean - this.minVal) * index) / half
            : this.minVal;
        }
        const center = weightSoFar + c.weight / 2;
        if (index <= center) {
          if (i === 0) return c.mean;
          const prev = cs[i - 1];
          const prevCenter = weightSoFar - prev.weight / 2;
          const span = center - prevCenter;
          return span > 0
            ? prev.mean + ((c.mean - prev.mean) * (index - prevCenter)) / span
            : c.mean;
        }
        if (i === cs.length - 1) {
          const tail = this.totalWeight - center;
          return tail > 0
            ? c.mean + ((this.maxVal - c.mean) * (index - center)) / tail
            : this.maxVal;
        }
        const next = cs[i + 1];
        const nextCenter = nextWeight + next.weight / 2;
        const span = nextCenter - center;
        return span > 0
          ? c.mean + ((next.mean - c.mean) * (index - center)) / span
          : c.mean;
      }
      weightSoFar = nextWeight;
    }
    return this.maxVal;
  }

  /**
   * Seeds this sketch from a DuckDB chunk summary (`count`, `min`, `p50`, `p95`, `p99`, `max`, etc.)
   * using weighted quantile-bucket centroids when raw per-row samples aren't pulled.
   */
  addQuantileSummary(summary: {
    count: number;
    min?: number | null;
    p10?: number | null;
    p25?: number | null;
    p50?: number | null;
    p75?: number | null;
    p90?: number | null;
    p95?: number | null;
    p99?: number | null;
    max?: number | null;
  }): void {
    const n = summary.count;
    if (!Number.isFinite(n) || n <= 0) return;
    const points: Array<[number, number]> = [];
    const push = (q: number, v: number | null | undefined) => {
      if (v != null && Number.isFinite(v)) points.push([q, v]);
    };
    push(0, summary.min);
    push(0.1, summary.p10);
    push(0.25, summary.p25);
    push(0.5, summary.p50);
    push(0.75, summary.p75);
    push(0.9, summary.p90);
    push(0.95, summary.p95);
    push(0.99, summary.p99);
    push(1, summary.max);
    if (points.length === 0) return;
    points.sort((a, b) => a[0] - b[0]);
    const unique: Array<[number, number]> = [];
    for (const pt of points) {
      const last = unique[unique.length - 1];
      if (last && last[0] === pt[0]) continue;
      unique.push(pt);
    }
    if (unique.length === 1) {
      this.add(unique[0][1], n);
      return;
    }
    // Allocate weights across adjacent quantile intervals so cumulative rank matches.
    let allocated = 0;
    for (let i = 0; i < unique.length; i++) {
      const prevQ = i === 0 ? 0 : (unique[i - 1][0] + unique[i][0]) / 2;
      const nextQ = i === unique.length - 1 ? 1 : (unique[i][0] + unique[i + 1][0]) / 2;
      const w = i === unique.length - 1 ? Math.max(0, n - allocated) : Math.max(0, (nextQ - prevQ) * n);
      allocated += w;
      if (w > 0) this.add(unique[i][1], w);
    }
  }

  private compress(): void {
    if (this.centroids.length <= 1) return;
    this.centroids.sort((a, b) => a.mean - b.mean);
    const out: Centroid[] = [];
    const total = this.totalWeight;
    let cur = { ...this.centroids[0] };
    let weightSoFar = 0;
    const maxWeightAt = (q: number) => Math.max(1, (4 * total * q * (1 - q)) / MAX_CENTROIDS);
    for (let i = 1; i < this.centroids.length; i++) {
      const next = this.centroids[i];
      const q = (weightSoFar + cur.weight / 2) / total;
      if (cur.weight + next.weight <= maxWeightAt(q)) {
        const combined = cur.weight + next.weight;
        cur.mean = (cur.mean * cur.weight + next.mean * next.weight) / combined;
        cur.weight = combined;
      } else {
        out.push(cur);
        weightSoFar += cur.weight;
        cur = { ...next };
      }
    }
    out.push(cur);
    this.centroids = out;
  }
}
