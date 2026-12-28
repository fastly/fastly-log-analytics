// Byte-compatible with compute/cloud/src/ingest/hist.rs `Hist`: 672 log-spaced buckets over
// [100 µs, 60 s) (~2% wide, matching High-Scale DDSketch GAMMA = 1.02) plus v3 signed-slot
// encoding, v4 f64-count encoding, and legacy v1 (128 buckets) / v2 decoding, underflow, overflow and exact min/max in µs.
// V4 blob: `[4, f64le under, f64le over, zigzag min, zigzag max, (zigzag slot, f64le count)...]`.
// V3 blob: `[3, varint under, varint over, zigzag min, zigzag max, (zigzag slot, varint count)...]`.
// V2 blob: `[2, varint under, varint over, zigzag min, zigzag max, (varint bucket, varint count)...]`.
// V1 blob: `[1, varint under, varint over, zigzag min, zigzag max, (u8 bucket, varint count)...]`.
const VERSION = 2;
const VERSION_V3 = 3;
const VERSION_V4 = 4;
const VERSION_V1 = 1;
const BUCKETS = 672;
const BUCKETS_V1 = 128;
const LIMIT = 2 ** 52 - 1;

/** Legacy v1 bounds (128 buckets over [100 µs, 60 s)), decoded for backward compatibility. */
const BOUNDS_V1: readonly number[] = [
  100, 111, 123, 137, 152, 168, 187, 207, 230, 255, 283, 314, 348, 386, 429,
  475, 528, 585, 649, 721, 800, 887, 984, 1092, 1212, 1344, 1492, 1655, 1836,
  2038, 2261, 2508, 2783, 3088, 3426, 3802, 4218, 4680, 5193, 5761, 6393, 7093,
  7870, 8732, 9688, 10749, 11927, 13233, 14683, 16291, 18076, 20055, 22252,
  24690, 27394, 30395, 33724, 37418, 41517, 46065, 51110, 56709, 62920, 69813,
  77460, 85944, 95358, 105804, 117393, 130252, 144520, 160350, 177914, 197402,
  219025, 243016, 269636, 299171, 331941, 368301, 408643, 453405, 503070,
  558174, 619315, 687153, 762422, 845935, 938597, 1041408, 1155480, 1282048,
  1422480, 1578294, 1751176, 1942995, 2155825, 2391967, 2653976, 2944685,
  3267237, 3625121, 4022206, 4462786, 4951627, 5494013, 6095811, 6763528,
  7504385, 8326393, 9238442, 10250393, 11373191, 12618977, 14001223, 15534875,
  17236519, 19124557, 21219404, 23543715, 26122624, 28984019, 32158843,
  35681427, 39589865, 43926422, 48737993, 54076608, 60000000,
];

/** Bucket `i` holds `[BOUNDS[i], BOUNDS[i + 1])` µs: `round(100 * 600000^(i / 672))`. */
export const BOUNDS: readonly number[] = Array.from({ length: BUCKETS + 1 }, (_, i) =>
  i === BUCKETS ? 60_000_000 : Math.round(100 * 600_000 ** (i / BUCKETS)),
);

function findBucketSlot(v: number): number {
  let lo = 0;
  let hi = BUCKETS;
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1;
    if (BOUNDS[mid] <= v) lo = mid;
    else hi = mid;
  }
  return lo;
}

function readVarint(blob: Uint8Array, at: { i: number }): number | null {
  let value = 0;
  for (let scale = 1; at.i < blob.length; scale *= 128) {
    const b = blob[at.i++];
    value += (b & 0x7f) * scale;
    // Past 2^53 a number loses precision; Rust keeps zigzag min/max below it.
    if (value > Number.MAX_SAFE_INTEGER) return null;
    if ((b & 0x80) === 0) return value;
  }
  return null;
}

function writeVarint(out: number[], value: number) {
  while (value >= 0x80) {
    out.push((value % 128) | 0x80);
    value = Math.floor(value / 128);
  }
  out.push(value);
}

const unzigzag = (v: number) => (v % 2 === 1 ? -(v + 1) / 2 : v / 2);
const zigzag = (v: number) => (v < 0 ? -2 * v - 1 : 2 * v);

function readF64LE(blob: Uint8Array, at: { i: number }): number | null {
  if (at.i + 8 > blob.length) return null;
  const view = new DataView(blob.buffer, blob.byteOffset + at.i, 8);
  at.i += 8;
  const value = view.getFloat64(0, true);
  return Number.isFinite(value) ? value : null;
}

function writeF64LE(out: number[], value: number) {
  const buf = new ArrayBuffer(8);
  new DataView(buf).setFloat64(0, value === 0 ? 0 : value, true);
  const bytes = new Uint8Array(buf);
  for (let i = 0; i < 8; i++) out.push(bytes[i]);
}

const isSafeNonNegInt = (v: number) => Number.isInteger(v) && v >= 0 && v <= Number.MAX_SAFE_INTEGER;

export class Histogram {
  under = 0;
  over = 0;
  min = Infinity;
  max = -Infinity;
  /** Count per bucket index. */
  readonly buckets = new Map<number, number>();

  /** A well-formed, non-empty blob (v4, v3, v2, or legacy v1), or null. */
  static fromBytes(blob: Uint8Array): Histogram | null {
    const ver = blob[0];
    if (ver !== VERSION && ver !== VERSION_V1 && ver !== VERSION_V3 && ver !== VERSION_V4) {
      return null;
    }
    const at = { i: 1 };
    const under = ver === VERSION_V4 ? readF64LE(blob, at) : readVarint(blob, at);
    if (under === null || (ver === VERSION_V4 && (under < 0 || Object.is(under, -0)))) return null;
    const over = ver === VERSION_V4 ? readF64LE(blob, at) : readVarint(blob, at);
    if (over === null || (ver === VERSION_V4 && (over < 0 || Object.is(over, -0)))) return null;
    const min = readVarint(blob, at);
    if (min === null) return null;
    const max = readVarint(blob, at);
    if (max === null) return null;
    const h = new Histogram();
    h.under = under;
    h.over = over;
    h.min = unzigzag(min);
    h.max = unzigzag(max);
    let last = -Infinity;
    const limit = ver === VERSION_V1 ? BUCKETS_V1 : BUCKETS;
    while (at.i < blob.length) {
      const s = ver === VERSION_V1 ? blob[at.i++] : readVarint(blob, at);
      if (s === null) return null;
      const c = ver === VERSION_V4 ? readF64LE(blob, at) : readVarint(blob, at);
      if (c === null || c <= 0) return null;
      if (ver === VERSION_V1 || ver === VERSION) {
        if (s >= limit || s <= last) return null;
      }
      let mapped = 0;
      if (ver === VERSION_V1) {
        const mid = Math.round(Math.sqrt(BOUNDS_V1[s] * BOUNDS_V1[s + 1]));
        mapped = findBucketSlot_v3(mid);
      } else if (ver === VERSION) {
        mapped = s;
      } else {
        mapped = unzigzag(s);
        if (mapped < -32768 || mapped >= 32766 || mapped <= last) return null;
      }
      h.buckets.set(mapped, (h.buckets.get(mapped) || 0) + c);
      last = ver === VERSION_V3 || ver === VERSION_V4 ? mapped : s;
    }
    return (last === -Infinity && under === 0 && over === 0) || h.min > h.max ? null : h;
  }

  /** Adds one value as hist.rs `Hist::add`: its slot from the value, min/max clamped to ±(2^52 - 1). */
  add(v: number, count = 1) {
    this.addWeight(v, count);
  }

  /** Adds one value with exact Horvitz-Thompson weight `w` (ignores non-finite or non-positive weights). */
  addWeight(v: number, w: number) {
    if (!Number.isFinite(w) || w <= 0) return;
    if (v <= 0) this.under += w;
    else {
      const slot = findBucketSlot_v3(v);
      this.buckets.set(slot, (this.buckets.get(slot) || 0) + w);
    }
    const clamped = Math.max(-LIMIT, Math.min(LIMIT, v));
    this.min = Math.min(this.min, clamped);
    this.max = Math.max(this.max, clamped);
  }

  private isIntegerSafe(): boolean {
    if (!isSafeNonNegInt(this.under) || !isSafeNonNegInt(this.over)) return false;
    for (const c of this.buckets.values()) {
      if (!isSafeNonNegInt(c)) return false;
    }
    return true;
  }

  isEmpty(): boolean {
    return this.under === 0 && this.over === 0 && this.buckets.size === 0;
  }

  count(): number {
    let sum = this.under + this.over;
    for (const c of this.buckets.values()) sum += c;
    return sum;
  }

  merge(other: Histogram) {
    if (other.isEmpty()) return;
    this.under += other.under;
    this.over += other.over;
    this.min = Math.min(this.min, other.min);
    this.max = Math.max(this.max, other.max);
    for (const [s, c] of other.buckets) {
      this.buckets.set(s, (this.buckets.get(s) || 0) + c);
    }
  }

  /** Null when empty: an empty histogram is written as null. Encodes v3 when counts are safe integers, v4 otherwise. */
  toBytes(): Uint8Array | null {
    if (this.isEmpty()) return null;
    const sorted = [...this.buckets.entries()].sort((a, b) => a[0] - b[0]);
    if (this.isIntegerSafe()) {
      const out = [VERSION_V3];
      writeVarint(out, this.under);
      writeVarint(out, this.over);
      writeVarint(out, zigzag(this.min));
      writeVarint(out, zigzag(this.max));
      for (const [s, c] of sorted) {
        if (c > 0) {
          writeVarint(out, zigzag(s));
          writeVarint(out, c);
        }
      }
      return Uint8Array.from(out);
    }
    const out = [VERSION_V4];
    writeF64LE(out, this.under);
    writeF64LE(out, this.over);
    writeVarint(out, zigzag(this.min));
    writeVarint(out, zigzag(this.max));
    for (const [s, c] of sorted) {
      if (c > 0) {
        writeVarint(out, zigzag(s));
        writeF64LE(out, c);
      }
    }
    return Uint8Array.from(out);
  }

  /**
   * The `q` quantile (nearest rank), returning exact `min`/`max` for boundary ranks
   * (`rank === 1` or `rank === n`), and reading interior ranks at the bucket's geometric
   * middle clamped to `[min, max]`.
   */
  quantile(q: number): number | null {
    const n = this.count();
    if (n === 0) return null;
    const qc = Math.min(1, Math.max(0, q));
    if (!this.isIntegerSafe()) {
      if (qc <= 0) return this.min;
      if (qc >= 1) return this.max;
      const target = qc * n;
      let seen = this.under;
      if (target <= seen) return this.min;
      const sorted = [...this.buckets.entries()].sort((a, b) => a[0] - b[0]);
      for (const [s, c] of sorted) {
        seen += c;
        if (target <= seen) {
          const mid = s >= 0 && s < BUCKETS
            ? Math.sqrt(BOUNDS[s] * BOUNDS[s + 1])
            : 100 * 600_000 ** ((s + 0.5) / BUCKETS);
          return Math.min(this.max, Math.max(this.min, mid));
        }
      }
      return this.max;
    }
    const rank = Math.min(n, Math.max(1, Math.ceil(qc * n)));
    if (rank === 1) return this.min;
    if (rank === n) return this.max;
    let seen = this.under;
    if (rank <= seen) return this.min;
    const sorted = [...this.buckets.entries()].sort((a, b) => a[0] - b[0]);
    for (const [s, c] of sorted) {
      seen += c;
      if (rank <= seen) {
        const mid = s >= 0 && s < BUCKETS
          ? Math.sqrt(BOUNDS[s] * BOUNDS[s + 1])
          : 100 * 600_000 ** ((s + 0.5) / BUCKETS);
        return Math.min(this.max, Math.max(this.min, mid));
      }
    }
    return this.max;
  }
}

export function findBucketSlot_v3(v: number): number {
  if (v <= 0) return 32766;
  if (v >= 100 && v < 60_000_000) return findBucketSlot(v);
  const s = Math.floor((Math.log(v / 100) / Math.log(600_000)) * BUCKETS);
  return v < 100 ? Math.min(-1, s) : Math.min(32765, Math.max(BUCKETS, s));
}
