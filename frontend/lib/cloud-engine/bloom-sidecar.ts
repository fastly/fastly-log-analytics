export function fnv1a_64(bytes: Uint8Array): bigint {
  let hash = BigInt("0xcbf29ce484222325");
  for (let i = 0; i < bytes.length; i++) {
    hash ^= BigInt(bytes[i]);
    hash = BigInt.asUintN(64, hash * BigInt("0x100000001b3"));
  }
  return hash;
}

export class O2BFDecoder {
  private view: DataView;
  private offset = 0;

  public numRowGroups: number;
  public numColumns: number;

  public columns = new Map<string, {
    k: number;
    m: number;
    bitVectorsOffset: number;
    bytesPerVector: number;
  }>();

  constructor(public buffer: ArrayBuffer) {
    this.view = new DataView(buffer);

    // Read Magic
    const magic = this.readString(4);
    if (magic !== "O2BF") {
      throw new Error("Invalid O2BF magic");
    }

    // Read Version
    const version = this.readU8();
    if (version !== 1) {
      throw new Error(`Unsupported O2BF version: ${version}`);
    }

    this.numRowGroups = this.readU32LE();
    this.numColumns = this.readU32LE();
    if (this.numRowGroups < 1 || this.numRowGroups > 512) {
      throw new Error(`Invalid O2BF row group count: ${this.numRowGroups}`);
    }
    if (this.numColumns > 16) {
      throw new Error(`Invalid O2BF column count: ${this.numColumns}`);
    }

    for (let i = 0; i < this.numColumns; i++) {
      const nameLen = this.readU16LE();
      const name = this.readString(nameLen);
      const k = this.readU8();
      const m = this.readU32LE();
      if (k < 1 || k > 16 || m < 1 || m > 1_048_576) {
        throw new Error(`Invalid O2BF parameters for ${name}: k=${k}, m=${m}`);
      }

      const bytesPerVector = Math.ceil(this.numRowGroups / 8);
      const bitVectorsOffset = this.offset;
      const totalBytes = m * bytesPerVector;
      if (bitVectorsOffset + totalBytes > this.buffer.byteLength) {
        throw new Error(`Truncated O2BF column data for ${name}`);
      }

      this.columns.set(name, {
        k,
        m,
        bitVectorsOffset,
        bytesPerVector,
      });

      this.offset += totalBytes;
    }
  }

  private ensureBytes(need: number): void {
    if (this.offset + need > this.buffer.byteLength) {
      throw new Error("Truncated O2BF buffer");
    }
  }

  private readU8(): number {
    this.ensureBytes(1);
    const val = this.view.getUint8(this.offset);
    this.offset += 1;
    return val;
  }

  private readU16LE(): number {
    this.ensureBytes(2);
    const val = this.view.getUint16(this.offset, true);
    this.offset += 2;
    return val;
  }

  private readU32LE(): number {
    this.ensureBytes(4);
    const val = this.view.getUint32(this.offset, true);
    this.offset += 4;
    return val;
  }

  private readString(length: number): string {
    this.ensureBytes(length);
    const bytes = new Uint8Array(this.buffer, this.offset, length);
    this.offset += length;
    return new TextDecoder().decode(bytes);
  }

  public check(columnName: string, value: Uint8Array | string): Uint8Array | null {
    const col = this.columns.get(columnName);
    if (!col) return null;

    let bytes: Uint8Array;
    if (typeof value === "string") {
      bytes = new TextEncoder().encode(value);
    } else {
      bytes = value;
    }

    const h = fnv1a_64(bytes);
    const h1 = Number(BigInt.asUintN(32, h));
    const h2 = Number(BigInt.asUintN(32, h >> BigInt(32)));

    const out = new Uint8Array(col.bytesPerVector);
    out.fill(0xff);

    for (let i = 0; i < col.k; i++) {
      // bit_idx = (h1 + i * h2) % m;
      // use BigInt for safe wrapping math or do 32-bit unsigned math
      const step = Math.imul(i, h2) >>> 0;
      const bit_idx = ((h1 + step) >>> 0) % col.m;

      const vecOffset = col.bitVectorsOffset + bit_idx * col.bytesPerVector;
      const vecBytes = new Uint8Array(this.buffer, vecOffset, col.bytesPerVector);

      for (let j = 0; j < col.bytesPerVector; j++) {
        out[j] &= vecBytes[j];
      }
    }

    return out;
  }
}
