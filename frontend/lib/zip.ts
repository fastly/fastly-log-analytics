const CRC_TABLE = (() => {
  const table = new Uint32Array(256)
  for (let i = 0; i < 256; i++) {
    let c = i
    for (let k = 0; k < 8; k++) {
      c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1
    }
    table[i] = c >>> 0
  }
  return table
})()

function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff
  for (let i = 0; i < bytes.length; i++) {
    crc = CRC_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8)
  }
  return (crc ^ 0xffffffff) >>> 0
}

/** Build an uncompressed PKZIP archive matching /terraform/export naming. */
export function buildZipBytes(
  files: Record<string, string>,
  { sortNames, dosDate }: { sortNames: boolean; dosDate: number },
): Uint8Array<ArrayBuffer> {
  const encoder = new TextEncoder()
  const names = sortNames ? Object.keys(files).sort() : Object.keys(files)
  const entries = names.map((rawName) => {
    const zipName = rawName === 'instructions' ? 'README.md' : rawName
    const nameBytes = encoder.encode(zipName)
    const dataBytes = encoder.encode(files[rawName] ?? '')
    return { nameBytes, dataBytes, crc: crc32(dataBytes) }
  })

  let localSize = 0
  let centralSize = 0
  for (const e of entries) {
    localSize += 30 + e.nameBytes.length + e.dataBytes.length
    centralSize += 46 + e.nameBytes.length
  }

  const out = new Uint8Array(localSize + centralSize + 22)
  const view = new DataView(out.buffer)
  const offsets: number[] = []
  let pos = 0

  for (const e of entries) {
    offsets.push(pos)
    view.setUint32(pos, 0x04034b50, true)
    view.setUint16(pos + 4, 20, true)
    view.setUint16(pos + 6, 0x0800, true)
    view.setUint16(pos + 8, 0, true)
    view.setUint16(pos + 10, 0, true)
    view.setUint16(pos + 12, dosDate, true)
    view.setUint32(pos + 14, e.crc, true)
    view.setUint32(pos + 18, e.dataBytes.length, true)
    view.setUint32(pos + 22, e.dataBytes.length, true)
    view.setUint16(pos + 26, e.nameBytes.length, true)
    view.setUint16(pos + 28, 0, true)
    out.set(e.nameBytes, pos + 30)
    out.set(e.dataBytes, pos + 30 + e.nameBytes.length)
    pos += 30 + e.nameBytes.length + e.dataBytes.length
  }

  const cdStart = pos
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i]
    view.setUint32(pos, 0x02014b50, true)
    view.setUint16(pos + 4, 20, true)
    view.setUint16(pos + 6, 20, true)
    view.setUint16(pos + 8, 0x0800, true)
    view.setUint16(pos + 10, 0, true)
    view.setUint16(pos + 12, 0, true)
    view.setUint16(pos + 14, dosDate, true)
    view.setUint32(pos + 16, e.crc, true)
    view.setUint32(pos + 20, e.dataBytes.length, true)
    view.setUint32(pos + 24, e.dataBytes.length, true)
    view.setUint16(pos + 28, e.nameBytes.length, true)
    view.setUint16(pos + 30, 0, true)
    view.setUint16(pos + 32, 0, true)
    view.setUint16(pos + 34, 0, true)
    view.setUint16(pos + 36, 0, true)
    view.setUint32(pos + 38, 0, true)
    view.setUint32(pos + 42, offsets[i], true)
    out.set(e.nameBytes, pos + 46)
    pos += 46 + e.nameBytes.length
  }

  view.setUint32(pos, 0x06054b50, true)
  view.setUint16(pos + 4, 0, true)
  view.setUint16(pos + 6, 0, true)
  view.setUint16(pos + 8, entries.length, true)
  view.setUint16(pos + 10, entries.length, true)
  view.setUint32(pos + 12, centralSize, true)
  view.setUint32(pos + 16, cdStart, true)
  view.setUint16(pos + 20, 0, true)

  return out
}

/** Build a deterministic uncompressed PKZIP archive matching /terraform/export naming. */
export function buildZipBlob(files: Record<string, string>): Blob {
  return new Blob([buildZipBytes(files, { sortNames: true, dosDate: 0x5421 })], { type: 'application/zip' })
}
