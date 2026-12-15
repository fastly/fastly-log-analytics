import { describe, expect, it } from 'vitest'
import { buildZipBlob } from './zip'

const toHex = (bytes: Uint8Array) => Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')

describe('buildZipBlob bytes', () => {
  it('writes sorted names with the fixed DOS date', async () => {
    const blob = buildZipBlob({ 'logging.tf': 'L1', instructions: '# R' })
    expect(blob.type).toBe('application/zip')
    expect(toHex(new Uint8Array(await blob.arrayBuffer()))).toMatchInlineSnapshot(`"504b030414000008000000002154d135abd5030000000300000009000000524541444d452e6d64232052504b030414000008000000002154cc12cb4c02000000020000000a0000006c6f6767696e672e74664c31504b0102140014000008000000002154d135abd50300000003000000090000000000000000000000000000000000524541444d452e6d64504b0102140014000008000000002154cc12cb4c02000000020000000a000000000000000000000000002a0000006c6f6767696e672e7466504b050600000000020002006f000000540000000000"`)
  })
})
