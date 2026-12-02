import { NextRequest } from 'next/server'
import { describe, expect, it, vi } from 'vitest'
import { proxy } from '../proxy'
import {
  applyRawSocketProxyGuard,
  RAW_SOCKET_UNTRUSTED_HEADER,
} from './rawSocketGuard'
import { isLoopbackIpLiteral, timingSafeStringEqual } from './networkTrust'

const LOOPBACK_CASES = [
  ['127.0.0.1', true],
  ['127.255.255.255', true],
  [' 127.0.0.42 ', true],
  ['::1', true],
  ['0:0:0:0:0:0:0:1', true],
  ['::ffff:127.0.0.1', true],
  ['::FFFF:127.42.0.9', true],
  ['0:0:0:0:0:ffff:7f00:1', true],
  ['203.0.113.5', false],
  ['::ffff:203.0.113.5', false],
  ['2001:db8::1', false],
  ['127.0.0.256', false],
  ['127.0.0.1:8080', false],
  ['[::1]', false],
  ['fe80::1%lo0', false],
  ['unknown', false],
  ['', false],
  ['   ', false],
] as const

describe('network trust primitives', () => {
  it.each(LOOPBACK_CASES)('classifies %j as loopback=%s', (candidate, expected) => {
    expect(isLoopbackIpLiteral(candidate)).toBe(expected)
  })

  it('preserves loopback classification when node:net is unavailable', async () => {
    const getBuiltinModule = vi
      .spyOn(process, 'getBuiltinModule')
      .mockReturnValue(undefined)
    vi.resetModules()
    try {
      const fallback = await import('./networkTrust')
      for (const [candidate, expected] of LOOPBACK_CASES) {
        expect(fallback.isLoopbackIpLiteral(candidate), candidate).toBe(expected)
      }
    } finally {
      getBuiltinModule.mockRestore()
      vi.resetModules()
    }
  })

  it.each([
    ['', '', true],
    ['same-secret', 'same-secret', true],
    ['same-secret', 'same-secret ', false],
    ['é', 'é', true],
    ['é', 'e', false],
    ['🔐', '🔑', false],
    ['short', 'longer', false],
  ] as const)('compares %j and %j as equal=%s', (left, right, expected) => {
    expect(timingSafeStringEqual(left, right)).toBe(expected)
  })
})

describe('network trust callers', () => {
  it.each(LOOPBACK_CASES)(
    'keeps proxy and raw-socket policy aligned for %j',
    (candidate, isLoopback) => {
      const external = candidate.trim() !== '' && !isLoopback

      const rawHeaders = new Headers()
      applyRawSocketProxyGuard(rawHeaders, candidate)
      expect(rawHeaders.has(RAW_SOCKET_UNTRUSTED_HEADER)).toBe(external)

      const request = new NextRequest('http://127.0.0.1:13004/admin', {
        headers: {
          host: '127.0.0.1:13004',
          'x-forwarded-for': candidate,
        },
      })
      expect(proxy(request).status).toBe(external ? 307 : 200)
    },
  )
})
