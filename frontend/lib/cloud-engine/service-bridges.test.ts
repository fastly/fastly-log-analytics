import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { cloudServiceStatus } from './service-bridges'
import { fetchCloudMetadata } from './metadata-cache'

vi.mock('./metadata-cache', () => ({
  fetchCloudMetadata: vi.fn(),
  versionedCloudStaticUrl: (path: string) => path,
}))

describe('cloudServiceStatus role boundary', () => {
  beforeEach(() => {
    vi.mocked(fetchCloudMetadata).mockResolvedValue(Response.json({
      services: [{
        service_id: 'svc-1',
        rum: { enabled: true, write_token: 'server-only' },
      }],
    }))
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('does not grant Admin output from caller-controlled role headers', async () => {
    const response = await cloudServiceStatus(new Request(
      'https://example.test/api/services/svc-1/rum/status',
      { headers: { 'x-analyst-role': 'admin', 'x-session-role': 'admin' } },
    ))

    expect(await response?.json()).toEqual({
      enabled: true,
      enabled_at: null,
    })
  })

  it('returns Admin output only from the trusted role option', async () => {
    const response = await cloudServiceStatus(
      new Request('https://example.test/api/services/svc-1/rum/status'),
      { role: 'admin' },
    )

    expect(await response?.json()).toMatchObject({
      enabled: true,
      write_token: 'server-only',
    })
  })

  it('fetches live /api/services for attached RUM-enabled versions and admin status', async () => {
    vi.mocked(fetchCloudMetadata).mockImplementation(async () => Response.json({
      services: [{
        service_id: 'svc-attached',
        capture: 'attached',
        rum_enabled: true,
        rum: { enabled: true, faro_version: '2.17.0' },
        faro_version: '2.17.0',
      }],
    }))
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/services') {
        return Response.json({
          services: [{
            service_id: 'svc-attached',
            capture: 'attached',
            rum_enabled: true,
            rum: { enabled: true, faro_version: '2.18.0' },
            faro_version: '2.18.0',
          }],
        })
      }
      return Response.json({ versions: ['2.17.0', '2.13.0'], default: '2.17.0' })
    })
    vi.stubGlobal('fetch', fetcher)

    const versionsRes = await cloudServiceStatus(
      new Request('https://example.test/api/services/svc-attached/rum/versions'),
      { role: 'admin' },
    )
    expect(await versionsRes?.json()).toMatchObject({
      current: '2.18.0',
      managed_externally: true,
      update_available: false,
    })
    expect(fetcher.mock.calls.filter(([input]) => String(input) === '/api/services')).toHaveLength(1)

    const adminStatusRes = await cloudServiceStatus(
      new Request('https://example.test/api/services/svc-attached/rum/status'),
      { role: 'admin' },
    )
    expect(await adminStatusRes?.json()).toMatchObject({
      enabled: true,
      faro_version: '2.18.0',
    })
    expect(fetcher.mock.calls.filter(([input]) => String(input) === '/api/services')).toHaveLength(2)

    const analystStatusRes = await cloudServiceStatus(
      new Request('https://example.test/api/services/svc-attached/rum/status'),
      { role: 'analyst' },
    )
    expect(await analystStatusRes?.json()).toEqual({ enabled: true, enabled_at: null })
    expect(fetcher.mock.calls.filter(([input]) => String(input) === '/api/services')).toHaveLength(2)

    vi.mocked(fetchCloudMetadata).mockResolvedValue(Response.json({
      services: [{
        service_id: 'svc-managed',
        capture: 'managed',
        rum_enabled: true,
        rum: { enabled: true, faro_version: '2.17.0' },
        faro_version: '2.17.0',
      }],
    }))
    const managedVersionsRes = await cloudServiceStatus(
      new Request('https://example.test/api/services/svc-managed/rum/versions'),
      { role: 'admin' },
    )
    expect(await managedVersionsRes?.json()).toMatchObject({ current: '2.17.0' })
    expect(fetcher.mock.calls.filter(([input]) => String(input) === '/api/services')).toHaveLength(2)
  })
})
