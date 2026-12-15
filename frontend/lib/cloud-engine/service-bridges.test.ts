import { beforeEach, describe, expect, it, vi } from 'vitest'

import { cloudServiceStatus } from './service-bridges'
import { fetchCloudMetadata } from './metadata-cache'

vi.mock('./metadata-cache', () => ({
  fetchCloudMetadata: vi.fn(),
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
})
