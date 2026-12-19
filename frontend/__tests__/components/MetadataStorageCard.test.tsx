/** @vitest-environment jsdom */
import React from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { screen, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw/http'
import {
  API_BASE,
  createTestQueryClient,
  renderWithQuery,
  stubMatchMedia,
} from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'
import { queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { CLOUD_CAPABILITIES, HIGH_SCALE_CAPABILITIES } from '@/lib/generated/capabilities.generated'
import { MetadataStorageCard } from '@/components/SessionScoring/MetadataStorageCard'
import { useServiceStore } from '@/stores/filterStore'

const { getOperationalLoggingMock } = vi.hoisted(() => ({
  getOperationalLoggingMock: vi.fn(),
}))

vi.mock('@/lib/cloud-engine/telemetry/admin', () => ({
  getOperationalLogging: () => getOperationalLoggingMock(),
}))

stubMatchMedia()

describe('MetadataStorageCard', () => {
  beforeEach(() => {
    setCloudModeRuntime(false)
    useServiceStore.setState({ activeServiceId: 'svc-test', isInitialized: true })
    getOperationalLoggingMock.mockReset()
    getOperationalLoggingMock.mockResolvedValue({
      settings: {
        retention_days_by_kind: {
          audit: 30,
          cron_runs: 14,
        },
      },
    })
  })

  afterEach(() => {
    setCloudModeRuntime(false)
    useServiceStore.setState({ activeServiceId: null, isInitialized: false })
    server.resetHandlers()
  })

  it('switches between PostgreSQL and Cloud storage views using bootstrap capabilities.postgres_metadata_storage', async () => {
    let pgRequests = 0
    server.use(
      http.get(`${API_BASE}/api/admin/metadata-storage`, () => {
        pgRequests += 1
        return HttpResponse.json({
          tables: {
            usage_log: { rows: 120, bytes: 4096 },
            ingested_files: { rows: 45, bytes: 2048 },
            cron_runs: { rows: 10, bytes: 1024 },
          },
          db_bytes: 7168,
          db_path: 'postgres://metadata',
          retention: { usage_log_days: 90, ingested_files_days: 60, cron_runs_days: 30 },
        })
      }),
    )

    const cloudQc = createTestQueryClient()
    cloudQc.setQueryData(queryKeys.bootstrap(), { capabilities: CLOUD_CAPABILITIES })
    const { unmount: unmountCloud } = renderWithQuery(<MetadataStorageCard />, {
      queryClient: cloudQc,
    })
    expect(await screen.findByText('Cloud Operational Storage')).toBeInTheDocument()
    expect(await screen.findByText('audit')).toBeInTheDocument()
    expect(getOperationalLoggingMock).toHaveBeenCalledTimes(1)
    expect(pgRequests).toBe(0)
    unmountCloud()
    setCloudModeRuntime(false)

    const overrideQc = createTestQueryClient()
    overrideQc.setQueryData(queryKeys.bootstrap(), {
      capabilities: { ...HIGH_SCALE_CAPABILITIES, postgres_metadata_storage: false },
    })
    const { unmount: unmountOverride } = renderWithQuery(<MetadataStorageCard />, {
      queryClient: overrideQc,
    })
    expect(await screen.findByText('Cloud Operational Storage')).toBeInTheDocument()
    await waitFor(() => expect(getOperationalLoggingMock).toHaveBeenCalledTimes(2))
    expect(pgRequests).toBe(0)
    unmountOverride()

    const hsQc = createTestQueryClient()
    hsQc.setQueryData(queryKeys.bootstrap(), { capabilities: HIGH_SCALE_CAPABILITIES })
    renderWithQuery(<MetadataStorageCard />, { queryClient: hsQc })
    expect(await screen.findByText('Metadata Storage')).toBeInTheDocument()
    expect(await screen.findByText('Total DB file')).toBeInTheDocument()
    expect(pgRequests).toBeGreaterThanOrEqual(1)
  })
})
