'use client'

import React from 'react'
import type { Dispatch, SetStateAction } from 'react'
import { QueryClientContext } from '@tanstack/react-query'
import type { ColumnVisibilityState } from '@tanstack/react-table'
import { useActiveLogFields } from '@/hooks/useBootstrap'
import { queryKeys } from '@/lib/api'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { DataTable, ColumnVisibilityDropdown } from '@/components/DataTable'
import { PlotlyChart } from '@/components/PlotlyChart'
import { Bot, Fingerprint, Lock, Scale } from 'lucide-react'
import type { PlotlyLayout } from '@/types/api'
import { approxMark, boundMark, type NetworkRollupMeta } from '@/components/network/rollupLabels'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import {
  BOT_COLUMN_IDS,
  BOT_EFFICIENCY_COLUMN_IDS,
  botEfficiencyColumns,
  CIPHER_COLUMN_IDS,
  cipherColumns,
  FINGERPRINT_COLUMN_IDS,
  fingerprintColumns,
  FingerprintCoverageHint,
  getSecurityInfo,
  makeBotColumns,
  NGWAF_BOT_COLUMN_IDS,
  ngwafBotColumns,
  SECURITY_INFO,
  type SecurityData,
  useBotEfficiencyChartData,
  useNgwafBotsChartData,
} from './botsSectionConfig'

export { SECURITY_INFO, type SecurityData }

/** Cloud's summary read for the cards it can answer; absent when the page makes one raw read. */
export type SummaryQueryState = {
  isLoading: boolean
  isFetching: boolean
  error: Error | null
  rollup: NetworkRollupMeta | undefined
}

export type BotsSectionProps = {
  data: SecurityData | undefined
  isLoading: boolean
  isFetching: boolean
  error: Error | null
  intervalButtons: React.ReactNode
  bucketSeconds: number
  timezone: string
  commonTimeLayout: PlotlyLayout
  getFieldLabel: (id: string) => string
  ngwafBotVisibility: ColumnVisibilityState
  setNgwafBotVisibility: Dispatch<SetStateAction<ColumnVisibilityState>>
  onNgwafBotVisChange: (id: string, vis: boolean) => void
  botVisibility: ColumnVisibilityState
  setBotVisibility: Dispatch<SetStateAction<ColumnVisibilityState>>
  onBotVisChange: (id: string, vis: boolean) => void
  botEfficiencyVisibility?: ColumnVisibilityState
  setBotEfficiencyVisibility?: Dispatch<SetStateAction<ColumnVisibilityState>>
  onBotEfficiencyVisChange?: (id: string, vis: boolean) => void
  fingerprintVisibility: ColumnVisibilityState
  setFingerprintVisibility: Dispatch<SetStateAction<ColumnVisibilityState>>
  onFingerprintVisChange: (id: string, vis: boolean) => void
  showTlsCiphers?: boolean
  cipherVisibility?: ColumnVisibilityState
  setCipherVisibility?: Dispatch<SetStateAction<ColumnVisibilityState>>
  onCipherVisChange?: (id: string, vis: boolean) => void
  summary?: SummaryQueryState
  hasActiveFilters?: boolean
}

export function BotsSection({
  data,
  isLoading,
  isFetching,
  error,
  intervalButtons,
  bucketSeconds,
  timezone,
  commonTimeLayout,
  getFieldLabel,
  ngwafBotVisibility,
  setNgwafBotVisibility,
  onNgwafBotVisChange,
  botVisibility,
  setBotVisibility,
  onBotVisChange,
  botEfficiencyVisibility = {},
  setBotEfficiencyVisibility,
  onBotEfficiencyVisChange,
  fingerprintVisibility,
  setFingerprintVisibility,
  onFingerprintVisChange,
  showTlsCiphers,
  cipherVisibility = {},
  setCipherVisibility,
  onCipherVisChange,
  summary,
  hasActiveFilters = false,
}: BotsSectionProps) {
  const { ready: activeFieldsReady, isFieldActive } = useActiveLogFields()
  const cipherCardVisible = showTlsCiphers ?? (activeFieldsReady && isFieldActive('tls_cipher'))
  const queryClient = React.useContext(QueryClientContext)
  const bootstrapNgwafConfigured = (
    queryClient?.getQueryData<Record<string, unknown>>(queryKeys.bootstrap()) as
      | { ngwaf_configured?: boolean }
      | undefined
  )?.ngwaf_configured
  const rdnsAvailable =
    (data as (SecurityData & { rdns_verification_available?: boolean }) | undefined)?.rdns_verification_available ?? true
  const resolvedBotColumns = React.useMemo(() => makeBotColumns(rdnsAvailable), [rdnsAvailable])
  const resolvedSecurityInfo = React.useMemo(() => getSecurityInfo(rdnsAvailable), [rdnsAvailable])
  const ngwafConfigured = data?.ngwaf_configured ?? bootstrapNgwafConfigured
  const labeledColumns = React.useCallback(
    (ids: readonly string[]) => ids.map((id) => ({ id, label: getFieldLabel(id) })),
    [getFieldLabel],
  )

  const ngwafBotsData = useNgwafBotsChartData(data, timezone, bucketSeconds)
  const botEfficiencyChartData = useBotEfficiencyChartData(data)

  const cardErr = error as AnalyticsCardError | null
  const sum = summary ?? { isLoading, isFetching, error, rollup: undefined }
  const sumErr = sum.error as AnalyticsCardError | null
  const fpColumns = React.useMemo(() => fingerprintColumns(sum.rollup), [sum.rollup])
  const tlsCipherColumns = React.useMemo(() => cipherColumns(sum.rollup), [sum.rollup])
  const efficiencyMarks = [
    boundMark(sum.rollup, 'bot_efficiency') && '≥ counts',
    approxMark(sum.rollup, 'bot_efficiency.referrals') && '≈ referrals',
  ].filter(Boolean).join(', ')
  const efficiencySuffix = efficiencyMarks ? ` (${efficiencyMarks})` : ''
  const uaEmptyMsg = isFieldActive('ua')
    ? 'No bot or crawler traffic detected in this time window.'
    : 'Requires User-Agent (ua) field to be enabled in Fastly logging.'

  return (
    <>
      {ngwafConfigured !== false && !(isCloudMode() && hasActiveFilters) && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
          <AnalyticsCard
            title="Verified Bots (NGWAF)"
            icon={<Bot className="h-4 w-4" />}
            headerAction={intervalButtons}
            isLoading={sum.isLoading}
            isFetching={sum.isFetching}
            loadingMessage="Loading NGWAF verified bots..."
            error={sumErr}
            className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
            contentClassName="p-2"
            helpTitle={SECURITY_INFO.ngwaf_bots.title}
            helpContent={SECURITY_INFO.ngwaf_bots.body}
          >
            {ngwafBotsData.length === 0 && !sum.isLoading ? (
              <div className="flex items-center justify-center h-full text-muted-foreground text-sm text-center px-4">
                {ngwafConfigured ? (
                  'No NGWAF bot detections in this time window.'
                ) : (
                  <>
                    Set <code className="mx-1 text-xs bg-muted px-1 rounded">ngwaf_workspace_id</code> in service
                    settings to enable NGWAF bot tracking.
                  </>
                )}
              </div>
            ) : (
              <PlotlyChart
                data={ngwafBotsData}
                layout={{
                  ...commonTimeLayout,
                  barmode: 'stack',
                  showlegend: true,
                  yaxis: { title: 'Requests', separatethousands: true, exponentformat: 'none' },
                }}
                height="100%"
              />
            )}
          </AnalyticsCard>

          <AnalyticsCard
            title="Verified Bot Names (NGWAF)"
            icon={<Bot className="h-4 w-4" />}
            headerAction={
              <ColumnVisibilityDropdown
                columns={labeledColumns(NGWAF_BOT_COLUMN_IDS)}
                visibility={ngwafBotVisibility}
                onChange={onNgwafBotVisChange}
              />
            }
            isLoading={sum.isLoading}
            isFetching={sum.isFetching}
            loadingMessage="Loading NGWAF bot names..."
            error={sumErr}
            className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
            contentClassName="p-0"
            helpTitle={SECURITY_INFO.ngwaf_bots.title}
            helpContent={SECURITY_INFO.ngwaf_bots.body}
          >
            <DataTable
              columns={ngwafBotColumns}
              data={data?.ngwaf_verified_bots || []}
              emptyMessage={
                sum.isLoading
                  ? ''
                  : ngwafConfigured
                    ? 'No NGWAF bot detections in this time window.'
                    : 'Set ngwaf_workspace_id in service settings to enable NGWAF bot tracking.'
              }
              hideToolbar
              tableContainerClassName="max-h-[280px]"
              columnVisibility={ngwafBotVisibility}
              onColumnVisibilityChange={setNgwafBotVisibility}
            />
          </AnalyticsCard>
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
        <AnalyticsCard
          title={`Well-Known Bots${boundMark(sum.rollup, 'wellknown_bots') ? ' (≥ counts)' : ''}`}
          icon={<Bot className="h-4 w-4" />}
          headerAction={
            <ColumnVisibilityDropdown
              columns={labeledColumns(BOT_COLUMN_IDS)}
              visibility={botVisibility}
              onChange={onBotVisChange}
            />
          }
          isLoading={isLoading}
          isFetching={isFetching}
          loadingMessage="Loading well-known bots..."
          error={cardErr}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-0"
          helpTitle={resolvedSecurityInfo.wellknown_bots.title}
          helpContent={resolvedSecurityInfo.wellknown_bots.body}
        >
          <DataTable
            columns={resolvedBotColumns}
            data={data?.wellknown_bots || []}
            emptyMessage={isLoading ? '' : 'No known bots detected. Ensure bot sources are cached in Admin settings.'}
            hideToolbar
            tableContainerClassName="max-h-[280px]"
            columnVisibility={botVisibility}
            onColumnVisibilityChange={setBotVisibility}
          />
        </AnalyticsCard>

        <AnalyticsCard
          title="Top TLS Fingerprints"
          icon={<Fingerprint className="h-4 w-4" />}
          headerAction={
            <ColumnVisibilityDropdown
              columns={labeledColumns(FINGERPRINT_COLUMN_IDS)}
              visibility={fingerprintVisibility}
              onChange={onFingerprintVisChange}
            />
          }
          isLoading={sum.isLoading}
          isFetching={sum.isFetching}
          loadingMessage="Loading TLS fingerprints..."
          error={sumErr}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-0"
          helpTitle={SECURITY_INFO.fingerprints.title}
          helpContent={SECURITY_INFO.fingerprints.body}
        >
          <FingerprintCoverageHint
            coverage={data?.fingerprint_coverage?.tls_ciphers_sha}
            field="tls_ciphers_sha"
            hasTraffic={Boolean(
              data && (
                (data.tls_fingerprints?.length ?? 0) > 0 ||
                (data.traffic_quality?.length ?? 0) > 0 ||
                (data.active_clients?.length ?? 0) > 0 ||
                (data.req_size_dist?.length ?? 0) > 0
              ),
            )}
          />
          <DataTable
            columns={fpColumns}
            data={data?.tls_fingerprints || []}
            emptyMessage={
              sum.isLoading
                ? ''
                : isFieldActive('ja3') || isFieldActive('ja4')
                  ? 'No TLS fingerprints in this time range.'
                  : 'Requires Security: TLS Fingerprinting (Group H) fields to be enabled in Fastly logging.'
            }
            hideToolbar
            tableContainerClassName="max-h-[240px]"
            columnVisibility={fingerprintVisibility}
            onColumnVisibilityChange={setFingerprintVisibility}
          />
        </AnalyticsCard>
      </div>

      {cipherCardVisible && (
        <div className="mb-6">
          <AnalyticsCard
            title="Client Cipher Breakdown"
            icon={<Lock className="h-4 w-4" />}
            headerAction={
              onCipherVisChange ? (
                <ColumnVisibilityDropdown
                  columns={labeledColumns(CIPHER_COLUMN_IDS)}
                  visibility={cipherVisibility}
                  onChange={onCipherVisChange}
                />
              ) : undefined
            }
            isLoading={sum.isLoading}
            isFetching={sum.isFetching}
            loadingMessage="Loading client TLS ciphers..."
            error={sumErr}
            className="h-[340px] [contain-intrinsic-size:340px] [content-visibility:auto]"
            contentClassName="p-0"
            helpTitle={SECURITY_INFO.ciphers.title}
            helpContent={SECURITY_INFO.ciphers.body}
          >
            <DataTable
              columns={tlsCipherColumns}
              data={data?.tls_ciphers || []}
              emptyMessage={
                sum.isLoading
                  ? ''
                  : 'No client TLS cipher data in this time range.'
              }
              hideToolbar
              tableContainerClassName="max-h-[250px]"
              columnVisibility={cipherVisibility}
              onColumnVisibilityChange={setCipherVisibility}
            />
          </AnalyticsCard>
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
        <AnalyticsCard
          title={`Bot & Crawler Cost vs. Referrals${efficiencySuffix}`}
          icon={<Scale className="h-4 w-4" />}
          isLoading={isLoading}
          isFetching={isFetching}
          loadingMessage="Loading bot cost vs. referrals chart..."
          error={cardErr}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-2"
          helpTitle={SECURITY_INFO.bot_efficiency.title}
          helpContent={SECURITY_INFO.bot_efficiency.body}
        >
          {botEfficiencyChartData.length === 0 && !isLoading ? (
            <div className="flex items-center justify-center h-full text-muted-foreground text-sm text-center px-4">
              {uaEmptyMsg}
            </div>
          ) : (
            <PlotlyChart
              data={botEfficiencyChartData}
              layout={{
                barmode: 'group',
                showlegend: true,
                yaxis: { title: 'Count', separatethousands: true, exponentformat: 'none' },
              }}
              height="100%"
            />
          )}
        </AnalyticsCard>

        <AnalyticsCard
          title={`Bot & Crawler Value vs. Cost (Bandwidth, Requests & Referrals)${efficiencySuffix}`}
          icon={<Scale className="h-4 w-4" />}
          headerAction={
            onBotEfficiencyVisChange ? (
              <ColumnVisibilityDropdown
                columns={labeledColumns(BOT_EFFICIENCY_COLUMN_IDS)}
                visibility={botEfficiencyVisibility}
                onChange={onBotEfficiencyVisChange}
              />
            ) : undefined
          }
          isLoading={isLoading}
          isFetching={isFetching}
          loadingMessage="Loading bot bandwidth & referral efficiency..."
          error={cardErr}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-0"
          helpTitle={SECURITY_INFO.bot_efficiency.title}
          helpContent={SECURITY_INFO.bot_efficiency.body}
        >
          <DataTable
            columns={botEfficiencyColumns}
            data={data?.bot_efficiency || []}
            emptyMessage={isLoading ? '' : uaEmptyMsg}
            hideToolbar
            tableContainerClassName="max-h-[280px]"
            columnVisibility={botEfficiencyVisibility}
            onColumnVisibilityChange={setBotEfficiencyVisibility}
          />
        </AnalyticsCard>
      </div>
    </>
  )
}
