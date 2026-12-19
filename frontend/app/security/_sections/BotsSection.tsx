'use client'

import React from 'react'
import type { Dispatch, SetStateAction } from 'react'
import { QueryClientContext } from '@tanstack/react-query'
import type { ColumnVisibilityState } from '@tanstack/react-table'
import { useActiveLogFields, useBootstrap, useCapabilities, useNgwafCapability } from '@/hooks/useBootstrap'
import { areVirtualFieldRequirementsMet } from '@/hooks/useDashboardCardDefinitions'
import { queryKeys } from '@/lib/api'
import {
  areCatalogRequirementsMet,
  GENERATED_VIRTUAL_FIELD_PREREQS,
  GENERATED_WIDGET_PREREQS,
} from '@/lib/generated/catalogMeta.generated'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { DataTable, ColumnVisibilityDropdown } from '@/components/DataTable'
import { DimensionBreakdownCard } from '@/components/DimensionBreakdownCard'
import { PlotlyChart } from '@/components/PlotlyChart'
import { Bot, Fingerprint, Scale } from 'lucide-react'
import type { PlotlyLayout } from '@/types/api'
import { approxMark, boundMark, type NetworkRollupMeta } from '@/components/network/rollupLabels'
import {
  BOT_COLUMN_IDS,
  BOT_EFFICIENCY_COLUMN_IDS,
  botEfficiencyColumns,
  CIPHER_COLUMN_IDS,
  FINGERPRINT_COLUMN_IDS,
  FingerprintCoverageHint,
  getSecurityInfo,
  makeBotColumns,
  NGWAF_BOT_COLUMN_IDS,
  ngwafBotColumns,
  SECURITY_INFO,
  SECURITY_OPT_IN_CARD_CONFIGS,
  TLS_FINGERPRINT_BREAKDOWN_SPEC,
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
  fingerprintVisibility?: ColumnVisibilityState
  setFingerprintVisibility?: Dispatch<SetStateAction<ColumnVisibilityState>>
  onFingerprintVisChange?: (id: string, vis: boolean) => void
  activeOptInSections?: readonly string[]
  optInLoading?: boolean
  optInFetching?: boolean
  optInError?: Error | null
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
  activeOptInSections,
  optInLoading,
  optInFetching,
  optInError,
  summary,
  hasActiveFilters = false,
}: BotsSectionProps) {
  const { analytics_rollup_first: analyticsRollupFirst } = useCapabilities()
  const { ready: activeFieldsReady, isFieldActive, serviceId } = useActiveLogFields()
  const activeOptInSet = React.useMemo(
    () => (activeOptInSections ? new Set(activeOptInSections) : null),
    [activeOptInSections],
  )
  const queryClient = React.useContext(QueryClientContext)
  const bootstrap = queryClient?.getQueryData<ReturnType<typeof useBootstrap>['data']>(queryKeys.bootstrap())
  const scopedNgwafConfigured = useNgwafCapability(bootstrap, serviceId, data?.ngwaf_configured == null)
  const bootstrapNgwafConfigured = bootstrap && (
    typeof bootstrap.ngwaf_configured === 'boolean' || (serviceId && serviceId !== bootstrap.active_service_id)
  ) ? scopedNgwafConfigured : undefined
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
  const efficiencyMarks = [
    boundMark(sum.rollup, 'bot_efficiency') && '≥ counts',
    approxMark(sum.rollup, 'bot_efficiency.referrals') && '≈ referrals',
  ].filter(Boolean).join(', ')
  const efficiencySuffix = efficiencyMarks ? ` (${efficiencyMarks})` : ''
  const ngwafEmptyMessage = !ngwafConfigured
    ? 'Set ngwaf_workspace_id in service settings to enable NGWAF bot tracking.'
    : !activeFieldsReady
      ? 'Checking log field settings...'
      : !areVirtualFieldRequirementsMet('_ngwaf_bot_name', isFieldActive)
        ? GENERATED_VIRTUAL_FIELD_PREREQS._ngwaf_bot_name.prereq_message
        : 'No NGWAF bot detections in this time window.'
  const knownBotsEmptyMessage = !activeFieldsReady
    ? 'Checking log field settings...'
    : !areVirtualFieldRequirementsMet('_bot_name', isFieldActive)
      ? GENERATED_VIRTUAL_FIELD_PREREQS._bot_name.prereq_message
      : 'No known bots detected. Ensure bot sources are cached in Admin settings.'
  const uaEmptyMsg = areCatalogRequirementsMet('security_bot_efficiency', isFieldActive)
    ? 'No bot or crawler traffic detected in this time window.'
    : (GENERATED_WIDGET_PREREQS.security_bot_efficiency.prereq_message ??
      'No bot or crawler traffic detected in this time window.')

  return (
    <>
      {ngwafConfigured !== false && !(analyticsRollupFirst && hasActiveFilters) && (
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
                {ngwafEmptyMessage}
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
                  : ngwafEmptyMessage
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
            emptyMessage={isLoading ? '' : knownBotsEmptyMessage}
            hideToolbar
            tableContainerClassName="max-h-[280px]"
            columnVisibility={botVisibility}
            onColumnVisibilityChange={setBotVisibility}
          />
        </AnalyticsCard>

        <DimensionBreakdownCard
          spec={TLS_FINGERPRINT_BREAKDOWN_SPEC}
          title="Top TLS Fingerprints"
          icon={<Fingerprint className="h-4 w-4" />}
          helpTitle={SECURITY_INFO.fingerprints.title}
          helpContent={SECURITY_INFO.fingerprints.body}
          data={data?.tls_fingerprints}
          isLoading={sum.isLoading}
          isFetching={sum.isFetching}
          error={sumErr}
          loadingMessage="Loading TLS fingerprints..."
          emptyMessage="No TLS fingerprints in this time range."
          inactiveEmptyMessage={GENERATED_WIDGET_PREREQS.security_tls_fingerprints.prereq_message}
          requiredAnyFieldIds={GENERATED_WIDGET_PREREQS.security_tls_fingerprints.required_any_fields}
          rollup={sum.rollup}
          columnIds={FINGERPRINT_COLUMN_IDS}
          visibility={fingerprintVisibility}
          onVisibilityStateChange={setFingerprintVisibility}
          onColumnVisibilityToggle={onFingerprintVisChange}
          banner={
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
          }
        />
      </div>

      {SECURITY_OPT_IN_CARD_CONFIGS.map((card) => {
        const visible = activeOptInSet
          ? activeOptInSet.has(card.section)
          : activeFieldsReady && areCatalogRequirementsMet(card.widgetId, isFieldActive)
        const help = SECURITY_INFO[card.helpKey]
        const CardIcon = card.icon
        return (
          <DimensionBreakdownCard
            key={card.section}
            spec={card.spec}
            title={card.title}
            icon={<CardIcon className="h-4 w-4" />}
            helpTitle={help.title}
            helpContent={help.body}
            data={data?.[card.section]}
            isLoading={optInLoading ?? sum.isLoading}
            isFetching={optInFetching ?? sum.isFetching}
            error={(optInError ?? sumErr) as AnalyticsCardError | null}
            loadingMessage={card.loadingMessage}
            emptyMessage={card.emptyMessage}
            optInFieldId={card.optInFieldId}
            visibleOverride={visible}
            rollup={sum.rollup}
            columnIds={card.columnIds}
            wrapperClassName="mb-6"
            cardClassName="h-[340px] [contain-intrinsic-size:340px] [content-visibility:auto]"
            tableContainerClassName="max-h-[250px]"
          />
        )
      })}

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
