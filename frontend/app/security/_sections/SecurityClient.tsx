'use client'

import React from 'react'
import dynamic from 'next/dynamic'
import { useQueryClient } from '@tanstack/react-query'
import { parseAsStringLiteral, useQueryState } from 'nuqs'
import { useTimezone, useColumnVisibility } from '@/hooks/useSSE'
import { useActiveLogFields, useBootstrapSettled, useFieldLabel } from '@/hooks/useBootstrap'
import { areCatalogRequirementsMet } from '@/lib/generated/catalogMeta.generated'
import { resolveRangeWire, useTimeLayout, type RangeWire } from '@/lib/utils'
import { analyticsReportQueryKey } from '@/lib/report-query-key'
import { useAnalyticsReportQuery, useReportRangeAnchor } from '@/hooks/useDashboardCards'
import { ReportLayout } from '@/components/ReportLayout'
import { client, extractApiError } from '@/lib/api'
import { Shield } from 'lucide-react'
import { Skeleton } from '@/components/ui/skeleton'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { ApproxBadge } from '@/app/origin/_sections/Aggregates'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { hasFilterValues } from '@/lib/cloud-engine/rollup-sections'
import type { components, operations } from '@/types/api.generated'
import { SECURITY_SSR_SECTIONS } from '@/lib/ssr/sections'
import { BotsSection, type SecurityData, type SummaryQueryState } from './BotsSection'
import { SECURITY_OPT_IN_BREAKDOWN_SECTIONS } from './botsSectionConfig'
import { HeaderAnomaliesSection, NetworkSection } from './ThreatIntelSection'

const ThreatIntelPanel = dynamic(
  () => import('./ThreatIntelSection').then((m) => m.ThreatIntelPanel),
  { ssr: false, loading: () => <Skeleton className="w-full h-[360px] rounded-xl" /> },
)

const ProxyWatchdogSection = dynamic(
  () => import('./ProxyWatchdogSection').then((m) => m.ProxyWatchdogSection),
  { ssr: false, loading: () => <Skeleton className="w-full h-[420px] rounded-xl" /> },
)

export { ThreatIntelPanel, HeaderAnomaliesSection, NetworkSection }

const SECURITY_TABS = ['waf-activity', 'threat-intel', 'proxy-watchdog'] as const
const securityTabParser = parseAsStringLiteral(SECURITY_TABS).withDefault('waf-activity')

type SecuritySections = NonNullable<components['schemas']['SecurityAggregatesRequest']['sections']>
const SECURITY_SECTIONS: SecuritySections = [...SECURITY_SSR_SECTIONS, 'proxies']
const WAF_ACTIVITY_SECTIONS: SecuritySections = SECURITY_SECTIONS.filter((s) => s !== 'proxies')
const PROXIES_SECTIONS: SecuritySections = ['proxies']

type SecurityFilters = components['schemas']['SecurityAggregatesRequest']['filters']

interface SecurityBodyProps {
  startTime: string | null
  endTime: string | null
  activeServiceId: string | null
  filterPayload: SecurityFilters
  bucketSeconds: number
  intervalButtons: React.ReactNode
  timezone: string
  getFieldLabel: (field: string) => string
  relativeRange: string | null
  isAutoRange: boolean
  anchor: string
}

function SecurityBody({
  startTime,
  endTime,
  activeServiceId,
  filterPayload,
  bucketSeconds,
  intervalButtons,
  timezone,
  getFieldLabel,
  relativeRange,
  isAutoRange,
  anchor,
}: SecurityBodyProps) {
  const commonTimeLayout = useTimeLayout(startTime, endTime, timezone)
  const [activeTab, setActiveTab] = useQueryState('tab', securityTabParser)
  const [topIpVisibility, setTopIpVisibility, onTopIpVisChange] = useColumnVisibility()
  const [botVisibility, setBotVisibility, onBotVisChange] = useColumnVisibility()
  const [botEfficiencyVisibility, setBotEfficiencyVisibility, onBotEfficiencyVisChange] = useColumnVisibility()
  const [ngwafBotVisibility, setNgwafBotVisibility] = useColumnVisibility()

  const bootstrapSettled = useBootstrapSettled()
  const { ready: activeFieldsReady, isFieldActive } = useActiveLogFields(activeServiceId)
  const activeFieldsSettled = activeFieldsReady || bootstrapSettled
  const activeOptInSections = React.useMemo(
    () =>
      activeFieldsReady
        ? SECURITY_OPT_IN_BREAKDOWN_SECTIONS.filter(({ widgetId }) =>
            areCatalogRequirementsMet(widgetId, isFieldActive),
          ).map(({ section }) => section)
        : [],
    [activeFieldsReady, isFieldActive],
  )
  const activeOptInKey = activeOptInSections.join(',')
  const wafActivitySections = React.useMemo<SecuritySections>(
    () => (activeOptInKey ? [...WAF_ACTIVITY_SECTIONS, ...activeOptInSections] : WAF_ACTIVITY_SECTIONS),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [activeOptInKey],
  )

  const queryClient = useQueryClient()
  const cloudMode = isCloudMode()
  const unfiltered = !hasFilterValues(filterPayload)
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }
  const { rangeKey } = resolveRangeWire(range)
  const baseQueryKey = React.useMemo(
    () =>
      analyticsReportQueryKey({
        namespace: ['security', 'aggregates'],
        serviceId: activeServiceId,
        rangeToken: rangeKey,
        anchor,
        filterPayload,
        keyParts: [bucketSeconds, false],
      }),
    [activeServiceId, rangeKey, anchor, filterPayload, bucketSeconds],
  )
  // Reuse an SSR-seeded base cache entry when present; otherwise coalesce opt-in sections into Call 1.
  const hasBaseCacheData = !cloudMode && queryClient.getQueryData(baseQueryKey) !== undefined
  const useSeparateOptIn = hasBaseCacheData && activeOptInSections.length > 0
  const mergeOptInIntoMain = !cloudMode && !useSeparateOptIn && activeOptInSections.length > 0
  const mainSections = cloudMode || mergeOptInIntoMain ? wafActivitySections : WAF_ACTIVITY_SECTIONS
  const mainKeyParts = cloudMode
    ? [bucketSeconds, wafActivitySections]
    : [bucketSeconds, mergeOptInIntoMain ? activeOptInKey : false]
  const fetchSecurity = async (sections: SecuritySections, rangeBody: RangeWire['rangeBody'], signal: AbortSignal | undefined) => {
    if (!cloudMode && unfiltered) {
      type BundleQuery = NonNullable<
        operations['security_bundle_get_api_security_bundle_get']['parameters']['query']
      > & { sections?: SecuritySections }
      const query: BundleQuery = {
        bucket_seconds: bucketSeconds,
        sections,
        ...rangeBody,
      }
      const { data, error } = await client.GET('/api/security/bundle', {
        signal,
        params: { query },
      })
      if (error) throw new Error(extractApiError(error))
      return data
    }
    const { data, error } = await client.POST('/api/security/aggregates', {
      signal,
      body: { filters: filterPayload, bucket_seconds: bucketSeconds, sections, ...rangeBody },
    })
    if (error) throw new Error(extractApiError(error))
    return data
  }

  const securityQuery = useAnalyticsReportQuery<SecurityData | undefined>({
    namespace: ['security', 'aggregates'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: mainKeyParts,
    queryOptions: { enabled: activeFieldsSettled || hasBaseCacheData },
    queryFn: ({ rangeBody, signal }) => fetchSecurity(mainSections, rangeBody, signal),
  })

  const optInQuery = useAnalyticsReportQuery<SecurityData | undefined>({
    namespace: ['security', 'aggregates', 'opt-in'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [bucketSeconds, activeOptInKey],
    queryOptions: { enabled: useSeparateOptIn },
    queryFn: ({ rangeBody, signal }) => fetchSecurity(activeOptInSections, rangeBody, signal),
  })

  const watchdogEnabled = !activeFieldsReady || isFieldActive('rtt_min') || (cloudMode && isFieldActive('tcpi_min_rtt'))
  const proxiesQuery = useAnalyticsReportQuery<SecurityData | undefined>({
    namespace: ['security', 'aggregates', 'proxies'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [bucketSeconds],
    queryOptions: { enabled: activeTab === 'proxy-watchdog' && activeFieldsSettled && watchdogEnabled },
    queryFn: ({ rangeBody, signal }) => fetchSecurity(PROXIES_SECTIONS, rangeBody, signal),
  })

  const rawData = securityQuery.data
  const data = React.useMemo(() => {
    if (!useSeparateOptIn || !optInQuery.data) return rawData
    const merged: Record<string, unknown> = { ...(rawData ?? {}) }
    const optIn = optInQuery.data as Record<string, unknown>
    for (const section of activeOptInSections) {
      if (section in optIn) {
        merged[section] = optIn[section]
      }
    }
    return merged as SecurityData
  }, [useSeparateOptIn, rawData, optInQuery.data, activeOptInSections])
  const isCloudUnfiltered = cloudMode && unfiltered
  const rollup = isCloudUnfiltered ? readRollupMeta(rawData) : undefined
  const summary: SummaryQueryState | undefined = isCloudUnfiltered
    ? {
        isLoading: securityQuery.isLoading,
        isFetching: securityQuery.isFetching,
        error: securityQuery.error ?? null,
        rollup,
      }
    : undefined

  const qCommon = {
    data,
    isLoading: securityQuery.isLoading,
    isFetching: securityQuery.isFetching,
    error: securityQuery.error ?? null,
    summary,
  }

  return (
    <Tabs
      value={activeTab}
      onValueChange={(v) => void setActiveTab(v as (typeof SECURITY_TABS)[number])}
      className="space-y-6"
    >
      <TabsList className="grid grid-cols-3 max-w-[600px]">
        <TabsTrigger value="waf-activity">WAF Activity</TabsTrigger>
        <TabsTrigger value="threat-intel">Threat Intelligence</TabsTrigger>
        <TabsTrigger value="proxy-watchdog">VPN & Proxy Watchdog</TabsTrigger>
      </TabsList>

      <TabsContent value="waf-activity" className="space-y-6">
        <RollupDataThroughSlot
          reserve={isCloudUnfiltered}
          meta={rollup}
        />
        {data?._approx === true && (
          <div className="flex items-center">
            <ApproxBadge message={data._approx_note ?? 'Security counts are sampled and scaled.'} />
          </div>
        )}
        <BotsSection
          {...qCommon}
          hasActiveFilters={!unfiltered}
          intervalButtons={intervalButtons}
          bucketSeconds={bucketSeconds}
          timezone={timezone}
          commonTimeLayout={commonTimeLayout}
          getFieldLabel={getFieldLabel}
          ngwafBotVisibility={ngwafBotVisibility}
          setNgwafBotVisibility={setNgwafBotVisibility}
          onNgwafBotVisChange={(id, vis) => setNgwafBotVisibility((prev) => ({ ...prev, [id]: vis }))}
          botVisibility={botVisibility}
          setBotVisibility={setBotVisibility}
          onBotVisChange={onBotVisChange}
          botEfficiencyVisibility={botEfficiencyVisibility}
          setBotEfficiencyVisibility={setBotEfficiencyVisibility}
          onBotEfficiencyVisChange={onBotEfficiencyVisChange}
          activeOptInSections={activeOptInSections}
          optInLoading={useSeparateOptIn ? optInQuery.isLoading : undefined}
          optInFetching={useSeparateOptIn ? optInQuery.isFetching : undefined}
          optInError={useSeparateOptIn ? (optInQuery.error ?? null) : undefined}
        />
        <HeaderAnomaliesSection
          {...qCommon}
          getFieldLabel={getFieldLabel}
          topIpVisibility={topIpVisibility}
          setTopIpVisibility={setTopIpVisibility}
          onTopIpVisChange={onTopIpVisChange}
        />
        <NetworkSection {...qCommon} timezone={timezone} commonTimeLayout={commonTimeLayout} />
      </TabsContent>

      <TabsContent value="threat-intel">
        <ThreatIntelPanel
          serviceId={activeServiceId}
          startTime={startTime}
          endTime={endTime}
          filterPayload={filterPayload}
        />
      </TabsContent>

      <TabsContent value="proxy-watchdog">
        <RollupDataThroughSlot
          reserve={isCloudUnfiltered}
          meta={readRollupMeta(proxiesQuery.data)}
          className="mb-6"
        />
        {proxiesQuery.data?._approx === true && (
          <div className="flex items-center mb-4">
            <ApproxBadge message={proxiesQuery.data._approx_note ?? 'Proxy watchdog metrics are sampled.'} />
          </div>
        )}
        <ProxyWatchdogSection
          enabled={watchdogEnabled}
          data={proxiesQuery.data}
          rollup={readRollupMeta(proxiesQuery.data)}
          isLoading={!activeFieldsSettled || proxiesQuery.isLoading}
          error={proxiesQuery.error ?? null}
          startTime={startTime}
          endTime={endTime}
          activeServiceId={activeServiceId}
          filterPayload={filterPayload}
        />
      </TabsContent>
    </Tabs>
  )
}

export default function SecurityClient({ nowServerStr }: { nowServerStr?: string }) {
  const getFieldLabel = useFieldLabel()
  const timezone = useTimezone()
  const { relativeRange, isAutoRange, anchor } = useReportRangeAnchor(nowServerStr)

  return (
    <ReportLayout
      title="Security"
      description="Monitor TLS cipher and protocol health, verify well-known bot and AI crawler identities, analyze request anomalies, inspect proxy exposure, and track client fingerprint coverage."
      icon={Shield}
    >
      {(props) => (
        <SecurityBody
          {...props}
          timezone={timezone}
          getFieldLabel={getFieldLabel}
          relativeRange={relativeRange}
          isAutoRange={isAutoRange}
          anchor={anchor}
        />
      )}
    </ReportLayout>
  )
}
