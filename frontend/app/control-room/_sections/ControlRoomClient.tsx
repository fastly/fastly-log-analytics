'use client'

import React, { useMemo } from 'react'
import dynamic from 'next/dynamic'
import { parseAsStringLiteral, useQueryState } from 'nuqs'
import { Radio, BarChart3, Gauge, HardDrive, Shield, Network, Settings } from 'lucide-react'
import { ReportShell } from '@/components/ReportLayout'
import { DashboardSkeleton } from '@/components/ui/skeleton'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { useTimezone } from '@/hooks/useSSE'
import { useIsAnalyst } from '@/hooks/useBootstrap'
import {
  type MetricsData,
  type MetricsTick,
  useTickHistory,
  RealtimeMetricCard,
  RealtimeChart,
  CorrelatorLeaderboard,
  ConnectionBadge,
  FreshnessBadge,
  useErrorStream,
  useRealtimeStream,
} from './ControlRoomWidgets'
import { OverviewTab, MobileOverview } from './ControlRoomOverviewTab'
import { QuarantineSection } from './QuarantineSection'
import { SystemJobsStrip, BotSourcesPanel } from './BotSourcesAndJobsPanels'

const PerformanceTab = dynamic(
  () => import('./ControlRoomPerformanceOriginTabs').then((m) => m.PerformanceTab),
  { ssr: false, loading: () => <DashboardSkeleton /> },
)
const OriginTab = dynamic(
  () => import('./ControlRoomPerformanceOriginTabs').then((m) => m.OriginTab),
  { ssr: false, loading: () => <DashboardSkeleton /> },
)
const SecurityTab = dynamic(
  () => import('./ControlRoomSecurityNetworkTabs').then((m) => m.SecurityTab),
  { ssr: false, loading: () => <DashboardSkeleton /> },
)
const NetworkTab = dynamic(
  () => import('./ControlRoomSecurityNetworkTabs').then((m) => m.NetworkTab),
  { ssr: false, loading: () => <DashboardSkeleton /> },
)
const AdminHealthTab = dynamic(
  () => import('./ControlRoomAdminHealthTab').then((m) => m.AdminHealthTab),
  { ssr: false, loading: () => <DashboardSkeleton /> },
)

export {
  useTickHistory,
  RealtimeMetricCard,
  RealtimeChart,
  CorrelatorLeaderboard,
  QuarantineSection,
  SystemJobsStrip,
  BotSourcesPanel,
}
export type { MetricsData, MetricsTick }

const TABS = [
  { id: 'overview', label: 'Summary', icon: BarChart3, historicalHref: '/dashboard' },
  { id: 'origin', label: 'CDN & Caching', icon: HardDrive, historicalHref: '/origin' },
  { id: 'security', label: 'Security', icon: Shield, historicalHref: '/security' },
  { id: 'performance', label: 'Performance', icon: Gauge, historicalHref: '/performance' },
  { id: 'network', label: 'Network', icon: Network, historicalHref: '/network' },
  { id: 'admin', label: 'Admin', icon: Settings, historicalHref: null, adminOnly: true },
] as const

const TAB_IDS = ['overview', 'origin', 'security', 'performance', 'network', 'admin'] as const
type TabId = (typeof TABS)[number]['id']

export default function ControlRoomClient() {
  const [requestedTab, setActiveTab] = useQueryState('tab', parseAsStringLiteral(TAB_IDS).withDefault('overview'))
  const isAnalyst = useIsAnalyst()
  const activeTab = isAnalyst && requestedTab === 'admin' ? 'overview' : requestedTab
  const timezone = useTimezone()
  const { connected, lastTickTime, latestTick, allTicks, rtDown } = useRealtimeStream()
  const {
    connected: errorsConnected,
    events: errorEvents,
    lagSeconds: errorLagSeconds,
    latestLogAt: errorLatestLogAt,
    piiRestricted: errorPiiRestricted,
    budgetExceeded: errorBudgetExceeded,
  } = useErrorStream()
  const { series, rollingAvg } = useTickHistory(allTicks)
  const visibleTabs = useMemo(() => TABS.filter((tab) => !('adminOnly' in tab && tab.adminOnly) || !isAnalyst), [isAnalyst])
  const commonProps = { tick: latestTick, rtDown, series, rollingAvg }

  return (
    <ReportShell
      title="Control Room"
      icon={Radio}
      description="Real-time SRE monitoring"
      headerActions={
        <div className="flex items-center gap-2 flex-wrap">
          <ConnectionBadge connected={connected} />
          <FreshnessBadge lastTickTime={lastTickTime} timezone={timezone} />
        </div>
      }
    >
      <MobileOverview
        connected={connected}
        lastTickTime={lastTickTime}
        timezone={timezone}
        tick={latestTick}
        rtDown={rtDown}
      />
      <div className="hidden md:block">
        <Tabs defaultValue="overview" value={activeTab} onValueChange={(v) => void setActiveTab(v as TabId)}>
          <TabsList className="mb-4 flex-wrap">
            {visibleTabs.map((tab) => (
              <TabsTrigger key={tab.id} value={tab.id}>
                <tab.icon className="h-4 w-4" />
                {tab.label}
              </TabsTrigger>
            ))}
          </TabsList>
          {visibleTabs.map((tab) => (
            <TabsContent key={tab.id} value={tab.id}>
              {tab.id === 'overview' ? (
                <OverviewTab
                  {...commonProps}
                  historicalHref={tab.historicalHref ?? '/dashboard'}
                  errorEvents={errorEvents}
                  errorsConnected={errorsConnected}
                  errorLagSeconds={errorLagSeconds}
                  errorLatestLogAt={errorLatestLogAt}
                  errorPiiRestricted={errorPiiRestricted}
                  errorBudgetExceeded={errorBudgetExceeded}
                  timezone={timezone}
                />
              ) : tab.id === 'performance' ? (
                <PerformanceTab {...commonProps} historicalHref={tab.historicalHref ?? '/performance'} />
              ) : tab.id === 'origin' ? (
                <OriginTab {...commonProps} historicalHref={tab.historicalHref ?? '/origin'} />
              ) : tab.id === 'security' ? (
                <SecurityTab {...commonProps} historicalHref={tab.historicalHref ?? '/security'} />
              ) : tab.id === 'network' ? (
                <NetworkTab {...commonProps} historicalHref={tab.historicalHref ?? '/network'} />
              ) : tab.id === 'admin' ? (
                <AdminHealthTab {...commonProps} connected={connected} />
              ) : null}
            </TabsContent>
          ))}
        </Tabs>
      </div>
    </ReportShell>
  )
}
