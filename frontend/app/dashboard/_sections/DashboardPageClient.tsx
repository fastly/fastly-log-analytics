'use client'

import dynamic from 'next/dynamic'

import { Skeleton } from '@/components/ui/skeleton'

import DashboardCore from './DashboardCore'

const GeoMap = dynamic(
  () => import('./DashboardWidgets').then((module) => module.GeoMap),
  {
    ssr: false,
    loading: () => (
      <div className="border rounded-lg p-4 flex flex-col">
        <h3 className="text-sm font-medium mb-4 text-foreground">Requests by Country</h3>
        <div data-empty-placeholder="true" className="flex-1 min-h-[300px] h-[340px] flex items-center justify-center bg-muted/20 rounded-md">
          <span className="text-muted-foreground text-sm animate-pulse">Loading map...</span>
        </div>
      </div>
    ),
  },
)

const CardGrid = dynamic(
  () => import('./DashboardWidgets').then((module) => module.CardGrid),
  {
    ssr: false,
    loading: () => <Skeleton className="h-[420px] w-full rounded-lg" />,
  },
)

const DashboardHeader = dynamic(
  () => import('./DashboardWidgets').then((module) => module.DashboardHeader),
  {
    ssr: false,
    loading: () => <Skeleton className="h-9 w-24 rounded-md" />,
  },
)

export default function DashboardPageClient({ nowServerStr }: { nowServerStr?: string }) {
  return (
    <DashboardCore
      nowServerStr={nowServerStr}
      CardGridComponent={CardGrid}
      DashboardHeaderComponent={DashboardHeader}
      GeoMapComponent={GeoMap}
    />
  )
}
