'use client'

import React from 'react'
import dynamic from 'next/dynamic'
import type { components } from '@/types/api.generated'
import {
  CARD_CATEGORIES, CATEGORIZED_CARD_IDS, CLOUD_ONLY_CARD_IDS, CUSTOM_TINT,
  type DashboardCard,
} from '@/hooks/useDashboardCards'
import { useActiveLogFields } from '@/hooks/useBootstrap'
import { customFieldPickerLabel } from '@/lib/apiLogFields'
import { areCatalogRequirementsMet, GENERATED_WIDGET_PREREQS } from '@/lib/generated/catalogMeta.generated'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Checkbox } from '@/components/ui/checkbox'
import { Label } from '@/components/ui/label'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { LayoutDashboard, EyeOff, ChevronDown, ChevronRight, Bot } from 'lucide-react'
import { CardErrorState } from '@/components/AnalyticsCard'
import { CardHelpButton } from '@/components/ui/confirm-dialog'
import { cn } from '@/lib/utils'
import { formatCount } from '@/lib/format'
import { RequestsByCountryHelp } from './DashboardHelp'

const TopTenTable = dynamic(
  () => import('@/components/Dashboard/TopTenTable').then((m) => m.TopTenTable),
  {
    ssr: false,
    loading: () => <CardSkeleton isReady />,
  },
)

type CatalogEntry = components['schemas']['LogFieldCatalogEntry']
type CatalogGroup = components['schemas']['LogFieldCatalogGroup']
type Aggregates = components['schemas']['AggregatesResponse']
type TopBots = components['schemas']['SecurityTopBotsResponse']

export type DashboardCatalog = {
  fields?: Pick<CatalogEntry, 'id' | 'label' | 'group' | 'unit' | 'precision'>[] | null
  groups?: Pick<CatalogGroup, 'id' | 'label'>[] | null
}
export type DashboardAggregates = Partial<Pick<Aggregates, 'data' | 'map_data' | 'time_series' | 'metric' | 'interval' | '_approx' | '_approx_note'>>

export interface CardGridProps {
  visibleCardList: DashboardCard[]; isReady: boolean; isFetchingAggs: boolean
  aggregates: DashboardAggregates | null | undefined; compareAggregates: DashboardAggregates | null | undefined
  compareMode: boolean; topBotsData: TopBots | null | undefined; topBotsError?: unknown; onRetryTopBots?: () => void
  compareError?: unknown; onRetryCompare?: () => void
  collapsedSections: Set<string>; toggleSectionCollapsed: (id: string) => void
  onRowClick: (column: string, value: string | number) => void
}

function CardSkeleton({ isReady }: { isReady: boolean }) {
  return (
    <div data-empty-placeholder="true" className="border rounded-lg p-4 h-[392px] flex items-center justify-center bg-muted/20 [content-visibility:auto] [contain-intrinsic-size:392px]">
      <span className="text-muted-foreground text-xs animate-pulse">{!isReady ? 'Initializing...' : 'Loading...'}</span>
    </div>
  )
}

export function CardGrid({
  visibleCardList, isReady, isFetchingAggs, aggregates, compareAggregates, compareMode,
  topBotsData, topBotsError, onRetryTopBots, compareError, onRetryCompare,
  collapsedSections, toggleSectionCollapsed, onRowClick,
}: CardGridProps) {
  if (visibleCardList.length === 0) {
    if (isReady) return null
    return (
      <div className="flex flex-col gap-4">
        {CARD_CATEGORIES.map(cat => ({
          ...cat,
          cardIds: cat.cardIds.filter(id => !CLOUD_ONLY_CARD_IDS.has(id)),
        })).filter(cat => cat.cardIds.length > 0).map((cat) => (
          <section key={`skel-${cat.id}`} className={cn('rounded-lg border', cat.tint.bg, cat.tint.border)}>
            <div className="w-full flex items-center gap-2 px-4 py-2.5">
              <ChevronDown className="h-3.5 w-3.5 text-muted-foreground" />
              <span className={cn('inline-block w-1.5 h-1.5 rounded-full', cat.tint.dot)} />
              <h3 className="text-[10px] uppercase font-bold tracking-wider text-muted-foreground">{cat.label}</h3>
              <span className="text-[10px] text-muted-foreground/60 font-mono">{cat.cardIds.length}</span>
            </div>
            <div className="grid grid-cols-1 md:grid-cols-3 lg:grid-cols-4 xl:grid-cols-5 gap-4 px-4 pb-4 pt-1">
              {cat.cardIds.map((id) => <CardSkeleton key={`skel-${cat.id}-${id}`} isReady={isReady} />)}
            </div>
          </section>
        ))}
      </div>
    )
  }

  const visibleById = new Map(visibleCardList.map((c) => [c.id, c]))
  const renderCard = (card: DashboardCard) => {
    const isBotCard = card.id === '_bot_name' || card.id === '_ngwaf_bot_name'
    if (isBotCard && topBotsError) {
      return <CardErrorState key={card.id} icon={<Bot className="h-4 w-4" />} title={card.label} message="Failed to load bot data." onRetry={() => onRetryTopBots?.()} />
    }
    if (!isReady || !aggregates || (isBotCard && !topBotsData)) {
      return <CardSkeleton key={card.id} isReady={isReady} />
    }
    const botItems = isBotCard ? (card.id === '_bot_name' ? (topBotsData?.bots ?? []) : (topBotsData?.ngwaf_bots ?? [])) : null
    const tableData = botItems
      ? {
          total: botItems.reduce((acc, b) => acc + b.request_count, 0),
          top: botItems.map((b) => ({
            value: card.id === '_bot_name' ? ('id' in b && b.id ? b.id : b.name) : b.name,
            label: b.name, count: b.request_count,
          })),
        }
      : aggregates?.data?.[card.id]

    return (
      <TopTenTable
        key={card.id}
        title={card.label} icon={card.id === '_bot_name' ? <Bot className="h-4 w-4" /> : undefined}
        field={card.id} inActiveFormat={card.inActiveFormat} data={tableData}
        compareData={isBotCard ? undefined : (compareMode ? compareAggregates?.data?.[card.id] : undefined)}
        onRowClick={onRowClick}
      />
    )
  }

  const sections = CARD_CATEGORIES.map(cat => ({ ...cat, cards: cat.cardIds.flatMap(id => visibleById.get(id) ?? []) })).filter(s => s.cards.length > 0)
  const customCards = visibleCardList.filter((c) => !CATEGORIZED_CARD_IDS.has(c.id))
  if (customCards.length > 0) sections.push({ id: 'custom', label: 'Custom', cardIds: [], cards: customCards, tint: CUSTOM_TINT })

  return (
    <div className={cn('flex flex-col gap-4 transition-opacity duration-100', isFetchingAggs && 'opacity-40 pointer-events-none')}>
      {compareMode && compareError ? (
        <div role="alert" className="flex items-center justify-between gap-2 rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2 text-xs text-destructive">
          <span>Failed to load comparison data — cards show the current period only.</span>
          {onRetryCompare && <button type="button" onClick={() => onRetryCompare()} className="rounded border border-destructive/40 px-2 py-0.5 hover:bg-destructive/10">Retry</button>}
        </div>
      ) : null}
      {sections.map(section => {
        const isCollapsed = collapsedSections.has(section.id)
        const Chevron = isCollapsed ? ChevronRight : ChevronDown
        return (
          <section key={section.id} className={cn('rounded-lg border', section.tint.bg, section.tint.border)}>
            <button
              type="button" onClick={() => toggleSectionCollapsed(section.id)} aria-expanded={!isCollapsed} aria-controls={`section-${section.id}-cards`}
              className="w-full flex items-center gap-2 px-4 py-2.5 text-left hover:bg-black/[0.02] dark:hover:bg-white/[0.03] rounded-t-lg transition-colors group"
            >
              <Chevron className="h-3.5 w-3.5 text-muted-foreground group-hover:text-foreground transition-colors" />
              <span className={cn('inline-block w-1.5 h-1.5 rounded-full', section.tint.dot)} />
              <h3 className="text-[10px] uppercase font-bold tracking-wider text-muted-foreground group-hover:text-foreground transition-colors">{section.label}</h3>
              <span className="text-[10px] text-muted-foreground/60 font-mono">{section.cards.length}</span>
            </button>
            {!isCollapsed && (
              <div id={`section-${section.id}-cards`} className="grid grid-cols-1 md:grid-cols-3 lg:grid-cols-4 xl:grid-cols-5 gap-4 px-4 pb-4 pt-1">
                {section.cards.map((card) => renderCard(card))}
              </div>
            )}
          </section>
        )
      })}
    </div>
  )
}

const ChoroplethMap = dynamic(
  () => import('@/components/Map/ChoroplethMap').then((m) => ({ default: m.ChoroplethMap })),
  {
    ssr: false,
    loading: () => (
      <div data-empty-placeholder="true" className="flex-1 min-h-[300px] flex items-center justify-center bg-muted/20 rounded" aria-busy="true">
        <span className="text-muted-foreground text-xs animate-pulse">Loading map…</span>
      </div>
    ),
  },
)

export interface GeoMapProps {
  isReady: boolean; isFetchingAggs: boolean; aggregates: DashboardAggregates | null | undefined
  catalog: DashboardCatalog | undefined; onCountryClick: (countryName: string) => void
}

export function GeoMap({ isReady, isFetchingAggs, aggregates, onCountryClick }: GeoMapProps) {
  const { isFieldActive } = useActiveLogFields()
  const countryMeta = aggregates?.data?.country as { approximate?: boolean; unattributed?: number } | undefined
  const countryApprox = countryMeta?.approximate === true
  const countryApproxTooltip = countryMeta?.unattributed
    ? `Country counts are lower bounds (≥): ${formatCount(countryMeta.unattributed)} rows fell outside the kept summary values.`
    : 'Country counts are lower bounds (≥) from kept summary values.'
  const emptyReason = areCatalogRequirementsMet('dashboard_geo_map', isFieldActive)
    ? 'No country data in this time range.'
    : (GENERATED_WIDGET_PREREQS.dashboard_geo_map.prereq_message ?? 'No country data in this time range.')

  return (
    <div className={cn('border rounded-lg p-4 flex flex-col transition-opacity duration-100', isFetchingAggs && 'opacity-40 pointer-events-none')}>
      <div className="flex items-center justify-between gap-2 mb-4">
        <div className="flex items-center gap-1.5">
          <h3 className="text-sm font-medium text-foreground">Requests by Country</h3>
          {countryApprox && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <span
                    className="inline-flex items-center px-1.5 py-0.5 rounded bg-muted text-muted-foreground text-[10px] font-semibold cursor-help"
                    tabIndex={0}
                    role="note"
                    aria-label={countryApproxTooltip}
                  />
                }
              >
                ≥
              </TooltipTrigger>
              <TooltipContent className="max-w-[260px]">
                <p className="text-[10px]">{countryApproxTooltip}</p>
              </TooltipContent>
            </Tooltip>
          )}
        </div>
        <CardHelpButton title="Requests by Country" label="Requests by Country help">
          <RequestsByCountryHelp />
        </CardHelpButton>
      </div>
      {(!isReady || !aggregates) || (isFetchingAggs && (!aggregates?.map_data || aggregates.map_data.length === 0)) ? (
        <div data-empty-placeholder="true" className="flex-1 min-h-[300px] flex items-center justify-center bg-muted/20 rounded-md">
          <span className="text-muted-foreground text-sm animate-pulse">{!isReady ? 'Initializing...' : 'Mapping traffic...'}</span>
        </div>
      ) : !aggregates?.map_data || aggregates.map_data.length === 0 ? (
        <div data-empty-placeholder="true" className="flex-1 min-h-[300px] flex items-center justify-center bg-muted/10 border border-dashed rounded-md">
          <div className="flex flex-col items-center text-foreground text-center px-4">
            <span className="text-sm font-medium mb-1">No data available</span>
            <span className="text-[10px] text-muted-foreground">{emptyReason}</span>
          </div>
        </div>
      ) : (
        <ChoroplethMap data={aggregates?.map_data || []} className="flex-1 min-h-[300px]" onCountryClick={onCountryClick} />
      )}
    </div>
  )
}

export interface DashboardHeaderProps {
  visibleCardsCount: number; allCards: Array<{ id: string; label: string; inActiveFormat?: boolean }>
  visibleCards: Set<string>; onToggleCard: (id: string) => void; onShowAll: () => void; onResetCards: () => void
}

export function DashboardHeader({
  visibleCardsCount, allCards, visibleCards, onToggleCard, onShowAll, onResetCards,
}: DashboardHeaderProps) {
  return (
    <Popover>
      <PopoverTrigger
        aria-label={`Cards ${visibleCardsCount}, toggle visible dashboard cards`}
        render={
          <Button variant="outline" size="sm" className="h-9 gap-1.5">
            <span className="flex items-center gap-1.5">
              <LayoutDashboard className="h-4 w-4" />
              <span className="hidden sm:inline text-xs">Cards</span>{' '}
              <Badge variant="secondary" className="h-4 text-[10px] px-1.5">{visibleCardsCount}</Badge>
            </span>
          </Button>
        }
      />
      <PopoverContent align="end" className="max-h-(--available-height) w-72 overflow-y-auto p-3">
        <p className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3">Visible cards</p>
        <div className="grid grid-cols-2 gap-x-4 gap-y-2">
          {allCards.map(card => (
            <div key={card.id} className="flex items-center gap-2">
              <Checkbox id={`card-${card.id}`} checked={visibleCards.has(card.id)} onCheckedChange={() => React.startTransition(() => onToggleCard(card.id))} />
              <Label htmlFor={`card-${card.id}`} className="text-xs cursor-pointer leading-tight inline-flex items-center gap-1 wrap-anywhere">
                {CATEGORIZED_CARD_IDS.has(card.id) ? card.label : customFieldPickerLabel(card.id, card.label)}
                {card.inActiveFormat === false && (
                  <Tooltip>
                    <TooltipTrigger render={<span className="inline-flex items-center rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring" tabIndex={0} role="button" aria-label="Not in active log format" />}>
                      <EyeOff className="h-3 w-3 text-muted-foreground/70" />
                    </TooltipTrigger>
                    <TooltipContent><p className="text-[10px]">Not in active log format.</p></TooltipContent>
                  </Tooltip>
                )}
              </Label>
            </div>
          ))}
        </div>
        <div className="flex gap-2 mt-4 pt-3 border-t">
          <Button variant="ghost" size="sm" className="text-xs h-7 flex-1" onClick={() => React.startTransition(() => onShowAll())}>Show all</Button>
          <Button variant="ghost" size="sm" className="text-xs h-7 flex-1" onClick={() => React.startTransition(() => onResetCards())}>Reset</Button>
        </div>
      </PopoverContent>
    </Popover>
  )
}
