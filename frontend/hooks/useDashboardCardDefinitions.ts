'use client'

import { useState, useCallback, useMemo } from 'react'
import { useBootstrap, useLogFieldsCatalog, useMounted } from '@/hooks/useBootstrap'
import {
  GENERATED_TOP_N_CARD_IDS,
  GENERATED_UI_CARD_CATEGORIES,
  GENERATED_VIRTUAL_FIELD_PREREQS,
} from '@/lib/generated/catalogMeta.generated'
import { isSystemCustomFieldName, NON_LOGGABLE_GROUPS } from '@/lib/apiLogFields'
import { parseFromInput } from '@/lib/utils'
import type { PlotlyRelayoutEvent } from '@/types/api'

export type CardTint = {
  bg: string
  border: string
  dot: string
}

export type CardCategory = {
  id: string
  label: string
  cardIds: string[]
  tint: CardTint
}

export const CARD_CATEGORIES: CardCategory[] = GENERATED_UI_CARD_CATEGORIES

export const CUSTOM_TINT: CardTint = {
  bg: 'bg-slate-50/60 dark:bg-slate-900/30',
  border: 'border-slate-200/60 dark:border-slate-800/50',
  dot: 'bg-slate-400',
}

export const CATEGORIZED_CARD_IDS = new Set(CARD_CATEGORIES.flatMap(c => c.cardIds))

export interface DashboardCard {
  id: string
  label: string
  inActiveFormat: boolean
}

const TOP_N_CARD_IDS = new Set(GENERATED_TOP_N_CARD_IDS)

export function isCapabilityAvailable(
  cap: string | undefined,
  bootstrap: Record<string, unknown> | undefined | null,
): boolean {
  if (!cap) return true
  if (!bootstrap) return cap === 'fastly_bots_available'
  if (cap === 'ngwaf_configured') return bootstrap.ngwaf_configured === true
  if (cap === 'fastly_bots_available') return bootstrap.fastly_bots_available !== false
  return bootstrap[cap] === true
}

export function areVirtualFieldRequirementsMet(
  fieldId: string,
  isFieldActive: (id: string) => boolean,
): boolean {
  const prereq = GENERATED_VIRTUAL_FIELD_PREREQS[fieldId]
  if (!prereq) return isFieldActive(fieldId)
  const reqAll = prereq.required_fields ?? []
  const reqAny = prereq.required_any_fields ?? []
  return reqAll.every(isFieldActive) && (reqAny.length === 0 || reqAny.some(isFieldActive))
}

export function isVirtualOrCatalogFieldActive(
  fieldId: string,
  {
    activeFieldsReady,
    isFieldActive,
    bootstrap,
  }: {
    activeFieldsReady: boolean
    isFieldActive: (id: string) => boolean
    bootstrap: Record<string, unknown> | undefined | null
  },
): boolean {
  const prereq = GENERATED_VIRTUAL_FIELD_PREREQS[fieldId]
  if (!prereq) return isFieldActive(fieldId)
  if (!isCapabilityAvailable(prereq.requires_capability, bootstrap)) return false
  if (!activeFieldsReady) return true
  return areVirtualFieldRequirementsMet(fieldId, isFieldActive)
}

function isDashboardHiddenCustomField(id: string): boolean {
  return isSystemCustomFieldName(id) || id.startsWith('lt_')
}

export function useDashboardCards(): DashboardCard[] {
  const { data: bootstrap } = useBootstrap()
  const { data: catalog } = useLogFieldsCatalog()
  const rawActiveIds = (bootstrap as { active_log_field_ids?: unknown } | undefined)?.active_log_field_ids
  const activeFieldsReady = Array.isArray(rawActiveIds)
  const activeFieldSet = useMemo(
    () => new Set<string>(activeFieldsReady ? (rawActiveIds as string[]) : []),
    [activeFieldsReady, rawActiveIds],
  )
  const isFieldActive = useCallback(
    (id: string) => !activeFieldsReady || activeFieldSet.has(id),
    [activeFieldsReady, activeFieldSet],
  )

  return useMemo(() => {
    if (!catalog?.fields || !bootstrap) return []

    const standardCards: DashboardCard[] = catalog.fields
      .filter(f => {
        if (f.group === 'METRICS' || f.group === 'INTERNAL') {
          return false
        }

        const isCustom = f.is_custom || f.group === 'custom'
        if (isCustom) {
          return !isDashboardHiddenCustomField(f.id) && !!f.show_in_dashboard
        }
        return CATEGORIZED_CARD_IDS.has(f.id) && TOP_N_CARD_IDS.has(f.id)
      })
      .map(f => {
        const prereq = GENERATED_VIRTUAL_FIELD_PREREQS[f.id]
        let inActiveFormat: boolean
        if (prereq) {
          if (!activeFieldsReady || prereq.requires_capability) {
            inActiveFormat = true
          } else {
            const reqAll = prereq.required_fields ?? []
            const reqAny = prereq.required_any_fields ?? []
            inActiveFormat =
              isFieldActive(f.id) ||
              ((reqAll.length > 0 || reqAny.length > 0) &&
                reqAll.every((req) => isFieldActive(req)) &&
                (reqAny.length === 0 || reqAny.some((req) => isFieldActive(req))))
          }
        } else {
          inActiveFormat = !activeFieldsReady || isFieldActive(f.id)
        }
        return {
          id: f.id,
          label: f.label || f.id,
          inActiveFormat,
        }
      })

    const customCards: DashboardCard[] = (bootstrap.custom_dashboard_cards ?? [])
      .filter(c => !isDashboardHiddenCustomField(c.id))
      .map(c => ({
        id: c.id,
        label: c.label,
        inActiveFormat: !activeFieldsReady || isFieldActive(c.id),
      }))

    const seen = new Set<string>()
    return [...standardCards, ...customCards].filter(c => {
      const cap = GENERATED_VIRTUAL_FIELD_PREREQS[c.id]?.requires_capability
      if (!isCapabilityAvailable(cap, bootstrap as unknown as Record<string, unknown>)) return false
      if (NON_LOGGABLE_GROUPS.has(c.id)) return false
      if (seen.has(c.id)) return false
      seen.add(c.id)
      return true
    })
  }, [catalog, bootstrap, activeFieldsReady, isFieldActive])
}

export function usePlotlyRangeZoom(
  timezone: string,
  setRange: (start: string, end: string) => void,
) {
  return useCallback(
    (event: PlotlyRelayoutEvent) => {
      if (event['xaxis.autorange'] === true || event['xaxis.showspikes'] !== undefined) return

      const nested = Array.isArray(event['xaxis.range']) ? event['xaxis.range'] : []
      const bound = (flat: unknown, fallback: unknown): string | number | undefined => {
        const v = flat ?? fallback
        return typeof v === 'string' || typeof v === 'number' ? v : undefined
      }
      const x0 = bound(event['xaxis.range[0]'], nested[0])
      const x1 = bound(event['xaxis.range[1]'], nested[1])

      if (x0 === undefined || x1 === undefined) return

      try {
        const toLocalStr = (val: string | number) => {
          if (typeof val === 'number') {
            const d = new Date(val)
            const pad = (n: number) => n.toString().padStart(2, '0')
            return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
          }
          return val.replace(' ', 'T')
        }
        const parsedStart = parseFromInput(toLocalStr(x0), timezone)
        const parsedEnd = parseFromInput(toLocalStr(x1), timezone)
        if (parsedStart && parsedEnd) {
          setRange(parsedStart, parsedEnd)
        }
      } catch {
      }
    },
    [setRange, timezone],
  )
}

export interface CardVisibilityMigration {
  version: number
  removeIds?: string[]
  addIds?: string[]
}

export function useCardVisibility(
  storageKey: string,
  allIds: string[],
  defaultIds?: string[],
  migration?: CardVisibilityMigration,
) {
  const allIdsStr = JSON.stringify(allIds)
  const defaultIdsStr = JSON.stringify(defaultIds ?? allIds)
  const allVisible = useMemo(() => new Set<string>(JSON.parse(allIdsStr)), [allIdsStr])
  const defaultVisible = useMemo(() => new Set<string>(JSON.parse(defaultIdsStr)), [defaultIdsStr])

  const migrationKey = `${storageKey}_mv`
  const migrationVersion = migration?.version
  const migrationRemoveStr = JSON.stringify(migration?.removeIds ?? [])
  const migrationAddStr = JSON.stringify(migration?.addIds ?? [])

  const load = useCallback((): Set<string> => {
    if (typeof window === 'undefined') return defaultVisible
    try {
      const stored = localStorage.getItem(storageKey)
      if (!stored) return defaultVisible

      const set = new Set<string>(JSON.parse(stored))

      if (migrationVersion !== undefined) {
        const storedVersion = Number(localStorage.getItem(migrationKey) ?? 0)
        if (storedVersion < migrationVersion) {
          const removeIds: string[] = JSON.parse(migrationRemoveStr)
          const addIds: string[] = JSON.parse(migrationAddStr)
          for (const id of removeIds) set.delete(id)
          for (const id of addIds) set.add(id)
          try {
            localStorage.setItem(storageKey, JSON.stringify([...set]))
            localStorage.setItem(migrationKey, String(migrationVersion))
          } catch {}
        }
      }

      return set
    } catch {}
    return defaultVisible
  }, [storageKey, defaultVisible, migrationKey, migrationVersion, migrationRemoveStr, migrationAddStr])

  const mounted = useMounted()
  const [edit, setEdit] = useState<{ source: typeof load; set: Set<string> } | null>(null)
  const stored = useMemo(() => (mounted ? load() : defaultVisible), [mounted, load, defaultVisible])
  const visibleCards = edit && edit.source === load ? edit.set : stored

  const toggleCard = useCallback((id: string) => {
    setEdit(prev => {
      const next = new Set(prev && prev.source === load ? prev.set : stored)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      try { localStorage.setItem(storageKey, JSON.stringify([...next])) } catch {}
      return { source: load, set: next }
    })
  }, [storageKey, load, stored])

  const showAll = useCallback(() => {
    setEdit({ source: load, set: allVisible })
    try { localStorage.setItem(storageKey, JSON.stringify([...allVisible])) } catch {}
  }, [storageKey, allVisible, load])

  const reset = useCallback(() => {
    setEdit({ source: load, set: defaultVisible })
    try { localStorage.setItem(storageKey, JSON.stringify([...defaultVisible])) } catch {}
  }, [storageKey, defaultVisible, load])

  return { visibleCards, toggleCard, showAll, reset, defaultVisible }
}
