'use client'

import * as React from 'react'
import { usePathname } from 'next/navigation'
import { type UseFormRegisterReturn } from 'react-hook-form'
import { Loader2, Search } from 'lucide-react'
import { cn, formatCount, isIpFamilyField } from '@/lib/utils'
import { useDebounce } from '@/hooks/useDashboardCards'
import { useActiveLogFields, useBootstrap, useFieldValues, useLogFieldsCatalog, useMaskIps, useNgwafCapability } from '@/hooks/useBootstrap'
import { areVirtualFieldRequirementsMet, isVirtualOrCatalogFieldActive } from '@/hooks/useDashboardCardDefinitions'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { ScrollArea } from '@/components/ui/scroll-area'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  GENERATED_COMMON_FILTER_FIELD_IDS,
  GENERATED_EXCLUDED_FILTER_PICKER_FIELD_IDS,
  GENERATED_RUM_FILTER_COLUMNS,
  GENERATED_VIRTUAL_FIELD_PREREQS,
} from '@/lib/generated/catalogMeta.generated'
import { customFieldPickerLabel, NON_BUILTIN_LOGGABLE_GROUPS } from '@/lib/apiLogFields'

export const COMMON_FIELD_IDS = GENERATED_COMMON_FILTER_FIELD_IDS
const EXCLUDED_FILTER_PICKER_IDS = new Set<string>(GENERATED_EXCLUDED_FILTER_PICKER_FIELD_IDS)

export const RUM_SUPPORTED_FILTER_COLUMNS = new Set<string>(GENERATED_RUM_FILTER_COLUMNS)

export function isRumSupportedFilterColumn(column: string): boolean {
  return RUM_SUPPORTED_FILTER_COLUMNS.has(column)
}

export function useCommonFilterFields() {
  const pathname = usePathname()
  const isRum = pathname?.startsWith('/rum') ?? false
  const maskIps = useMaskIps()
  const { data: bootstrap } = useBootstrap()
  const { data: catalog } = useLogFieldsCatalog()
  const { ready: activeFieldsReady, isFieldActive, serviceId } = useActiveLogFields()
  const needsNgwaf = (id: string) =>
    GENERATED_VIRTUAL_FIELD_PREREQS[id]?.requires_capability === 'ngwaf_configured' &&
    (!activeFieldsReady || areVirtualFieldRequirementsMet(id, isFieldActive))
  const hasNgwafFilter = COMMON_FIELD_IDS.some(needsNgwaf) || (catalog?.fields ?? []).some(f => needsNgwaf(f.id))
  const ngwafCapability = useNgwafCapability(bootstrap, serviceId, hasNgwafFilter)
  const commonFields = React.useMemo(() => {
    const items: { value: string; label: string; disabled?: boolean }[] = []
    const seen = new Set<string>()
    const addField = (id: string, label: string) => {
      if (
        seen.has(id) ||
        EXCLUDED_FILTER_PICKER_IDS.has(id) ||
        !isVirtualOrCatalogFieldActive(id, {
          activeFieldsReady,
          isFieldActive,
          bootstrap: bootstrap as Record<string, unknown> | undefined,
          ngwafCapability,
        }) ||
        (maskIps && isIpFamilyField(id))
      ) return
      seen.add(id)
      items.push({
        value: id,
        label,
        disabled: isRum && !isRumSupportedFilterColumn(id),
      })
    }
    for (const id of COMMON_FIELD_IDS) {
      addField(id, catalog?.fields?.find((f) => f.id === id)?.label ?? id)
    }
    for (const f of catalog?.fields ?? []) {
      if (!f.id || seen.has(f.id)) continue
      const isCustom = Boolean(f.is_custom || f.group === 'custom')
      if (isCustom) {
        if (f.filterable === false) continue
        addField(f.id, customFieldPickerLabel(f.id, f.label))
      } else if (f.group === 'VIRTUAL') {
        if (f.id in GENERATED_VIRTUAL_FIELD_PREREQS) {
          addField(f.id, f.label || f.id)
        }
      } else if (f.group == null || !NON_BUILTIN_LOGGABLE_GROUPS.has(f.group)) {
        addField(f.id, f.label || f.id)
      }
    }
    return items
  }, [maskIps, catalog, activeFieldsReady, isFieldActive, bootstrap, ngwafCapability, isRum])
  return { maskIps, commonFields, isRum }
}

export interface TokenAutocompleteProps {
  field: string
  value: string
  valueRegister: UseFormRegisterReturn
  commonFields: { value: string; label: string; disabled?: boolean }[]
  onFieldChange: (nextField: string) => void
  onSelectSuggestion: (val: string) => void
}

export function TokenAutocomplete({
  field,
  value,
  valueRegister,
  commonFields,
  onFieldChange,
  onSelectSuggestion,
}: TokenAutocompleteProps) {
  const debouncedValue = useDebounce(value)
  const { data: suggestions, isLoading: isLoadingSuggestions } = useFieldValues({
    field,
    search: debouncedValue,
    limit: 50,
    enabled: debouncedValue.length > 0,
  })

  return (
    <>
      <div className="grid gap-2">
        <Label className="text-[10px] font-bold text-muted-foreground uppercase tracking-widest">
          Field
        </Label>
        <Select value={field} onValueChange={(val) => val && onFieldChange(val)}>
          <SelectTrigger aria-label="Field" className="bg-background shadow-sm h-10 w-full justify-between pr-3">
            <SelectValue placeholder="Select field">
              {(val) => commonFields.find((f) => f.value === val)?.label ?? String(val)}
            </SelectValue>
          </SelectTrigger>
          <SelectContent align="start" className="max-h-[300px]">
            {commonFields.map((f) => (
              <SelectItem
                key={f.value}
                value={f.value}
                disabled={f.disabled}
                className={f.disabled ? 'opacity-50' : undefined}
              >
                {f.label}
                {f.disabled ? ' (not supported on RUM)' : ''}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>

      <div className="grid gap-2">
        <Label className="text-[10px] font-bold text-muted-foreground uppercase tracking-widest">
          Match Value
        </Label>
        <div className="relative group">
          <div className="absolute left-3 top-1/2 -translate-y-1/2 text-muted-foreground pointer-events-none group-focus-within:text-primary transition-colors">
            <Search className="h-3.5 w-3.5" />
          </div>
          <Input
            placeholder={`Type a ${field} value...`}
            {...valueRegister}
            className="bg-background shadow-sm h-10 pl-9"
            autoFocus
            autoComplete="off"
          />
          {isLoadingSuggestions && (
            <div className="absolute right-3 top-1/2 -translate-y-1/2">
              <Loader2 className="h-3.5 w-3.5 animate-spin text-muted-foreground" />
            </div>
          )}
        </div>

        {value.length > 0 && suggestions?.values && suggestions.values.length > 0 && (
          <div className="mt-1 border rounded-md bg-background shadow-lg overflow-hidden animate-in fade-in zoom-in-95 duration-100">
            <ScrollArea
              className={cn('max-h-[160px]', suggestions.values.length > 5 ? 'h-[160px]' : '')}
            >
              <div className="p-1">
                {suggestions.values.slice(0, 10).map((v) => (
                  <button
                    key={String(v.value)}
                    type="button"
                    onClick={() => onSelectSuggestion(String(v.value))}
                    className="w-full flex items-center justify-between px-3 py-2 text-xs hover:bg-muted rounded-sm transition-colors text-left group"
                  >
                    <span className="truncate max-w-[240px] font-medium">
                      {v.value === null ? (
                        <em className="text-muted-foreground">NULL</em>
                      ) : (
                        String(v.label || v.value)
                      )}
                    </span>
                    <span className="text-[10px] text-muted-foreground group-hover:text-foreground tabular-nums">
                      {formatCount(v.count)} hits
                    </span>
                  </button>
                ))}
              </div>
            </ScrollArea>
          </div>
        )}

        <p className="text-[10px] text-muted-foreground mt-1 leading-tight flex items-start gap-1">
          <span className="text-primary font-bold">Pro Tip:</span>
          <span>
            Exact matches by default. Use{' '}
            <code className="bg-background border rounded-sm px-1 font-mono text-[9px]">*</code> for
            wildcards.
          </span>
        </p>
      </div>
    </>
  )
}
