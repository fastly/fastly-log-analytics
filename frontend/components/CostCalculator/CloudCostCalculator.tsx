'use client'

import { useMemo, useState } from 'react'
import { useRouter } from 'next/navigation'
import { flexRender, useTable } from '@tanstack/react-table'
import { basicTableFeatures, type BasicColumnDef } from '@/lib/table'
import { buildServiceHref, formatBytes, formatCount, formatUSD } from '@/lib/utils'
import { useServiceStore } from '@/stores/filterStore'
import { Button } from '@/components/ui/button'
import { Switch } from '@/components/ui/switch'
import { Table, TableBody, TableCell, TableRow } from '@/components/ui/table'
import {
  DEFAULT_INPUTS,
  DEFAULT_UNITS,
  LIST_PRICE_RATES,
  estimateMonthly,
  type EstimateInputs,
  type EstimateRates,
} from '@/lib/cloud-engine/usage/estimate'
import type { MeasuredEstimate } from '@/lib/cloud-engine/usage/estimatePrefill'
import { BillingZoneSelector, MinimumChargeNotice } from './BillingNoticeComponents'
import {
  BILLING_ZONE_RATES,
  type BillingZone,
  NumInput,
  ReadOnlyValue,
  ResultRow,
  Row,
  fmtN,
} from './CostCalculator'

export function applyWhatIfs(base: EstimateInputs, edits: Partial<EstimateInputs>, lineBytes?: number): EstimateInputs {
  const inputs = { ...base, ...edits }
  if (edits.requestsPerDay != null && !('edgeRequestsPerDay' in edits) && base.requestsPerDay > 0) {
    inputs.edgeRequestsPerDay = base.edgeRequestsPerDay * (edits.requestsPerDay / base.requestsPerDay)
  }
  if (
    !('filesPerPeriod' in edits) &&
    ('requestsPerDay' in edits || 'edgeRequestsPerDay' in edits || 'edgeOnly' in edits)
  ) {
    const effectiveReqs = inputs.edgeOnly ? inputs.edgeRequestsPerDay : inputs.requestsPerDay
    if (effectiveReqs > 0) {
      inputs.filesPerPeriod = Math.max(1, Math.min(DEFAULT_INPUTS.filesPerPeriod, Math.ceil(effectiveReqs / 8000)))
    }
  }
  const baseLineBytes = base.gzBytesPerLine * base.rawBytesPerGzByte
  if (lineBytes != null && baseLineBytes > 0) {
    const scale = lineBytes / baseLineBytes
    inputs.gzBytesPerLine = base.gzBytesPerLine * scale
    inputs.parquetBytesPerRow = base.parquetBytesPerRow * scale
  }
  return inputs
}

const CLOUD_RATE_ROWS: Array<{
  key: keyof EstimateRates
  label: string
  /** Converts stored rate into Fastly's published pricing unit (e.g. KV Class A: $/1M → $/100k). */
  displayScale?: number
}> = [
  { key: 'cdn_request_rate_per_10k', label: 'CDN requests ($/10,000 reqs)' },
  { key: 'compute_request_rate_per_million', label: 'Compute requests ($/1M reqs)' },
  { key: 'compute_vcpu_rate_per_million_ms', label: 'Compute vCPU ($/1M vCPU ms)' },
  { key: 'compute_vcpu_free_ms_per_request', label: 'Included vCPU (ms/request)' },
  { key: 'compute_vcpu_excess_rate_per_second', label: 'Excess vCPU ($/second)' },
  { key: 'compute_vcpu_rounding_ms', label: 'vCPU billing increment (ms)' },
  { key: 'kv_class_a_rate_per_million', label: 'KV Store Class A ($/100,000 ops)', displayScale: 0.1 },
  { key: 'kv_class_b_rate_per_million', label: 'KV Store Class B ($/1M ops)' },
  { key: 'secret_rate_per_month', label: 'Secret Store ($/secret/month)' },
]

function formatScaledRate(value: number, scale?: number): number {
  if (!scale || scale === 1) return value
  return Number((value * scale).toPrecision(12))
}

const CLOUD_OPS_SECTIONS = [
  {
    title: 'Class A (writes & lists)',
    cls: 'py-1 font-semibold text-blue-600 dark:text-blue-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Fastly writes each log file', '1 op/file'],
      ['Parquet window & summary bundle writes', 'per file + hour/day'],
      ['Hourly compaction & cleanup deletes', 'per batch'],
      ['DR state mirror (meta/cloud_dr_state.json)', 'on config update'],
    ],
  },
  {
    title: 'Class B (reads)',
    cls: 'py-1 mt-2 font-semibold text-amber-600 dark:text-amber-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Worker reads each .zst during ingest', '1 op/file'],
      ['Summary bundle rollup & compaction reads', 'per window'],
    ],
  },
  {
    title: 'Egress (Transfer Out)',
    cls: 'py-1 mt-2 font-semibold text-orange-600 dark:text-orange-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Raw .zst logs read through front CDN', 'compressed log volume'],
      ['Browser Parquet/summary fetches & clock probes', 'steady-state baseline'],
    ],
  },
  {
    title: 'Compute, KV & Secrets',
    cls: 'py-1 mt-2 font-semibold text-purple-600 dark:text-purple-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Ingest workers, cron ticks & UI API', 'Compute reqs + vCPU'],
      ['Catalog, index & cron state', 'KV Class A/B'],
      ['Configured credentials', 'Secret Store / month'],
    ],
  },
] as const

type OpsSectionFlatRow =
  | { kind: 'header'; key: string; title: string; cls: string }
  | { kind: 'row'; key: string; label: string; value: string; rowCls: string; valCls: string }

function CloudOpsSectionsTable() {
  const data = useMemo<OpsSectionFlatRow[]>(() => {
    const out: OpsSectionFlatRow[] = []
    for (const sec of CLOUD_OPS_SECTIONS) {
      out.push({ kind: 'header', key: `hdr-${sec.title}`, title: sec.title, cls: sec.cls })
      for (const [l, r] of sec.rows) {
        out.push({ kind: 'row', key: `${sec.title}-${l}`, label: l, value: r, rowCls: sec.rowCls, valCls: sec.valCls })
      }
    }
    return out
  }, [])
  const columns = useMemo<BasicColumnDef<OpsSectionFlatRow>[]>(
    () => [
      { id: 'label', cell: ({ row }) => (row.original.kind === 'header' ? row.original.title : row.original.label) },
      { id: 'value', cell: ({ row }) => (row.original.kind === 'row' ? row.original.value : null) },
    ],
    [],
  )
  const table = useTable({ features: basicTableFeatures, data, columns })
  return (
    <Table scrollFocusable className="w-full text-xs text-muted-foreground">
      <TableBody>
        {table.getRowModel().rows.map((row) => {
          const item = row.original
          if (item.kind === 'header') {
            return (
              <TableRow key={item.key}>
                <TableCell colSpan={2} className={item.cls}>{item.title}</TableCell>
              </TableRow>
            )
          }
          const cells = row.getVisibleCells()
          return (
            <TableRow key={item.key}>
              <TableCell className={item.rowCls}>{flexRender(cells[0].column.columnDef.cell, cells[0].getContext())}</TableCell>
              <TableCell className={item.valCls}>{flexRender(cells[1].column.columnDef.cell, cells[1].getContext())}</TableCell>
            </TableRow>
          )
        })}
      </TableBody>
    </Table>
  )
}

function zoneForRate(rate: number): BillingZone {
  if (Math.abs(rate - BILLING_ZONE_RATES.MBZ100) < 0.001) return 'MBZ100'
  if (Math.abs(rate - BILLING_ZONE_RATES.Global) < 0.001) return 'Global'
  return 'MBZ200'
}

export function CloudCostCalculator({ prefillData, prefillNote, rates: configuredRates, estimatedBytesPerLine }: {
  prefillData?: Partial<MeasuredEstimate>
  prefillNote?: string
  rates?: Partial<Record<keyof EstimateRates, number | null>>
  estimatedBytesPerLine?: number | null
}) {
  const router = useRouter()
  const activeServiceId = useServiceStore((st) => st.activeServiceId)
  const [edits, setEdits] = useState<Partial<EstimateInputs>>({})
  const [lineBytes, setLineBytes] = useState<number | undefined>(undefined)
  const [selectedZone, setSelectedZone] = useState<BillingZone | null>(null)

  const base: EstimateInputs = { ...DEFAULT_INPUTS }
  if (estimatedBytesPerLine != null && estimatedBytesPerLine > 0) {
    const defaultLineBytes = DEFAULT_INPUTS.gzBytesPerLine * DEFAULT_INPUTS.rawBytesPerGzByte
    if (defaultLineBytes > 0) {
      const scale = estimatedBytesPerLine / defaultLineBytes
      base.gzBytesPerLine = DEFAULT_INPUTS.gzBytesPerLine * scale
      base.parquetBytesPerRow = DEFAULT_INPUTS.parquetBytesPerRow * scale
    }
  }
  const prefillInputs = prefillData?.inputs
  if (prefillInputs) {
    if (prefillInputs.requestsPerDay !== undefined) base.requestsPerDay = prefillInputs.requestsPerDay
    if (prefillInputs.edgeRequestsPerDay !== undefined) base.edgeRequestsPerDay = prefillInputs.edgeRequestsPerDay
    else if (prefillInputs.requestsPerDay !== undefined && DEFAULT_INPUTS.requestsPerDay > 0) {
      base.edgeRequestsPerDay =
        DEFAULT_INPUTS.edgeRequestsPerDay *
        (prefillInputs.requestsPerDay / DEFAULT_INPUTS.requestsPerDay)
    }
    if (prefillInputs.samplePct !== undefined) base.samplePct = prefillInputs.samplePct
    if (prefillInputs.logPeriodS !== undefined) base.logPeriodS = prefillInputs.logPeriodS
    if (prefillInputs.edgeOnly !== undefined) base.edgeOnly = prefillInputs.edgeOnly
    if (prefillInputs.deleteAfter !== undefined) base.deleteAfter = prefillInputs.deleteAfter
    if (prefillInputs.retentionDays !== undefined) base.retentionDays = prefillInputs.retentionDays
    if (prefillInputs.minBilledDays !== undefined) base.minBilledDays = prefillInputs.minBilledDays
    if (prefillInputs.rumLogPeriodS !== undefined) base.rumLogPeriodS = prefillInputs.rumLogPeriodS
    if (prefillInputs.rumSamplePct !== undefined) base.rumSamplePct = prefillInputs.rumSamplePct
    if (prefillInputs.rumRetentionDays !== undefined) base.rumRetentionDays = prefillInputs.rumRetentionDays
    if (prefillInputs.scorerSharePct != null) base.scorerSharePct = prefillInputs.scorerSharePct
    if (prefillData?.rumEnabled && prefillInputs.rumPageviewsPerDay !== undefined) {
      base.rumPageviewsPerDay = prefillInputs.rumPageviewsPerDay
    }
    if (prefillData?.measuredInputs?.filesPerPeriod && prefillInputs.filesPerPeriod !== undefined) {
      base.filesPerPeriod = prefillInputs.filesPerPeriod
    } else if (prefillInputs.requestsPerDay !== undefined || prefillInputs.edgeRequestsPerDay !== undefined) {
      const effectiveReqs = base.edgeOnly ? base.edgeRequestsPerDay : base.requestsPerDay
      if (effectiveReqs > 0) {
        base.filesPerPeriod = Math.max(1, Math.min(DEFAULT_INPUTS.filesPerPeriod, Math.ceil(effectiveReqs / 8000)))
      }
    }
  }

  const inputs = applyWhatIfs(base, edits, lineBytes)
  const rates = { ...LIST_PRICE_RATES }
  for (const key of Object.keys(rates) as (keyof EstimateRates)[]) {
    const value = prefillData?.rates?.[key] ?? configuredRates?.[key]
    if (value != null) rates[key] = value
  }
  const activeZone = selectedZone ?? zoneForRate(rates.cdn_egress_rate_per_gb)
  if (selectedZone) {
    rates.cdn_egress_rate_per_gb = BILLING_ZONE_RATES[selectedZone]
  }

  // Install costs stay canonical, but the scorer's per-request figures follow its measured traffic.
  const prefillUnits = prefillData?.units
  const units = {
    ...DEFAULT_UNITS,
    ...(prefillUnits?.scorerVcpuMsPerRequest != null && { scorerVcpuMsPerRequest: prefillUnits.scorerVcpuMsPerRequest }),
    ...(prefillUnits?.scorerBandwidthBytesPerRequest != null && { scorerBandwidthBytesPerRequest: prefillUnits.scorerBandwidthBytesPerRequest }),
    ...(prefillUnits?.scorerKvBPerRequest != null && { scorerKvBPerRequest: prefillUnits.scorerKvBPerRequest }),
    ...(prefillUnits?.scorerKvAPerDay != null && { scorerKvAPerDay: prefillUnits.scorerKvAPerDay }),
  }
  const result = estimateMonthly(inputs, units, rates, prefillData?.compaction, {
    relay: prefillData?.relay ?? 0,
  })
  const set = (key: keyof EstimateInputs) => (value: number | boolean) =>
    setEdits((current) => ({ ...current, [key]: value }))

  const lineBytesUncompressed = Math.round(inputs.gzBytesPerLine * inputs.rawBytesPerGzByte)
  const lineBytesCompressed = Math.max(1, Math.round(inputs.gzBytesPerLine))
  const objectsPerDay = result.filesPerDay + result.summaries.windowFilesPerDay + 25
  const objectsBilled = objectsPerDay * inputs.minBilledDays
  const rateBPer1k = rates.class_b_rate_per_10k / 10

  const bannerText = prefillNote ?? (prefillData?.measuredInputs?.requestsPerDay
    ? `Pre-filled with this service's live request volume (${formatCount(Math.round(base.requestsPerDay))} reqs/day) and logging configuration; all storage, egress, and platform projections use the canonical Cloud model.`
    : undefined)

  return (
    <div className="space-y-6">
      {bannerText && (
        <div className="text-xs text-emerald-700 dark:text-emerald-400 bg-emerald-50 dark:bg-emerald-950/30 border border-emerald-200 dark:border-emerald-800 rounded-md px-3 py-2">
          {bannerText}
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-8">
        <div className="space-y-6">
          <section>
            <h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3">Your Traffic &amp; Config</h3>
            <div className="space-y-0">
              <Row label="Total requests per day" tooltip="Total requests your Fastly service handles per day (including both Edge and Shield).">
                <NumInput aria-label="Total requests per day" value={inputs.requestsPerDay} onChange={set('requestsPerDay')} wide />
              </Row>
              <Row label="Log sample rate (%)" tooltip="Percentage of requests logged. 100 = all requests, 1 = 1% of requests.">
                <NumInput aria-label="Log sample rate (%)" value={inputs.samplePct} onChange={set('samplePct')} min={1} max={100} />
              </Row>
              {prefillData?.rumEnabled && (
                <Row label="RUM pageviews per day" tooltip="Estimated Real User Monitoring (RUM) pageviews collected per day.">
                  <NumInput aria-label="RUM pageviews per day" value={inputs.rumPageviewsPerDay} onChange={set('rumPageviewsPerDay')} wide />
                </Row>
              )}
              <Row label="Edge-only logging" tooltip="Only log requests handled by the Edge, omitting Shield requests. Uses the Edge requests per day volume for calculation.">
                <Switch aria-label="Edge-only logging" checked={inputs.edgeOnly} onCheckedChange={set('edgeOnly')} />
              </Row>
              {(inputs.edgeOnly || inputs.scorerSharePct != null) && (
                <Row label="Edge requests per day" tooltip="Total requests handled directly by the Edge (excluding Shield requests). Session scoring scores edge requests.">
                  <NumInput aria-label="Edge requests per day" value={Math.round(inputs.edgeRequestsPerDay)} onChange={set('edgeRequestsPerDay')} wide />
                </Row>
              )}
              {inputs.scorerSharePct != null && (
                <Row
                  label="Edge requests scored (%)"
                  tooltip="Share of edge requests your VCL preflights to the session-scoring Compute service: first-pass edge requests outside its URL exclusion (static assets by default), not DDoS-flagged. Pre-filled from the scorer's Fastly-billed requests when measured."
                >
                  <NumInput
                    aria-label="Edge requests scored (%)"
                    value={Math.round(inputs.scorerSharePct * 10) / 10}
                    onChange={set('scorerSharePct')}
                    min={0}
                    max={100}
                  />
                </Row>
              )}
              <Row label="Log file period (seconds)" tooltip="How often Fastly closes and uploads a log file. Controlled by the Fastly logging configuration.">
                <NumInput aria-label="Log file period (seconds)" value={inputs.logPeriodS} onChange={set('logPeriodS')} min={1} />
              </Row>
              <Row label="Average bytes per log line" tooltip="Average uncompressed bytes per logged request. Compressed in Object Storage (.zst) and Parquet.">
                <NumInput aria-label="Average bytes per log line" value={lineBytesUncompressed} onChange={setLineBytes} min={1} wide />
              </Row>
              <Row label="Data retention (days)" tooltip={`How many days Parquet logs and summary bundles are kept in Object Storage. Deleted objects are still billed for the configured ${inputs.minBilledDays}-day minimum.`}>
                <NumInput aria-label="Data retention (days)" value={inputs.retentionDays} onChange={set('retentionDays')} min={1} />
              </Row>
              <Row label="Auto-delete raw .zst logs after ingest" tooltip={`Delete raw .zst log files after ingest into Parquet. Objects are still billed for the configured ${inputs.minBilledDays}-day minimum, but this prevents redundant long-term storage.`}>
                <Switch aria-label="Auto-delete raw .zst logs after ingest" checked={inputs.deleteAfter} onCheckedChange={set('deleteAfter')} />
              </Row>
              {prefillData?.rumEnabled && (
                <>
                  <Row label="RUM sample rate (%)" tooltip="Percentage of RUM pageviews sampled.">
                    <NumInput aria-label="RUM sample rate (%)" value={inputs.rumSamplePct} onChange={set('rumSamplePct')} min={1} max={100} />
                  </Row>
                  <Row label="RUM retention (days)" tooltip="How many days RUM Parquet artifacts are retained.">
                    <NumInput aria-label="RUM retention (days)" value={inputs.rumRetentionDays} onChange={set('rumRetentionDays')} min={1} />
                  </Row>
                </>
              )}
            </div>

            <MinimumChargeNotice
              minDays={inputs.minBilledDays}
              objectsPerDay={objectsPerDay}
              objectsBilled={objectsBilled}
              activeServiceId={activeServiceId}
              billedDaysLabel={inputs.minBilledDays}
            />
          </section>
        </div>

        <div className="space-y-6">
          <section>
            <div className="flex items-center justify-between mb-3">
              <h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider">Pricing</h3>
              <Button
                variant="link"
                size="sm"
                className="h-7 p-0 text-[10px] uppercase font-bold text-primary"
                onClick={() => router.push(buildServiceHref('/admin', activeServiceId))}
              >
                Edit in Admin
              </Button>
            </div>

            <BillingZoneSelector
              selectedZone={activeZone}
              egressRate={rates.cdn_egress_rate_per_gb}
              onSelectZone={setSelectedZone}
            />

            <div className="space-y-0">
              <Row label="Object Storage Class A ($/1,000 ops)"><ReadOnlyValue value={rates.class_a_rate_per_1k} /></Row>
              <Row label="Object Storage Class B ($/1,000 ops)"><ReadOnlyValue value={rateBPer1k} /></Row>
              <Row label="Object Storage ($/GB/month)"><ReadOnlyValue value={rates.storage_rate_per_gb_month} /></Row>
              <Row label="CDN bandwidth ($/GB)"><ReadOnlyValue value={rates.cdn_egress_rate_per_gb} /></Row>
              {CLOUD_RATE_ROWS.map(({ key, label, displayScale }) => (
                <Row key={key} label={label}><ReadOnlyValue value={formatScaledRate(rates[key], displayScale)} /></Row>
              ))}
            </div>
            <div className="mt-2 text-[11px] text-muted-foreground">
              Rates are global defaults. Update them on the <a href={buildServiceHref('/admin', activeServiceId)} className="underline font-medium hover:text-foreground">admin page</a>.
            </div>
          </section>

          <section>
            <h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3">What generates operations</h3>
            <CloudOpsSectionsTable />
          </section>
        </div>
      </div>

      <div className="bg-muted/30 border rounded-lg p-5">
        <h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-4">Monthly Estimate Breakdown</h3>
        {prefillData?.scorerUnavailable && (
          <p className="mb-3 text-xs text-amber-700 dark:text-amber-400">
            Scorer costs are unavailable and not included in this estimate.
          </p>
        )}
        <div className="space-y-0">
          {result.lines.map((line) => (
            <ResultRow
              key={line.id}
              label={line.label}
              detail={line.detail}
              cost={formatUSD(line.usd)}
              parts={line.parts?.map((part) => ({ label: part.label, cost: formatUSD(part.usd) }))}
            />
          ))}
          {prefillData?.scorerUnavailable && (
            <ResultRow label="Session scorer" cost="Unavailable" />
          )}
          <ResultRow label={prefillData?.scorerUnavailable ? 'Partial Estimated Monthly Cost' : 'Total Estimated Monthly Cost'} cost={formatUSD(result.total)} highlight />
        </div>

        <div className="mt-5 pt-4 border-t border-border/40">
          <h4 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3">Volume Estimates</h4>
          <div className="grid grid-cols-2 gap-x-6 gap-y-1">
            {[
              ['Est. log line size (uncompressed)', `${lineBytesUncompressed} B`],
              ['Est. log line size (.zst compressed)', `${lineBytesCompressed} B`],
              ['Logged requests / month', fmtN(Math.round(result.linesPerDay * 30))],
              ['Raw volume / month (uncompressed)', formatBytes(result.linesPerDay * 30 * lineBytesUncompressed)],
              ['Est. volume / month (.zst compressed)', formatBytes(result.linesPerDay * 30 * inputs.gzBytesPerLine)],
              ['Log files written / month', fmtN(Math.round(result.filesPerDay * 30))],
              ['Window Parquet / summary files / month', fmtN(Math.round(result.summaries.windowFilesPerDay * 30))],
              [`Billed footprint (${inputs.minBilledDays}d min)`, `${fmtN(Math.round(objectsBilled))} objects`],
            ].map(([label, value]) => (
              <div key={label} className="flex justify-between text-xs py-0.5">
                <span className="text-muted-foreground">{label}</span>
                <span className="font-medium tabular-nums">{value}</span>
              </div>
            ))}
          </div>
        </div>
      </div>

      <p className="text-xs text-muted-foreground leading-relaxed">
        * Estimates use this service&apos;s live request volume and logging configuration with the canonical Cloud steady-state model for storage, CDN delivery, Compute, KV, and Secret Store. Storage is billed in GB-hours (1 month = 720 hours) with a {inputs.minBilledDays}-day minimum per object regardless of when it is deleted. Cloud DR state mirroring (<code>meta/cloud_dr_state.json</code>) is event-driven on settings and saved view updates. Account-wide usage, contract terms, unmeasured dashboard activity and other costs may change the bill.
      </p>
      <p className="text-xs text-amber-700 dark:text-amber-400">
        Free allowances are account-wide assumptions, not verified account balances. Other usage and contract terms may change your bill, even when a line shows $0.
      </p>
    </div>
  )
}
