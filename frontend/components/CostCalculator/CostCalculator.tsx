'use client'

import React, { useEffect, useMemo, useReducer } from 'react'
import { useRouter } from 'next/navigation'
import { flexRender, useTable } from '@tanstack/react-table'
import { basicTableFeatures, type BasicColumnDef } from '@/lib/table'
import { cn, buildServiceHref, formatBytes, formatUSD } from "@/lib/utils"
import { SNAPSHOT_INTERVAL_LABELS, SNAPSHOT_INTERVAL_OPTIONS } from '@/lib/serviceDefaults'
import { useServiceStore } from '@/stores/filterStore'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { Table, TableBody, TableCell, TableRow } from '@/components/ui/table'
import { LabelWithInfo } from '@/components/ui/confirm-dialog'
import { BillingZoneSelector, MinimumChargeNotice } from './BillingNoticeComponents'
import {
  type PrefillResponse,
  type BillingZone,
  BILLING_ZONE_RATES,
  BILLING_ZONE_DESCRIPTIONS,
  RAW_LOG_COMPRESSION_RATIO,
  type CalcState,
  type CalcAction,
  DEFAULTS,
  reducer,
  type CalcResults,
  calculate,
  fmtN,
  scorerPrefillFromUsage,
} from './costCalculatorModel'
import type { ComputeUsageResponse } from '@/lib/cloud-engine/usage/computeSeries'

export {
  type PrefillResponse,
  type BillingZone,
  BILLING_ZONE_RATES,
  BILLING_ZONE_DESCRIPTIONS,
  RAW_LOG_COMPRESSION_RATIO,
  type CalcState,
  type CalcAction,
  DEFAULTS,
  reducer,
  type CalcResults,
  calculate,
  fmtN,
}

function hasAccessibleName(el: React.ReactElement): boolean {
  const p = el.props as { 'aria-label'?: unknown; 'aria-labelledby'?: unknown }
  return p['aria-label'] != null || p['aria-labelledby'] != null
}

export function Row({ label, children, muted, tooltip }: { label: string; children: React.ReactNode; muted?: boolean; tooltip?: string }) {
  const labelledChild =
    React.isValidElement(children) && !hasAccessibleName(children)
      ? React.cloneElement(children as React.ReactElement<{ 'aria-label'?: string }>, { 'aria-label': label })
      : children
  return (
    <div className={cn('flex items-center justify-between py-1.5 border-b border-border/40 last:border-0 gap-4', muted && 'opacity-60')}>
      <LabelWithInfo
        label={label}
        info={tooltip}
        className="gap-1.5 text-sm text-muted-foreground flex-1 leading-tight"
        labelClassName="text-sm font-normal leading-tight"
      />
      <div className='flex-shrink-0'>{labelledChild}</div>
    </div>
  )
}

export function NumInput({ id, value, onChange, step, min, max, wide, 'aria-label': ariaLabel }: {
  id?: string; value: number; onChange: (v: number) => void
  step?: number; min?: number; max?: number; wide?: boolean
  'aria-label'?: string
}) {
  return (
    <Input
      id={id}
      aria-label={ariaLabel}
      type='number'
      value={value}
      step={step ?? 1}
      min={min ?? 0}
      max={max}
      onChange={(e) => { const v = parseFloat(e.target.value); if (!isNaN(v)) onChange(v) }}
      className={cn('text-right h-7 text-sm', wide ? 'w-32' : 'w-24')}
    />
  )
}

export function ReadOnlyValue({ value, wide }: { value: string | number; wide?: boolean }) {
  return (
    <div className={cn('text-right h-7 text-sm flex items-center justify-end px-3 rounded-md bg-muted/40 border border-transparent font-mono tabular-nums text-muted-foreground', wide ? 'w-32' : 'w-24')}>
      {value}
    </div>
  )
}

export function ResultRow({ label, detail, cost, highlight, parts }: {
  label: string; detail?: string; cost: string; highlight?: boolean
  /** Component costs listed under the row's total. */
  parts?: Array<{ label: string; cost: string }>
}) {
  return (
    <div data-estimate-line className={cn('py-2 border-b border-border/40 last:border-0', highlight && 'border-t-2 border-border pt-3 mt-2')}>
      <div className='flex items-center justify-between'>
        <div>
          <div className={cn('text-sm font-medium', highlight && 'text-base')}>{label}</div>
          {detail && <div className='text-xs text-muted-foreground mt-0.5'>{detail}</div>}
        </div>
        <div className={cn('font-bold tabular-nums', highlight ? 'text-xl text-emerald-500' : 'text-sm')}>{cost}</div>
      </div>
      {parts && parts.length > 0 && (
        <ul className='mt-1 space-y-0.5 pl-3'>
          {parts.map((part) => (
            <li key={part.label} className='flex items-center justify-between text-xs text-muted-foreground'>
              <span>{part.label}</span>
              <span className='tabular-nums'>{part.cost}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

interface InputsProps {
  s: CalcState
  r: CalcResults
  set: (key: keyof CalcState) => (value: number | boolean) => void
}

export function Inputs({ s, r, set }: InputsProps) {
  const activeServiceId = useServiceStore((st) => st.activeServiceId)
  return (
    <section>
      <h3 className='text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3'>Your Traffic &amp; Config</h3>
      <div className='space-y-0'>
        <Row label='Total requests per day' tooltip="Total requests your Fastly service handles per day (including both Edge and Shield). Changing this also scales Edge requests until you edit Edge requests separately.">
          <NumInput value={s.reqDay} onChange={set('reqDay')} wide />
        </Row>
        <Row label='Log sample rate (%)' tooltip="Percentage of requests logged. 100 = all requests, 1 = 1% of requests.">
          <NumInput value={s.sampleRate} onChange={set('sampleRate')} min={1} max={100} />
        </Row>
        <Row label='Estimated RUM Beacons / day' tooltip="Estimated RUM metric events collected by Real User Monitoring (RUM) scripts on client browsers. Client browsers batch vitals and errors into a single beacon per pageview, written as ZSTD-compressed (.zst) RUM log files.">
          <NumInput value={s.rumBeaconsDay} onChange={set('rumBeaconsDay')} wide />
        </Row>
        <Row label='Edge-only logging' tooltip="Only log requests handled by the Edge, omitting Shield requests. This uses the 'Edge requests per day' volume for calculation.">
          <Switch aria-label="Edge-only logging" checked={s.edgeOnly} onCheckedChange={set('edgeOnly')} />
        </Row>
        {(s.edgeOnly || s.scoringEnabled) && (
          <Row label='Edge requests per day' tooltip="Total requests handled directly by the Edge (excluding Shield requests). If 'Edge only logging' is enabled, this lower volume is used to calculate costs. Session scoring scores edge requests.">
            <NumInput value={s.edgeReqDay} onChange={set('edgeReqDay')} wide />
          </Row>
        )}
        {s.scoringEnabled && (
          <Row
            label='Edge requests scored (%)'
            tooltip={`Share of edge requests your VCL preflights to the session-scoring Compute service: first-pass edge requests not matched by the scorer's URL exclusion (static assets by default) and not DDoS-flagged. ${
              s.scorerMeasured ? `Pre-filled from the scorer's ${s.scorerMeasured === 'fastly' ? 'Fastly-billed' : 'logged'} requests over the selected period.` : 'Not measured yet; assumes every edge request.'
            }`}
          >
            <NumInput value={Math.round(s.scorerSharePct * 10) / 10} onChange={set('scorerSharePct')} min={0} max={100} />
          </Row>
        )}
        <Row label='Log file period (seconds)' tooltip="How often Fastly closes and uploads a log file. Controlled by the Fastly logging configuration.">
          <NumInput value={s.logPeriod} onChange={set('logPeriod')} min={1} />
        </Row>
        <Row
          label='Cloud snapshot interval'
          tooltip="How often High-Scale flushes consolidated FOS Parquet archives and meta/dr_state.json DR state snapshots. Raw logs remain in FOS until archived plus a 15-minute grace period for zero data loss."
        >
          <div className='inline-flex items-center gap-0.5 p-0.5 bg-muted/80 rounded-md' role='group' aria-label='Cloud snapshot interval'>
            {SNAPSHOT_INTERVAL_OPTIONS.map((mins) => {
              const selected = s.snapshotIntervalMinutes === mins
              return (
                <button
                  key={mins}
                  type='button'
                  aria-pressed={selected}
                  onClick={() => set('snapshotIntervalMinutes')(mins)}
                  className={cn(
                    'px-2 py-1 text-xs font-medium rounded transition-all',
                    selected
                      ? 'bg-background text-foreground shadow-sm font-semibold'
                      : 'text-muted-foreground hover:text-foreground hover:bg-background/50',
                  )}
                >
                  {SNAPSHOT_INTERVAL_LABELS[mins]}
                </button>
              )
            })}
          </div>
        </Row>
        <Row label='Raw objects per archive batch' tooltip="Upper bound of source objects per consolidated archive flush (HIGH_SCALE_SNAPSHOT_MAX_OBJECTS, default 500). Quiet services flush once per snapshot interval. Each flush costs 3 writes (Parquet artifact, manifest, commit marker) and 3 verification reads.">
          <NumInput value={s.archiveBatchObjects} onChange={set('archiveBatchObjects')} min={1} max={2000} />
        </Row>
        <Row label='Average bytes per log line' tooltip="The average uncompressed bytes per request based on your selected fields. Compressed ~5× with ZSTD (.zst) in Object Storage and ~4× in Parquet.">
          <NumInput value={s.bytesPerLine} onChange={set('bytesPerLine')} min={1} />
        </Row>
        <Row label='Manual log checks per day' tooltip="Each click of 'Refresh' on the Ingestion tab performs 1 Class A list operation against FOS.">
          <NumInput value={s.logsChecksPerDay} onChange={set('logsChecksPerDay')} />
        </Row>
        <Row label='CDN fronting FOS reads' tooltip="Use a Fastly CDN service to cache reads from Fastly Object Storage, reducing Class B operations.">
          <Switch aria-label="CDN fronting FOS reads" checked={s.cdnEnabled} onCheckedChange={set('cdnEnabled')} />
        </Row>
        <Row label='Data retention (days)' tooltip={`The service's data retention. ClickHouse rows and FOS archive Parquet artifacts are deleted after this many days (archive a day later). A retention of 0 keeps data forever and is modelled as a year here. Deleted objects are still billed for the configured ${s.minDays}-day minimum.`}>
          <NumInput value={s.retentionDays} onChange={set('retentionDays')} min={1} />
        </Row>
        <Row label='RUM retention (days)' tooltip="The service's RUM retention, which can differ from the request retention. It sizes RUM storage and the RUM archive artifacts.">
          <NumInput value={s.rumRetentionDays} onChange={set('rumRetentionDays')} min={1} />
        </Row>
        <Row label='Auto-delete raw .zst logs after ingest' tooltip={`Delete raw .zst log files after their consolidated archive checkpoint commits plus a 15-minute grace window (steady-state window = snapshot interval + 15m). Objects are still billed for the configured ${s.minDays}-day minimum, but this prevents redundant long-term storage.`}>
          <Switch aria-label="Auto-delete raw .zst logs after ingest" checked={s.deleteLogs} onCheckedChange={set('deleteLogs')} />
        </Row>
      </div>

      <MinimumChargeNotice
        minDays={s.minDays}
        objectsPerDay={r.objectsPerDay}
        objectsBilled={r.objectsBilled}
        activeServiceId={activeServiceId}
        billedDaysLabel={s.minDays}
      />
    </section>
  )
}

interface PricingProps {
  s: CalcState
  setZone?: (zone: BillingZone) => void
}

const OPS_SECTIONS = [
  {
    title: 'Class A (writes & lists)',
    cls: 'py-1 font-semibold text-blue-600 dark:text-blue-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Fastly writes each log file', '1 op/file'],
      ['Archive batch publish (Parquet + manifest + marker)', '3 ops/batch'],
      ['List during sync (per 1,000 objects)', '1 op/page'],
      ['Manual log checks (LIST)', '1 op/check'],
      ['DR state snapshot (meta/dr_state.json)', '1 op/snapshot'],
    ],
  },
  {
    title: 'Class B (reads)',
    cls: 'py-1 mt-2 font-semibold text-amber-600 dark:text-amber-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Read each .zst during ingest', '1 op/file'],
      ['Archive publish verification reads', '5 ops/batch'],
    ],
  },
  {
    title: 'Egress (Transfer Out)',
    cls: 'py-1 mt-2 font-semibold text-orange-600 dark:text-orange-400',
    rowCls: 'pl-3 py-0.5',
    valCls: 'text-right',
    rows: [
      ['Raw .zst logs read via the CDN during ingest', 'compressed log volume'],
    ],
  },
] as const

type OpsSectionFlatRow =
  | { kind: 'header'; key: string; title: string; cls: string }
  | { kind: 'row'; key: string; label: string; value: string; rowCls: string; valCls: string }

function OpsSectionsTable() {
  const data = useMemo<OpsSectionFlatRow[]>(() => {
    const out: OpsSectionFlatRow[] = []
    for (const sec of OPS_SECTIONS) {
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
    <Table scrollFocusable className='w-full text-xs text-muted-foreground'>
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

export function Pricing({ s, setZone }: PricingProps) {
  const router = useRouter()
  const activeServiceId = useServiceStore((st) => st.activeServiceId)
  return (
    <>
      <section>
        <div className="flex items-center justify-between mb-3">
          <h3 className='text-xs font-semibold text-muted-foreground uppercase tracking-wider'>Pricing</h3>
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
          selectedZone={s.billingZone || 'MBZ200'}
          egressRate={s.rateEgress}
          onSelectZone={(zone) => setZone?.(zone)}
        />

        <div className='space-y-0'>
          <Row label='Object Storage Class A ($/1,000 ops)'><ReadOnlyValue value={s.rateA} /></Row>
          <Row label='Object Storage Class B ($/1,000 ops)'><ReadOnlyValue value={s.rateB} /></Row>
          <Row label='Object Storage ($/GB/month)'><ReadOnlyValue value={s.rateStorage} /></Row>
          <Row label='CDN bandwidth ($/GB)'><ReadOnlyValue value={s.rateEgress} /></Row>
          <Row label='CDN requests ($/10,000 reqs)'><ReadOnlyValue value={s.rateCdnRequests} /></Row>
        </div>
        <div className='mt-2 text-[11px] text-muted-foreground'>
          Rates are global defaults. Update them on the <a href={buildServiceHref('/admin', activeServiceId)} className='underline font-medium hover:text-foreground'>admin page</a>.
        </div>
      </section>

      <section>
        <h3 className='text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3'>What generates operations</h3>
        <OpsSectionsTable />
      </section>
    </>
  )
}

interface ResultsProps {
  s: CalcState
  r: CalcResults
}

export function Results({ s, r }: ResultsProps) {
  const storageTierDetail = r.storageTiers
    .map((tier) => `${tier.label}: ${Math.max(0.001, tier.gbMonths).toFixed(3)} GB-mo${tier.flagged ? '*' : ''}`)
    .join(' · ')
  const objectStorageTotal = r.costStorage + r.costA + r.costB
  return (
    <div className='bg-muted/30 border rounded-lg p-5'>
      <h3 className='text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-4'>Monthly Estimate Breakdown</h3>
      <div className='space-y-0'>
        <ResultRow
          label='Object Storage'
          detail={`${storageTierDetail} · A ${fmtN(Math.round(r.classAPerMonth))} @ $${s.rateA}/1k · B ${fmtN(Math.round(r.classBPerMonth))} @ $${s.rateB}/1k`}
          cost={formatUSD(objectStorageTotal)}
          parts={[
            { label: 'Storage', cost: formatUSD(r.costStorage) },
            { label: 'Class A', cost: formatUSD(r.costA) },
            { label: 'Class B', cost: formatUSD(r.costB) },
          ]}
        />
        <ResultRow
          label='CDN delivery'
          detail={`${r.cdnEgressGB.toFixed(3)} GB egress · ${fmtN(Math.round(r.cdnRequestsPerMonth))} raw-file reads`}
          cost={formatUSD(r.costEgress + r.costCdnRequests)}
          parts={[
            { label: 'Egress', cost: formatUSD(r.costEgress) },
            { label: 'Requests', cost: formatUSD(r.costCdnRequests) },
          ]}
        />
        {s.scoringEnabled && (
          <>
            <ResultRow
              label='Compute (session scorer)'
              detail={`${fmtN(Math.round(r.scorerRequestsPerMonth))} scored reqs @ $${s.rateComputeReqPerM}/1M · ${
                s.scorerMeasured === 'fastly' ? `${s.scorerVcpuMsPerReq.toFixed(2)} vCPU ms/req (measured)` : 'vCPU not measured'
              }`}
              cost={formatUSD(r.costScorerCompute)}
              parts={[
                { label: 'Requests', cost: formatUSD(r.costScorerRequests) },
                { label: 'vCPU', cost: formatUSD(r.costScorerVcpu) },
              ]}
            />
            <ResultRow
              label='KV Store (session scorer)'
              detail={
                s.scorerMeasured === 'fastly'
                  ? `B ${fmtN(Math.round(r.scorerKvBPerMonth))} matrix reads @ $${s.rateKvBPerM}/1M · A ${fmtN(Math.round(s.scorerKvAPerMonth))} @ $${s.rateKvAPerM}/1M`
                  : 'KV operations need Fastly stats; not included'
              }
              cost={formatUSD(r.costScorerKv)}
            />
          </>
        )}
        {s.rumBeaconsDay > 0 && (
          <ResultRow
            label='Real User Monitoring (RUM) Cost Portion'
            detail={`${fmtN(Math.round(r.rumBeaconsMonth))} beacons · ${r.rumArchiveGBMonths.toFixed(3)} GB-month RUM archive (included in Object Storage above)`}
            cost={formatUSD(r.costRum)}
          />
        )}
        <ResultRow
          label='Total Estimated Monthly Cost'
          cost={formatUSD(r.totalCost)}
          highlight
        />
      </div>

      <div className='mt-5 pt-4 border-t border-border/40'>
        <h4 className='text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3'>Volume Estimates</h4>
        <div className='grid grid-cols-2 gap-x-6 gap-y-1'>
          {[
            ['Est. log line size (uncompressed)', s.bytesPerLine + ' B'],
            ['Est. log line size (.zst compressed)', Math.max(1, Math.round(s.bytesPerLine / RAW_LOG_COMPRESSION_RATIO)) + ' B'],
            ['Logged requests / month', fmtN(Math.round(r.reqDayEffective * 30))],
            ['Raw volume / month (uncompressed)', formatBytes(r.totalBytesPerMonth)],
            ['Est. volume / month (.zst compressed)', formatBytes(r.totalGzBytesPerMonth)],
            ['Log files written / month', fmtN(Math.round(r.logFilesPerMonth))],
            ['Archive Parquet batches pushed to FOS / month', fmtN(Math.round(r.parquetFilesPerMonth))],
            ['DR state snapshots / month', fmtN(Math.round(r.drStateSnapshotsPerMonth))],
            [`Billed footprint (${s.minDays}d min)`, fmtN(Math.round(r.objectsBilled)) + ' objects'],
            ['Syncs / month', fmtN(Math.round(r.syncsPerMonth))],
            ...(s.rumBeaconsDay > 0 ? [
              ['RUM beacons / month', fmtN(Math.round(r.rumBeaconsMonth))],
              ['RUM archive footprint / month', r.rumArchiveGBMonths.toFixed(3) + ' GB-mo'],
            ] : []),
          ].map(([label, value]) => (
            <div key={label} className='flex justify-between text-xs py-0.5'>
              <span className='text-muted-foreground'>{label}</span>
              <span className='font-medium tabular-nums'>{value}</span>
            </div>
          ))}
        </div>
      </div>
    </div>
  )
}

interface CostCalculatorProps {
  prefillData?: PrefillResponse
  prefillNote?: string
  /** The session scorer's measured usage for the page range (`/api/usage/compute`). */
  scorerUsage?: ComputeUsageResponse
}

export function CostCalculator({ prefillData, prefillNote, scorerUsage }: CostCalculatorProps) {
  const [s, dispatch] = useReducer(reducer, DEFAULTS)

  useEffect(() => {
    if (prefillData) dispatch({ type: 'PREFILL', prefill: prefillData })
  }, [prefillData])

  const prefillEdgeReqDay = prefillData?.edge_requests_per_day ?? DEFAULTS.edgeReqDay
  useEffect(() => {
    const scorer = scorerPrefillFromUsage(scorerUsage, prefillEdgeReqDay)
    if (scorer) dispatch({ type: 'SCORER', scorer })
  }, [scorerUsage, prefillEdgeReqDay])

  const set = (key: keyof CalcState) => (value: number | boolean) => dispatch({ type: 'SET', key, value })
  const setZone = (zone: BillingZone) => dispatch({ type: 'SET_ZONE', zone })
  const r = useMemo(() => calculate(s), [s])

  return (
    <div className='space-y-6'>
      {prefillNote && (
        <div className='text-xs text-emerald-700 dark:text-emerald-400 bg-emerald-50 dark:bg-emerald-950/30 border border-emerald-200 dark:border-emerald-800 rounded-md px-3 py-2'>
          {prefillNote}
        </div>
      )}

      <div className='grid grid-cols-1 lg:grid-cols-2 gap-8'>
        <div className='space-y-6'>
          <Inputs s={s} r={r} set={set} />
        </div>
        <div className='space-y-6'>
          <Pricing s={s} setZone={setZone} />
        </div>
      </div>

      <Results s={s} r={r} />

      <p className='text-xs text-muted-foreground leading-relaxed'>
        * Estimates assume ~{RAW_LOG_COMPRESSION_RATIO}× ZSTD compression for raw JSON logs (.zst), ~4× compression of log JSON to Parquet (ZSTD), and client-side RUM beacon batching. Consolidated FOS archive flushes and DR state snapshots (meta/dr_state.json) run on the configured snapshot interval, keeping raw logs in FOS for snapshot interval + 15m grace before auto-delete. Storage is billed in GB-hours;
        the calculator converts to GB-months (1 month = 720 hours). Each object is billed for a minimum
        of {s.minDays} days regardless of when it is deleted. Analytical queries execute against ClickHouse, so interactive dashboard reads do not incur FOS Class B operations. RUM archive size and operation counts are rough approximations: beacon counts do not measure the number of metric rows. This estimate excludes Kubernetes, ClickHouse, Postgres and other hosting costs, plus RUM raw-log storage and bandwidth. Account-wide usage, contract terms and unmeasured operations may change the bill.
      </p>
    </div>
  )
}
