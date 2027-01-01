'use client'

import { useState } from 'react'
import { formatCount, formatDecimalBytes } from '@/lib/utils'
import { Switch } from '@/components/ui/switch'
import {
  DEFAULT_INPUTS,
  DEFAULT_UNITS,
  LIST_PRICE_RATES,
  estimateMonthly,
  staticAssetsFromUsage,
  type EstimateInputs,
  type EstimateRates,
} from '@/lib/cloud-engine/usage/estimate'
import { BYTES_PER_GB } from '@/lib/cloud-engine/usage/pricing'
import type { MeasuredEstimate } from '@/lib/cloud-engine/usage/estimatePrefill'
import {
  NumInput,
  EdgeInputs,
  MonthlyBreakdown,
  Operations,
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

export function CloudCostCalculator({ prefillData, prefillNote, rates: configuredRates, estimatedBytesPerLine, pending }: {
  pending?: boolean
  prefillData?: Partial<MeasuredEstimate>
  prefillNote?: string
  rates?: Partial<Record<keyof EstimateRates, number | null>>
  estimatedBytesPerLine?: number | null
}) {
  const [edits, setEdits] = useState<Partial<EstimateInputs>>({})
  const [lineBytes, setLineBytes] = useState<number | undefined>(undefined)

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
    if (prefillData?.measuredInputs?.gzBytesPerLine && prefillInputs.gzBytesPerLine > 0) {
      const previousLineBytes = base.gzBytesPerLine * base.rawBytesPerGzByte
      base.gzBytesPerLine = prefillInputs.gzBytesPerLine
      base.rawBytesPerGzByte =
        prefillData.measuredInputs.rawBytesPerGzByte && prefillInputs.rawBytesPerGzByte > 0
          ? prefillInputs.rawBytesPerGzByte
          : previousLineBytes / base.gzBytesPerLine
      base.parquetBytesPerRow *= (base.gzBytesPerLine * base.rawBytesPerGzByte) / previousLineBytes
    }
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
  if (base.scorerSharePct == null || prefillData?.scorerUnavailable) inputs.scorerSharePct = null
  const rates = { ...LIST_PRICE_RATES }
  for (const key of Object.keys(rates) as (keyof EstimateRates)[]) {
    const value = prefillData?.rates?.[key] ?? configuredRates?.[key]
    if (value != null) rates[key] = value
  }
  // Keep canonical ingest/model defaults unless a unit was actually measured from this install.
  const prefillUnits = prefillData?.units
  const measuredUnits = prefillData?.measuredUnits ?? {}
  const units = {
    ...DEFAULT_UNITS,
    ...(measuredUnits.deliveryGbPerDay && prefillUnits?.deliveryGbPerDay != null && { deliveryGbPerDay: prefillUnits.deliveryGbPerDay }),
    ...(measuredUnits.frontRequestsPerDay && prefillUnits?.frontRequestsPerDay != null && { frontRequestsPerDay: prefillUnits.frontRequestsPerDay }),
    ...(measuredUnits.frontRequestsPerFile && prefillUnits?.frontRequestsPerFile != null && { frontRequestsPerFile: prefillUnits.frontRequestsPerFile }),
    ...(measuredUnits.fixedStoredGb && prefillUnits?.fixedStoredGb != null && { fixedStoredGb: prefillUnits.fixedStoredGb }),
    ...(measuredUnits.secrets && prefillUnits?.secrets != null && { secrets: prefillUnits.secrets }),
    ...(prefillUnits?.scorerVcpuMsPerRequest != null && { scorerVcpuMsPerRequest: prefillUnits.scorerVcpuMsPerRequest }),
    ...(prefillUnits?.scorerBandwidthBytesPerRequest != null && { scorerBandwidthBytesPerRequest: prefillUnits.scorerBandwidthBytesPerRequest }),
    ...(prefillUnits?.scorerKvBPerRequest != null && { scorerKvBPerRequest: prefillUnits.scorerKvBPerRequest }),
    ...(prefillUnits?.scorerKvAPerDay != null && { scorerKvAPerDay: prefillUnits.scorerKvAPerDay }),
  }
  const baseStaticAssets =
    prefillData?.staticAssets ??
    staticAssetsFromUsage(prefillData?.staticFosUsage, base.minBilledDays)
  const result = estimateMonthly(
    inputs,
    units,
    rates,
    prefillData?.compaction,
    {
      relay: prefillData?.relay ?? 0,
    },
    baseStaticAssets,
  )
  const set = (key: keyof EstimateInputs) => (value: number | boolean) =>
    setEdits((current) => ({ ...current, [key]: value }))

  const lineBytesUncompressed = Math.round(inputs.gzBytesPerLine * inputs.rawBytesPerGzByte)
  const lineBytesCompressed = Math.max(1, Math.round(inputs.gzBytesPerLine))
  const objectsPerDay = result.filesPerDay + result.summaries.windowFilesPerDay + 25
  const objectsBilled = objectsPerDay * inputs.minBilledDays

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
              <EdgeInputs edgeOnly={inputs.edgeOnly} edgeRequests={inputs.edgeRequestsPerDay} share={inputs.scorerSharePct}
                setEdgeOnly={set('edgeOnly')} setEdgeRequests={set('edgeRequestsPerDay')} setShare={set('scorerSharePct')} />
              <Row label="Log file period (seconds)" tooltip="How often Fastly closes and uploads a log file. Controlled by the Fastly logging configuration.">
                <NumInput aria-label="Log file period (seconds)" value={inputs.logPeriodS} onChange={set('logPeriodS')} min={1} />
              </Row>
              <Row label="Average bytes per log line" tooltip="Average uncompressed bytes per logged request. Compressed in Object Storage (.zst) and Parquet.">
                <NumInput aria-label="Average bytes per log line" value={lineBytesUncompressed} onChange={setLineBytes} min={1} wide />
              </Row>
              <p className="text-xs text-muted-foreground">
                {prefillData?.measuredInputs?.gzBytesPerLine
                  ? `Compressed size is based on recent ingested files${prefillData.measuredInputs.rawBytesPerGzByte ? ', including their measured compression ratio' : '; uncompressed size uses a configuration estimate or default'}. Small files include per-file overhead, so estimates may change at different traffic levels.`
                  : 'No recent file size measurements; using a configuration estimate or default.'}
              </p>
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

          </section>
        </div>

        <div className="space-y-6">
          <Operations sections={CLOUD_OPS_SECTIONS} />
        </div>
      </div>

      <div className="bg-muted/30 border rounded-lg p-5">
        {!pending && <MonthlyBreakdown lines={result.lines} total={result.total} scorerUnavailable={Boolean(prefillData?.scorerUnavailable)} />}

        <div className="mt-5 pt-4 border-t border-border/40">
          <h4 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider mb-3">Volume Estimates</h4>
          <div className="grid grid-cols-2 gap-x-6 gap-y-1">
            {[
              ['Est. log line size (uncompressed)', `${lineBytesUncompressed} B`],
              ['Est. log line size (.zst compressed)', `${lineBytesCompressed} B`],
              ['Logged requests / month', fmtN(Math.round(result.linesPerDay * 30))],
              ['Raw volume / month (uncompressed)', formatDecimalBytes(result.linesPerDay * 30 * lineBytesUncompressed)],
              ['Est. volume / month (.zst compressed)', formatDecimalBytes(result.linesPerDay * 30 * inputs.gzBytesPerLine)],
              ['Log files written / month', fmtN(Math.round(result.filesPerDay * 30))],
              ['Window Parquet / summary files / month', fmtN(Math.round(result.summaries.windowFilesPerDay * 30))],
              ['App static assets (FOS)', `${(baseStaticAssets.billedFloorBytes / BYTES_PER_GB).toFixed(3)} GB (${fmtN(baseStaticAssets.objectCount)} objs)`],
              ['Billed footprint', `${fmtN(Math.round(objectsBilled))} objects`],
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
        * Estimates use this service&apos;s live request volume and logging configuration with the canonical Cloud steady-state model for storage, app static assets, CDN delivery, Compute, KV, and Secret Store. Storage is billed in GB-hours (1 month = 720 hours) with a {inputs.minBilledDays}-day minimum per object regardless of when it is deleted. Static UI assets ({baseStaticAssets.measured ? 'prefilled from live static_fos_usage' : 'default per-build footprint'}) are priced at marginal flat list rates; static CDN-miss Class B GETs remain in CDN delivery. Cloud DR state mirroring (<code>meta/cloud_dr_state.json</code>) is event-driven on settings and saved view updates. Account-wide usage, contract terms, unmeasured dashboard activity and other costs may change the bill.
      </p>
      <p className="text-xs text-amber-700 dark:text-amber-400">
        Free allowances are account-wide assumptions, not verified account balances. Cloud applies Compute and KV allowances to the app and worker before the scorer.
      </p>
    </div>
  )
}
