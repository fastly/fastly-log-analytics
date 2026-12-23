import { formatAbbreviatedCount } from '@/lib/utils'
import { SERVICE_DEFAULTS } from '@/lib/serviceDefaults'
import {
  excessVcpuRate,
  priceCdnEgress,
  priceCdnRequests,
  priceFosClassA,
  priceFosClassB,
  priceStorageGb,
} from '@/lib/cloud-engine/usage/pricing'
import { DAY_MS, LIST_RATES } from '@/lib/cloud-engine/usage/rates'
import { estimateScorer, measuredScorerShare, projectedRetentionDays, scorerVolume, type EstimateLine } from '@/lib/cloud-engine/usage/estimate'
import type { ComputeUsageResponse } from '@/lib/cloud-engine/usage/computeSeries'
import type { components } from '@/types/api.generated'

export type PrefillResponse = components['schemas']['PrefillResponse']
export type BillingZone = 'MBZ100' | 'MBZ200' | 'Global'

export const BILLING_ZONE_RATES: Record<BillingZone, number> = {
  MBZ100: 0.08,
  MBZ200: 0.12,
  Global: 0.18,
}

// Measured live on two High-Scale deployments (2026-12-23): after subtracting 32.8 KB fixed per
// manifest, request archive artifacts average 734.1 B/row (fla-elevation, 157.5M rows) and 708.4 B/row
// (fla-se-demo, 10.7M rows) -> 720 B/row. RUM artifacts average 185.5 B/row (fla-elevation, 2.6M rows)
// and 88 B/row (fla-se-demo, 2.9M rows) -> 185 B/row. The worker deletes artifacts one day after the
// service's retention window (data retention for requests, RUM retention for RUM), so they are billed
// for that window plus the margin.
const ARCHIVE_FIXED_BYTES = 32_766
const ARCHIVE_BYTES_PER_ROW = 720
const RUM_ARCHIVE_FIXED_BYTES = 22_500
const RUM_ARCHIVE_BYTES_PER_ROW = 185
const ARCHIVE_RETENTION_MARGIN_DAYS = 1
const ARCHIVE_DELETION_GRACE_MINUTES = 15
// Measured live on Fastly NDJSON edge log batches (`ops:ingest_files` raw_bytes / raw_size = 5.42×
// on request logs, 2.68–2.73× on smaller/RUM batches); 5× avoids under-predicting raw log volume.
export const RAW_LOG_COMPRESSION_RATIO = 5
// RUM beacons are batched client-side: about 4 vital and error rows per /rum-beacon request, which Fastly
// writes as one log line. Archive artifacts are sized per row; raw RUM objects per line, like request logs.
const RUM_ROWS_PER_BEACON = 4

export interface CalcState {
  reqDay: number
  sampleRate: number
  edgeOnly: boolean
  edgeReqDay: number
  edgeReqRatio: number
  rumBeaconsDay: number
  logPeriod: number
  rumLogPeriod: number
  bytesPerLine: number
  rawCompressionRatio: number
  logSizeMeasured: boolean
  logNodes: number
  /** Log objects per flush measured from the service; it replaces the traffic heuristic. */
  measuredNodes?: number
  userEditedNodes: boolean
  logsChecksPerDay: number
  cdnEnabled: boolean
  retentionDays: number
  rumRetentionDays: number
  deleteLogs: boolean
  snapshotIntervalMinutes: number
  archiveBatchObjects: number
  rateA: number
  rateB: number
  rateStorage: number
  rateEgress: number
  rateCdnRequests: number
  minDays: number
  billingZone: BillingZone
  /** Session scoring preflights scored edge requests to a Compute service with a KV-store matrix. */
  scoringEnabled: boolean
  /** Share of edge requests the scorer sees: not excluded by its URL regex, not DDoS-flagged. */
  scorerSharePct: number
  scorerVcpuMsPerReq?: number
  scorerKvBPerReq?: number
  scorerKvAPerDay?: number
  scorerBandwidthBytesPerReq?: number
  rateComputeReqPerM: number
  vcpuFreeMsPerReq: number
  vcpuExcessPerSecond: number
  vcpuRoundingMs: number
  rateVcpuPerMMs: number
  rateKvAPerM: number
  rateKvBPerM: number
  /** Where the scorer's share and per-request figures came from; null when they are defaults. */
  scorerMeasured: 'fastly' | 'logged' | null
  editedFields: string[]
}

/** What the page measured about the session scorer, applied over the estimator's state. */
export type ScorerPrefill =
  | { scoringEnabled: false }
  | ({ scoringEnabled: true } & Partial<
      Pick<CalcState, 'scorerSharePct' | 'scorerVcpuMsPerReq' | 'scorerKvBPerReq' | 'scorerKvAPerDay' | 'scorerBandwidthBytesPerReq' | 'scorerMeasured'>
    >)

export type CalcAction =
  | { type: 'SET'; key: keyof CalcState; value: number | boolean | BillingZone }
  | { type: 'PREFILL'; prefill: PrefillResponse }
  | { type: 'SCORER'; scorer: ScorerPrefill }
  | { type: 'AUTO_NODES' }

export const DEFAULTS: CalcState = {
  reqDay: 1_000_000, sampleRate: SERVICE_DEFAULTS.sampleRatePercent, edgeOnly: true, edgeReqDay: 800_000, edgeReqRatio: 0.8, rumBeaconsDay: 0,
  logPeriod: SERVICE_DEFAULTS.logPeriodSeconds, rumLogPeriod: SERVICE_DEFAULTS.rumLogPeriodSeconds, bytesPerLine: 1320,
  rawCompressionRatio: RAW_LOG_COMPRESSION_RATIO, logSizeMeasured: false,
  logNodes: 1, userEditedNodes: false,
  logsChecksPerDay: 2,
  cdnEnabled: true, retentionDays: SERVICE_DEFAULTS.logRetentionDays, rumRetentionDays: SERVICE_DEFAULTS.rumRetentionDays,
  deleteLogs: true,
  snapshotIntervalMinutes: SERVICE_DEFAULTS.snapshotIntervalMinutes,
  archiveBatchObjects: 500,
  rateA: LIST_RATES.class_a_rate_per_1k, rateB: LIST_RATES.class_b_rate_per_10k / 10,
  rateStorage: LIST_RATES.storage_rate_per_gb_month, rateEgress: LIST_RATES.cdn_egress_rate_per_gb,
  rateCdnRequests: LIST_RATES.cdn_request_rate_per_10k, minDays: LIST_RATES.min_billed_days,
  billingZone: 'MBZ200',
  scoringEnabled: false,
  scorerSharePct: 0,
  rateComputeReqPerM: LIST_RATES.compute_request_rate_per_million,
  vcpuFreeMsPerReq: LIST_RATES.compute_vcpu_free_ms_per_request,
  vcpuExcessPerSecond: LIST_RATES.compute_vcpu_excess_rate_per_second,
  vcpuRoundingMs: LIST_RATES.compute_vcpu_rounding_ms,
  rateVcpuPerMMs: LIST_RATES.compute_vcpu_rate_per_million_ms,
  rateKvAPerM: LIST_RATES.kv_class_a_rate_per_million,
  rateKvBPerM: LIST_RATES.kv_class_b_rate_per_million,
  scorerMeasured: null,
  editedFields: [],
}

/**
 * Turns the page's measured scorer usage (`/api/usage/compute`, scope "scorer") into estimator
 * inputs: the share of edge requests scored, and vCPU and KV per scored request. Logged counts give
 * the share only; vCPU and KV aren't logged. Null while the usage hasn't loaded.
 */
export function scorerPrefillFromUsage(
  usage: ComputeUsageResponse | undefined,
  edgeRequestsPerDay: number,
): ScorerPrefill | null {
  if (!usage) return null
  if (usage.source === 'not_applicable') return { scoringEnabled: false }
  if (usage.source === 'unavailable') return { scoringEnabled: true }
  if (usage.scope !== 'scorer') return null
  const from = usage.covered_from ? Date.parse(usage.covered_from) : NaN
  const to = usage.covered_to ? Date.parse(usage.covered_to) : NaN
  const days = Number.isFinite(from) && Number.isFinite(to) && to > from ? (to - from) / DAY_MS : 0
  const share = measuredScorerShare(usage.requests, days, edgeRequestsPerDay)
  if (share == null) return { scoringEnabled: true }
  if (usage.source === 'logged') {
    return { scoringEnabled: true, scorerSharePct: share, scorerMeasured: 'logged' }
  }
  return {
    scoringEnabled: true,
    scorerSharePct: share,
    scorerVcpuMsPerReq: usage.vcpu_ms / usage.requests,
    scorerKvBPerReq: usage.kv_class_b == null ? undefined : usage.kv_class_b / usage.requests,
    scorerKvAPerDay: usage.kv_class_a == null ? undefined : usage.kv_class_a / days,
    scorerBandwidthBytesPerReq: usage.bandwidth_bytes == null ? undefined : usage.bandwidth_bytes / usage.requests,
    scorerMeasured: 'fastly',
  }
}

function suggestNodes(s: Pick<CalcState, 'measuredNodes'>, reqDay: number) {
  return s.measuredNodes ?? Math.min(120, Math.max(1, Math.ceil(reqDay / 8_000)))
}

export function reducer(state: CalcState, action: CalcAction): CalcState {
  switch (action.type) {
    case 'SET': {
      const next = { ...state, [action.key]: action.value, editedFields: [...new Set([...state.editedFields, action.key])] }
      if (action.key === 'reqDay' && !state.editedFields.includes('edgeReqDay') && typeof action.value === 'number') {
        next.edgeReqRatio = state.reqDay > 0 ? state.edgeReqDay / state.reqDay : state.edgeReqRatio
        next.edgeReqDay = action.value * next.edgeReqRatio
      }
      if (action.key === 'reqDay' || action.key === 'edgeReqDay' || action.key === 'edgeOnly') {
        const effectiveReq = next.edgeOnly ? next.edgeReqDay : next.reqDay
        next.logNodes = suggestNodes(next, effectiveReq)
      }
      if (action.key === 'logNodes') next.userEditedNodes = true
      return next
    }
    case 'PREFILL': {
      const p = action.prefill
      const req = p.requests_per_day ?? state.reqDay
      const edgeReq = p.edge_requests_per_day ?? state.edgeReqDay
      const lp = p.log_period_seconds ?? state.logPeriod
      const hasMeasuredSize = (p.measured_bytes_per_line ?? 0) > 0 && (p.measured_compressed_bytes_per_line ?? 0) > 0

      const rawZone = p.billing_zone
      const resolvedZone: BillingZone =
        rawZone && rawZone in BILLING_ZONE_RATES
          ? (rawZone as BillingZone)
          : state.billingZone
      const resolvedEgress = p.cdn_egress_rate_per_gb ?? BILLING_ZONE_RATES[resolvedZone] ?? state.rateEgress

      const next = {
        ...state,
        ...(p.sample_rate != null && { sampleRate: p.sample_rate }),
        reqDay: req,
        edgeReqDay: edgeReq,
        logPeriod: lp,
        rumLogPeriod: p.rum_log_period ?? state.rumLogPeriod,
        bytesPerLine: hasMeasuredSize
          ? Math.max(1, Math.round(p.measured_bytes_per_line!))
          : p.estimated_bytes_per_line != null ? Math.max(10, Math.round(p.estimated_bytes_per_line)) : DEFAULTS.bytesPerLine,
        rawCompressionRatio: hasMeasuredSize ? p.measured_bytes_per_line! / p.measured_compressed_bytes_per_line! : RAW_LOG_COMPRESSION_RATIO,
        logSizeMeasured: hasMeasuredSize,
        rumBeaconsDay: p.rum_beacons_per_day ?? state.rumBeaconsDay,
        ...(p.edge_only != null && { edgeOnly: p.edge_only }),
        ...(p.delete_after != null && { deleteLogs: p.delete_after }),
        ...(p.snapshot_interval_minutes != null && { snapshotIntervalMinutes: p.snapshot_interval_minutes }),
        ...(p.log_retention_days != null && { retentionDays: projectedRetentionDays(p.log_retention_days) }),
        ...(p.rum_retention_days != null && { rumRetentionDays: projectedRetentionDays(p.rum_retention_days) }),
        ...(p.class_a_rate_per_1k != null && { rateA: p.class_a_rate_per_1k }),
        ...(p.class_b_rate_per_10k != null && { rateB: p.class_b_rate_per_10k / 10 }),
        rateEgress: resolvedEgress,
        ...(p.cdn_request_rate_per_10k != null && { rateCdnRequests: p.cdn_request_rate_per_10k }),
        billingZone: resolvedZone,
        ...(p.storage_rate_per_gb_month != null && { rateStorage: p.storage_rate_per_gb_month }),
        ...(p.min_billed_days != null && { minDays: p.min_billed_days }),
        measuredNodes: p.avg_nodes_per_flush ?? state.measuredNodes,
        ...(p.compute_request_rate_per_million != null && { rateComputeReqPerM: p.compute_request_rate_per_million }),
        ...(p.compute_vcpu_free_ms_per_request != null && { vcpuFreeMsPerReq: p.compute_vcpu_free_ms_per_request }),
        vcpuExcessPerSecond: excessVcpuRate(p),
        ...(p.compute_vcpu_rounding_ms != null && { vcpuRoundingMs: p.compute_vcpu_rounding_ms }),
        ...(p.compute_vcpu_rate_per_million_ms != null && { rateVcpuPerMMs: p.compute_vcpu_rate_per_million_ms }),
        ...(p.kv_class_a_rate_per_million != null && { rateKvAPerM: p.kv_class_a_rate_per_million }),
        ...(p.kv_class_b_rate_per_million != null && { rateKvBPerM: p.kv_class_b_rate_per_million }),
      }
      for (const key of state.editedFields) {
        Object.assign(next, { [key]: state[key as keyof CalcState] })
      }
      if (state.editedFields.includes('reqDay') && !state.editedFields.includes('edgeReqDay') && p.requests_per_day && p.edge_requests_per_day != null) {
        next.edgeReqDay = state.reqDay * p.edge_requests_per_day / p.requests_per_day
      }
      if (next.reqDay > 0) next.edgeReqRatio = next.edgeReqDay / next.reqDay
      next.logNodes = state.userEditedNodes ? state.logNodes : suggestNodes(next, next.edgeOnly ? next.edgeReqDay : next.reqDay)
      next.userEditedNodes = state.userEditedNodes
      return next
    }
    case 'SCORER': {
      const scorer = action.scorer.scoringEnabled ? action.scorer : undefined
      return {
        ...state,
        scoringEnabled: action.scorer.scoringEnabled,
        scorerMeasured: scorer?.scorerMeasured ?? null,
        scorerSharePct: state.editedFields.includes('scorerSharePct') ? state.scorerSharePct : scorer?.scorerSharePct ?? 0,
        scorerKvAPerDay: scorer?.scorerKvAPerDay,
        scorerKvBPerReq: scorer?.scorerKvBPerReq,
        scorerVcpuMsPerReq: scorer?.scorerVcpuMsPerReq,
        scorerBandwidthBytesPerReq: scorer?.scorerBandwidthBytesPerReq,
      }
    }
    case 'AUTO_NODES':
      return !state.userEditedNodes ? { ...state, logNodes: suggestNodes(state, state.reqDay) } : state
    default:
      return state
  }
}

export interface CalcResults {
  classAPerMonth: number
  classBPerMonth: number
  totalGBStored: number
  cdnEgressGB: number
  cdnRequestsPerMonth: number
  costA: number
  costB: number
  costStorage: number
  costEgress: number
  costCdnRequests: number
  totalCost: number
  logFilesPerMonth: number
  parquetFilesPerMonth: number
  drStateSnapshotsPerMonth: number
  syncsPerMonth: number
  logFilesPerSync: number
  reqDayEffective: number
  objectsPerDay: number
  objectsBilled: number
  classALogsPage: number
  storageTiers: { label: string; gbMonths: number; flagged: boolean }[]
  totalBytesPerMonth: number
  totalGzBytesPerMonth: number
  rumBeaconsMonth: number
  rumArchiveGBMonths: number
  costRum: number
  scorerRequestsPerMonth: number
  costScorerRequests: number
  costScorerVcpu: number
  costScorerCompute: number
  scorerLines: EstimateLine[]
  costScorerKv: number
}

export interface MonthlyQuantities {
  classAPerMonth: number
  classBPerMonth: number
  gbMonthsStored: number
  cdnEgressGB: number
}

export interface PricedQuantities {
  costA: number
  costB: number
  costStorage: number
  costEgress: number
  totalCost: number
}

export function priceQuantities(s: CalcState, q: MonthlyQuantities): PricedQuantities {
  const costA = priceFosClassA(q.classAPerMonth, s.rateA)
  const costB = priceFosClassB(q.classBPerMonth, s.rateB * 10)
  const costStorage = priceStorageGb(q.gbMonthsStored, s.rateStorage)
  const costEgress = priceCdnEgress(q.cdnEgressGB, s.rateEgress)
  return { costA, costB, costStorage, costEgress, totalCost: costA + costB + costStorage + costEgress }
}

/** Objects Fastly writes a day: each node with lines in a log period uploads one object. */
function logObjectsPerDay(linesPerDay: number, periodSeconds: number, nodes: number): number {
  if (linesPerDay <= 0) return 0
  const periods = 86400 / periodSeconds
  return periods * nodes * -Math.expm1(-linesPerDay / periods / nodes)
}

export function calculate(s: CalcState): CalcResults {
  const baseReqs = s.edgeOnly ? s.edgeReqDay : s.reqDay
  const reqDayEffective = baseReqs * (s.sampleRate / 100)

  const nodes = Math.max(1, s.logNodes)
  const logFilesPerDay = logObjectsPerDay(reqDayEffective, s.logPeriod, nodes)
  const logFilesPerMonth = logFilesPerDay * 30

  const totalBytesPerDay = reqDayEffective * s.bytesPerLine
  const totalBytesPerMonth = totalBytesPerDay * 30
  const totalGzBytesPerDay = totalBytesPerDay / s.rawCompressionRatio
  const totalGzBytesPerMonth = totalGzBytesPerDay * 30

  const ingestSeconds = Math.max(5, s.logPeriod)
  const syncsPerDay = (24 * 60 * 60) / ingestSeconds
  const syncsPerMonth = syncsPerDay * 30
  const logFilesPerSync = logFilesPerDay / syncsPerDay

  const minChargeHours = s.minDays * 24
  const snapshotMinutes = Math.max(1, s.snapshotIntervalMinutes)
  const snapshotSeconds = snapshotMinutes * 60
  // Ingest worker flushes one consolidated Parquet archive + manifest + commit marker per domain
  // on snapshot_interval_minutes (or earlier if archiveBatchObjects is reached).
  const objectsPerSnapshot = (logFilesPerDay * snapshotSeconds) / 86400
  const archivePagesPerDay = Math.ceil(
    logFilesPerDay / Math.min(Math.max(1, s.archiveBatchObjects), Math.max(1, objectsPerSnapshot)),
  )
  const archiveObjectsPerDay = archivePagesPerDay * 3
  const parquetFilesPerMonth = archivePagesPerDay * 30
  const rumObjectsPerDay = logObjectsPerDay(s.rumBeaconsDay, Math.max(1, s.rumLogPeriod), nodes)
  const rumPagesPerDay = rumObjectsPerDay > 0
    ? Math.ceil(
        rumObjectsPerDay /
          Math.min(Math.max(1, s.archiveBatchObjects), Math.max(1, (rumObjectsPerDay * snapshotSeconds) / 86400)),
      )
    : 0
  const objectsPerDay = logFilesPerDay + archiveObjectsPerDay + rumObjectsPerDay + rumPagesPerDay * 3

  const rawSteadyStateHours = (snapshotMinutes + ARCHIVE_DELETION_GRACE_MINUTES) / 60
  const logSteadyStateDays = s.deleteLogs ? rawSteadyStateHours / 24 : s.retentionDays
  const billedLogDays = Math.max(logSteadyStateDays, s.minDays)
  const billedArchiveDays = Math.max(s.retentionDays + ARCHIVE_RETENTION_MARGIN_DAYS, s.minDays)

  const billedRumLogDays = Math.max(s.deleteLogs ? rawSteadyStateHours / 24 : s.rumRetentionDays, s.minDays)
  const objectsBilled = (logFilesPerDay * billedLogDays) + (archiveObjectsPerDay * billedArchiveDays) +
    (rumObjectsPerDay * billedRumLogDays) + (rumPagesPerDay * 3 * Math.max(s.rumRetentionDays + ARCHIVE_RETENTION_MARGIN_DAYS, s.minDays))

  const rawFilesStored = s.deleteLogs ? logFilesPerDay * (rawSteadyStateHours / 24) : logFilesPerDay * s.retentionDays
  const listOpsClassA = Math.max(1, Math.ceil(rawFilesStored / 1000)) * syncsPerMonth
  const classALogsPage = s.logsChecksPerDay * 30
  const drStateSnapshotsPerMonth = 30
  const stateSyncClassA = drStateSnapshotsPerMonth
  const rumBeaconsMonth = s.rumBeaconsDay * 30
  const rumObjectsPerMonth = rumObjectsPerDay * 30

  const classAPerMonth =
    logFilesPerMonth + listOpsClassA + classALogsPage +
    stateSyncClassA + rumObjectsPerMonth + (archivePagesPerDay + rumPagesPerDay) * 30 * 3

  // Before deleting raw logs, read the manifest and commit marker and HEAD the Parquet object.
  const deletionReadsPerBatch = s.deleteLogs ? 3 : 0
  const rumClassB = rumObjectsPerMonth + rumPagesPerDay * 30 * deletionReadsPerBatch
  const requestClassB = logFilesPerMonth + parquetFilesPerMonth * deletionReadsPerBatch
  const classBPerMonth = requestClassB + rumClassB

  const logGBPerFile = logFilesPerDay > 0 ? (totalGzBytesPerDay / logFilesPerDay) / 1e9 : 0
  const logActualH = s.deleteLogs ? rawSteadyStateHours : s.retentionDays * 24
  const logBilledH = Math.max(logActualH, minChargeHours)
  const rawLogGBMonths = (logFilesPerMonth * logGBPerFile * logBilledH) / 720

  const archiveBilledH = Math.max((s.retentionDays + ARCHIVE_RETENTION_MARGIN_DAYS) * 24, minChargeHours)
  const archiveBytesPerMonth = archivePagesPerDay * 30 * ARCHIVE_FIXED_BYTES + reqDayEffective * 30 * ARCHIVE_BYTES_PER_ROW
  const archiveGBMonths = (archiveBytesPerMonth / 1e9) * (archiveBilledH / 720)
  const rumArchiveBilledH = Math.max((s.rumRetentionDays + ARCHIVE_RETENTION_MARGIN_DAYS) * 24, minChargeHours)
  const rumArchiveBytesPerMonth = rumPagesPerDay * 30 * RUM_ARCHIVE_FIXED_BYTES +
    s.rumBeaconsDay * RUM_ROWS_PER_BEACON * 30 * RUM_ARCHIVE_BYTES_PER_ROW
  const rumArchiveGBMonths = rumObjectsPerDay > 0 ? (rumArchiveBytesPerMonth / 1e9) * (rumArchiveBilledH / 720) : 0
  const totalGBStored = rawLogGBMonths + archiveGBMonths + rumArchiveGBMonths

  const storageTiers: CalcResults['storageTiers'] = []
  if (rawLogGBMonths > 0) storageTiers.push({ label: 'Raw logs', gbMonths: rawLogGBMonths, flagged: logBilledH > logActualH })
  if (archiveGBMonths > 0) storageTiers.push({ label: 'Archive Parquet', gbMonths: archiveGBMonths, flagged: archiveBilledH > (s.retentionDays + ARCHIVE_RETENTION_MARGIN_DAYS) * 24 })
  if (rumArchiveGBMonths > 0) storageTiers.push({ label: 'RUM archive', gbMonths: rumArchiveGBMonths, flagged: rumArchiveBilledH > (s.rumRetentionDays + ARCHIVE_RETENTION_MARGIN_DAYS) * 24 })

  const measured = s.scoringEnabled && s.scorerMeasured != null
  const volume = scorerVolume(s.edgeReqDay, measured ? s.scorerSharePct : 0, s.scorerBandwidthBytesPerReq)
  const cdnEgressGB = (s.cdnEnabled ? totalGzBytesPerMonth / 1e9 : 0) + volume.egressGb

  const { costA, costB, costStorage, costEgress, totalCost } = priceQuantities(s, {
    classAPerMonth, classBPerMonth, gbMonthsStored: totalGBStored, cdnEgressGB,
  })
  const cdnRequestsPerMonth = s.cdnEnabled ? logFilesPerMonth + rumObjectsPerMonth : 0
  const costCdnRequests = priceCdnRequests(cdnRequestsPerMonth, s.rateCdnRequests)
  const withoutRum = priceQuantities(s, {
    classAPerMonth: classAPerMonth - rumObjectsPerMonth - rumPagesPerDay * 30 * 3,
    classBPerMonth: requestClassB,
    gbMonthsStored: totalGBStored - rumArchiveGBMonths,
    cdnEgressGB,
  })
  const costRum = totalCost - withoutRum.totalCost + costCdnRequests -
    priceCdnRequests(s.cdnEnabled ? logFilesPerMonth : 0, s.rateCdnRequests)

  const scorer = measured ? estimateScorer(volume.requests, s.scorerSharePct, {
    scorerVcpuMsPerRequest: s.scorerVcpuMsPerReq,
    scorerKvBPerRequest: s.scorerKvBPerReq,
    scorerKvAPerDay: s.scorerKvAPerDay,
  }, {
    compute_request_rate_per_million: s.rateComputeReqPerM,
    compute_vcpu_rate_per_million_ms: s.rateVcpuPerMMs,
    compute_vcpu_free_ms_per_request: s.vcpuFreeMsPerReq,
    compute_vcpu_excess_rate_per_second: s.vcpuExcessPerSecond,
    compute_vcpu_rounding_ms: s.vcpuRoundingMs,
    kv_class_a_rate_per_million: s.rateKvAPerM,
    kv_class_b_rate_per_million: s.rateKvBPerM,
  }) : null
  const costScorerCompute = scorer?.compute.usd ?? 0
  const costScorerKv = scorer?.kv.usd ?? 0

  return {
    classAPerMonth, classBPerMonth, totalGBStored, cdnEgressGB, cdnRequestsPerMonth,
    costA, costB, costStorage, costEgress, costCdnRequests,
    totalCost: totalCost + costCdnRequests + costScorerCompute + costScorerKv,
    logFilesPerMonth, parquetFilesPerMonth, drStateSnapshotsPerMonth, syncsPerMonth, logFilesPerSync,
    reqDayEffective, objectsPerDay, objectsBilled, classALogsPage, storageTiers,
    totalBytesPerMonth, totalGzBytesPerMonth, rumBeaconsMonth, rumArchiveGBMonths, costRum,
    scorerRequestsPerMonth: volume.requests, costScorerRequests: scorer?.costRequests ?? 0,
    costScorerVcpu: scorer?.costVcpu ?? 0, costScorerCompute, costScorerKv,
    scorerLines: scorer ? [scorer.compute, scorer.kv] : [],
  }
}

export const fmtN = (n: number): string => formatAbbreviatedCount(n, 2)
