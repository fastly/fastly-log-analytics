'use client'

import * as React from 'react'
import { useQuery } from '@tanstack/react-query'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { SystemHealthHelp } from '@/app/admin/_sections/AdminHelp'
import { Badge } from '@/components/ui/badge'
import { ELAPSED_AGE_COMPACT, formatCount, formatElapsed } from "@/lib/utils"
import { useCapabilities, useMounted } from '@/hooks/useBootstrap'
import { useSyncStatus } from '@/hooks/useSSE'
import { client, unwrapClient, queryKeys } from "@/lib/api";
import type { components } from '@/types/api.generated'

export const TICK_BACKEND_CALL_CEILING = 32
export const TICK_VCPU_BUDGET_MS = 1000
export const DEFAULT_CLOCK_INTERVAL_S = 120
const MIN_TICK_HEALTH_WINDOW_S = 180

export type CloudCronRunSummary = {
  started_at?: string
  backend_calls?: number
  backend_requests_used?: number
  vcpu_ms?: number
  duration_ms?: number
  status?: string
  outcome?: string
}

export function summarizeTickHealth(
  runs: CloudCronRunSummary[],
  nowMs = Date.now(),
  clockIntervalS = DEFAULT_CLOCK_INTERVAL_S,
  nextTickAt?: string | null,
) {
  const latest = runs[0]
  const last_tick_at = latest?.started_at ?? null
  const clock_interval_s = clockIntervalS
  const maxBackendCalls = runs.reduce(
    (m, r) => Math.max(m, r.backend_requests_used ?? r.backend_calls ?? 0),
    0,
  )
  const hasVcpu = runs.some((r) => typeof r.vcpu_ms === 'number')
  const maxVcpuMs = runs.reduce((m, r) => Math.max(m, r.vcpu_ms ?? 0), 0)
  const maxDurationMs = runs.reduce((m, r) => Math.max(m, r.duration_ms ?? 0), 0)
  if (runs.length === 0) {
    return {
      tick_health: 'waiting' as const,
      last_tick_at,
      clock_interval_s,
      maxBackendCalls,
      maxVcpuMs,
      maxDurationMs,
      hasVcpu,
    }
  }
  const ageSec = last_tick_at ? Math.max(0, (nowMs - Date.parse(last_tick_at)) / 1000) : null
  const maxAgeSec = Math.max(clock_interval_s * 3, MIN_TICK_HEALTH_WINDOW_S)
  const nextTickMs = nextTickAt ? Date.parse(nextTickAt) : Number.NaN
  const scheduleCurrent = Number.isFinite(nextTickMs) && nowMs <= nextTickMs + 60_000
  const fresh = (ageSec !== null && ageSec <= maxAgeSec) || scheduleCurrent
  const healthy =
    fresh &&
    maxBackendCalls <= TICK_BACKEND_CALL_CEILING &&
    (!hasVcpu || maxVcpuMs <= TICK_VCPU_BUDGET_MS)
  return {
    tick_health: healthy ? ('healthy' as const) : ('degraded' as const),
    last_tick_at,
    clock_interval_s,
    maxBackendCalls,
    maxVcpuMs,
    maxDurationMs,
    hasVcpu,
  }
}

type HealthSnapshot = components['schemas']['HealthSnapshotResponse']

// 'unknown' is distinct from 'default'. A collector that errored
// (load/mem/disk → null on the backend) must NOT render as a healthy zero in
// the default foreground tone; it gets a muted tone + an explicit em-dash so
// "we couldn't measure this" reads differently from "this is a healthy low
// reading".
type Tone = 'default' | 'warn' | 'crit' | 'unknown'

function Stat({ label, value, sub, tone = 'default' }: {
  label: string
  value: React.ReactNode
  sub?: React.ReactNode
  tone?: Tone
}) {
  const valueClass =
    // WCAG AA (UX a11y gate): red-500/amber-500 on the white card fail 4.5:1 at
    // this 18px weight; darken in light mode only — dark mode keeps the brighter
    // shade (it sits on a dark card and already passes).
    tone === 'crit' ? 'text-red-600 dark:text-red-500' :
    tone === 'warn' ? 'text-amber-700 dark:text-amber-500' :
    tone === 'unknown' ? 'text-muted-foreground' :
    'text-foreground'
  return (
    <div className="flex flex-col gap-0.5 p-3 border rounded-lg">
      <div className="text-[11px] sm:text-[10px] uppercase tracking-wider text-muted-foreground">{label}</div>
      <div className={`text-lg font-semibold tabular-nums ${valueClass}`}>{value}</div>
      {sub && <div className="text-[11px] sm:text-[10px] text-muted-foreground">{sub}</div>}
    </div>
  )
}

export function SystemHealthCard() {
  // SSR-safe: ['admin','health-snapshot'] is a live, client-only query that is
  // never seeded into the dehydrated SSR cache (the host metrics don't exist at
  // request time), so the server always renders the AnalyticsCard loading
  // overlay. If the client paints the resolved data on its first (hydration)
  // render — which happens once useAdminEventStream / the cache has primed
  // it — the markup diverges from the server's overlay and React throws a
  // hydration mismatch (#418, the /admin webkit failure). Force the first
  // client render to the server's loading state, then swap to data after mount.
  const mounted = useMounted()
  const capabilities = useCapabilities()
  const cloud = capabilities.edition === 'cloud'

  // Freshness is driven by useAdminEventStream (mounted globally
  // in SyncStatusBadge, gated to /admin and /logs paths). The 5-min
  // refetchInterval is a pure safety net for silently-dropped streams
  // — same shape as useSyncStatus / useLastSync.
  const { data: snap, isLoading, isFetching, error } = useQuery({
    queryKey: queryKeys.admin.healthSnapshot(),
    enabled: !cloud,
    queryFn: async () => {
      return (await unwrapClient(
        client.GET('/api/admin/health-snapshot'),
        'Failed to load system health snapshot',
      )) as HealthSnapshot
    },
    staleTime: 5_000,
    refetchInterval: 5 * 60_000,
    refetchIntervalInBackground: false,
  })

  const { data: cloudSyncData, dataUpdatedAt: cloudSyncUpdatedAt } = useSyncStatus({ enabled: cloud })
  const cloudSync = cloudSyncData as
    | {
        configured?: boolean
        last_tick_at?: string | null
        next_tick_at?: string | null
        clock_interval_s?: number
        cron_runs?: CloudCronRunSummary[]
        bundle_health?: {
          status?: 'ok' | 'delayed' | 'error'
          next_hour?: number | null
          behind_hours?: number
          stuck_partials?: number
          last_error_code?: string | null
          failing_stages?: string[]
        } | null
      }
    | null
    | undefined

  if (cloud) {
    const runs = cloudSync?.cron_runs ?? []
    const bundleHealth = cloudSync?.bundle_health ?? null
    const bundleTone: Tone =
      bundleHealth?.status === 'error' ? 'crit' :
      bundleHealth?.status === 'delayed' ? 'warn' :
      bundleHealth ? 'default' : 'unknown'
    const bundleLabel =
      bundleHealth?.status === 'error' ? 'ERROR' :
      bundleHealth?.status === 'delayed' ? 'DELAYED' :
      bundleHealth ? 'HEALTHY' : 'WAITING'
    const bundleDetails = bundleHealth ? [
      bundleHealth.behind_hours ? `${bundleHealth.behind_hours}h behind` : 'caught up',
      bundleHealth.stuck_partials ? `${bundleHealth.stuck_partials} stuck partial${bundleHealth.stuck_partials === 1 ? '' : 's'}` : null,
      bundleHealth.last_error_code ? `error: ${bundleHealth.last_error_code}` : null,
      bundleHealth.failing_stages?.length ? `stages: ${bundleHealth.failing_stages.join(', ')}` : null,
    ].filter(Boolean).join(' · ') : 'No summary bundle state yet'
    const clockInterval = cloudSync?.clock_interval_s ?? DEFAULT_CLOCK_INTERVAL_S
    const nowRef = cloudSyncUpdatedAt > 0 ? cloudSyncUpdatedAt : undefined
    const tick = summarizeTickHealth(runs, nowRef, clockInterval, cloudSync?.next_tick_at)
    const tickTs = tick.last_tick_at ? Date.parse(tick.last_tick_at) : Number.NaN
    const syncTs = cloudSync?.last_tick_at ? Date.parse(cloudSync.last_tick_at) : Number.NaN
    const lastTickAt =
      Number.isFinite(tickTs) && (!Number.isFinite(syncTs) || tickTs >= syncTs)
        ? tick.last_tick_at
        : (cloudSync?.last_tick_at ?? tick.last_tick_at)
    const tickAgeSec =
      lastTickAt && cloudSyncUpdatedAt > 0
        ? Math.max(0, Math.round((cloudSyncUpdatedAt - Date.parse(lastTickAt)) / 1000))
        : null
    const maxHealthyAgeSec = Math.max(clockInterval * 3, MIN_TICK_HEALTH_WINDOW_S)
    const lastTickFresh = tickAgeSec !== null && tickAgeSec <= maxHealthyAgeSec
    const edgeClockStatus =
      runs.length === 0
        ? (lastTickFresh ? 'HEALTHY' : 'WAITING')
        : tick.tick_health === 'healthy'
          ? 'HEALTHY'
          : 'DEGRADED'
    const edgeClockTone: Tone =
      edgeClockStatus === 'HEALTHY' ? 'default' : edgeClockStatus === 'WAITING' ? 'unknown' : 'warn'
    return (
      <AnalyticsCard
        title="Compute & Edge Clock Health"
        description="Serverless Fastly Compute ingestion clock, resource ceilings, and browser query engine status."
        helpContent={<SystemHealthHelp isCloud={true} />}
      >
        <div className="space-y-3">
          <div className="grid grid-cols-2 md:grid-cols-3 gap-3">
            <Stat
              label="Edge Clock (/_tick)"
              value={edgeClockStatus}
              sub={`Cadence: ${clockInterval}s IAD shield probe`}
              tone={edgeClockTone}
            />
            <Stat
              label="Last Ingest Tick"
              value={tickAgeSec == null ? '–' : `${formatElapsed(tickAgeSec, ELAPSED_AGE_COMPACT)} ago`}
              sub={lastTickAt ?? 'awaiting first tick'}
              tone={tickAgeSec == null ? 'unknown' : tickAgeSec > maxHealthyAgeSec ? 'warn' : 'default'}
            />
            {tick.hasVcpu ? (
              <Stat
                label="Peak Tick vCPU"
                value={`${tick.maxVcpuMs} ms`}
                sub={`Budget ceiling: ${TICK_VCPU_BUDGET_MS} ms / execution`}
                tone={tick.maxVcpuMs > TICK_VCPU_BUDGET_MS ? 'crit' : tick.maxVcpuMs > 800 ? 'warn' : 'default'}
              />
            ) : (
              <Stat
                label="Peak Tick Duration"
                value={runs.length === 0 ? '–' : `${formatCount(tick.maxDurationMs)} ms`}
                sub="Wall-clock tick runtime (includes FOS I/O)"
                tone={runs.length === 0 ? 'unknown' : 'default'}
              />
            )}
            <Stat
              label="Peak Backend Calls"
              value={`${tick.maxBackendCalls} / ${TICK_BACKEND_CALL_CEILING}`}
              sub="Subrequests per tick execution"
              tone={tick.maxBackendCalls > TICK_BACKEND_CALL_CEILING ? 'crit' : tick.maxBackendCalls > 28 ? 'warn' : 'default'}
            />
            <Stat
              label="Query Engine"
              value="DuckDB-Wasm"
              sub="In-browser Parquet + Rollup execution"
              tone="default"
            />
            <Stat
              label="Object Storage"
              value="FOS Parquet"
              sub="Fastly Object Storage + VCL CDN cache"
              tone="default"
            />
          </div>
          {bundleHealth && (
            <div className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 border rounded-lg" data-testid="summary-bundle-health">
              <div className="flex items-center gap-2">
                <span className="text-[11px] sm:text-[10px] uppercase tracking-wider text-muted-foreground">Summary Bundles</span>
                <Badge
                  variant={bundleTone === 'crit' ? 'destructive' : 'outline'}
                  className={
                    bundleTone === 'warn'
                      ? 'border-amber-500/50 text-amber-700 dark:text-amber-500'
                      : undefined
                  }
                >
                  {bundleLabel}
                </Badge>
              </div>
              <span className="text-[11px] sm:text-[10px] text-muted-foreground font-mono">
                {bundleDetails}
              </span>
            </div>
          )}
        </div>
      </AnalyticsCard>
    )
  }

  if (!mounted || !snap) {
    return (
      <AnalyticsCard
        title="System Health"
        description="Live snapshot of the host machine — polls every 5m (plus live SSE updates) while this page is open."
        helpContent={<SystemHealthHelp isCloud={false} />}
        // Before mount, force the loading overlay so the first client render is
        // byte-identical to the server's (which never has data). The real query
        // flags take over once mounted.
        isLoading={!mounted || isLoading}
        isFetching={mounted ? isFetching : false}
        error={mounted ? (error as AnalyticsCardError | null) : null}
      >
        <div className="min-h-[120px]" />
      </AnalyticsCard>
    )
  }

  const vcpus = snap.vcpus ?? 1
  // null = collector errored → 'unknown' (muted, em-dash), NOT a
  // green zero. `?? null` keeps the null distinct from a real 0 reading.
  const load1 = snap.load?.avg_1m ?? null
  const loadTone: Tone =
    load1 == null ? 'unknown' :
    load1 > vcpus * 2 ? 'crit' :
    load1 > vcpus ? 'warn' :
    'default'

  const memPct = snap.memory?.used_pct ?? null
  const memTone: Tone = memPct == null ? 'unknown' : memPct > 90 ? 'crit' : memPct > 75 ? 'warn' : 'default'

  const dataPct = snap.data_mount?.used_pct ?? null
  const dataTone: Tone = dataPct == null ? 'unknown' : dataPct > 90 ? 'crit' : dataPct > 75 ? 'warn' : 'default'

  const rootPct = snap.root_disk?.used_pct ?? null
  const rootTone: Tone = rootPct == null ? 'unknown' : rootPct > 90 ? 'crit' : rootPct > 80 ? 'warn' : 'default'

  const cronFailures = snap.recent_cron_failures ?? []

  // Config-backup freshness. null marker = never recorded → warn
  // (the only unrecoverable VM state has no captured copy). Age thresholds:
  // the recommended cadence is weekly, so >8d warns, >30d (past the bucket's
  // retention) is critical.
  const backup = snap.config_backup ?? null
  const backupAgeS = backup?.age_s ?? null
  const backupTone: Tone =
    backup == null || backupAgeS == null ? 'warn' :
    backupAgeS > 30 * 86400 ? 'crit' :
    backupAgeS > 8 * 86400 ? 'warn' :
    'default'

  const inFlight = snap.in_flight_runs ?? []
  const scheduler = (snap as { scheduler?: { last_run_at?: string | null; age_s?: number | null; running_count?: number } | null }).scheduler ?? null
  const schedAgeS = scheduler?.age_s ?? null
  const schedTone: Tone =
    scheduler == null || schedAgeS == null ? 'unknown' :
    schedAgeS > 3600 ? 'warn' :
    'default'

  const hsDisk = snap.high_scale?.disk ?? null
  const hsTopology = snap.high_scale?.topology ?? null
  const chTone: Tone =
    hsDisk?.mode === 'emergency' || hsDisk?.mode === 'protective' ? 'crit' :
    hsDisk?.mode === 'warning' ? 'warn' :
    'default'

  return (
    <AnalyticsCard
      title="System Health"
      description="Live snapshot of the host machine — polls every 5m (plus live SSE updates) while this page is open."
      helpContent={<SystemHealthHelp isCloud={false} />}
      isFetching={isFetching}
      error={error as AnalyticsCardError | null}
    >
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        <Stat
          label="Load (1m)"
          value={load1 == null ? '–' : load1.toFixed(2)}
          sub={load1 == null
            ? 'collector unavailable'
            : `${snap.load?.avg_5m?.toFixed(2) ?? '–'} / ${snap.load?.avg_15m?.toFixed(2) ?? '–'} (5m/15m) · ${vcpus} vCPU`}
          tone={loadTone}
        />
        <Stat
          label="Memory"
          value={memPct == null ? '–' : `${memPct.toFixed(1)}%`}
          sub={snap.memory ? `${snap.memory.available_mb}MB free / ${snap.memory.total_mb}MB` : 'collector unavailable'}
          tone={memTone}
        />
        <Stat
          label="Data disk"
          value={dataPct == null ? '–' : `${dataPct.toFixed(1)}%`}
          sub={snap.data_mount ? `${snap.data_mount.used_gb}GB / ${snap.data_mount.total_gb}GB` : 'collector unavailable'}
          tone={dataTone}
        />
        <Stat
          label="Boot disk"
          value={rootPct == null ? '–' : `${rootPct.toFixed(1)}%`}
          sub={snap.root_disk ? `${snap.root_disk.used_gb}GB / ${snap.root_disk.total_gb}GB` : 'collector unavailable'}
          tone={rootTone}
        />
        <Stat
          label="ClickHouse"
          value={hsDisk ? hsDisk.mode.toUpperCase() : 'ONLINE'}
          sub={hsTopology ? `${hsTopology.name} · ${hsTopology.shard_count} shard(s)` : 'analytical store'}
          tone={chTone}
        />
        <Stat
          label="Active ClickHouse queries"
          value={inFlight.length}
          sub={inFlight.length > 0 ? `${inFlight.length} tasks running` : 'idle'}
        />
        <Stat
          label="Scheduler"
          value={
            (scheduler?.running_count ?? inFlight.length) > 0
              ? 'active'
              : schedAgeS == null
                ? 'waiting'
                : `${formatElapsed(schedAgeS, ELAPSED_AGE_COMPACT)} ago`
          }
          sub={
            scheduler?.last_run_at
              ? `last run ${scheduler.last_run_at}`
              : 'no cron run recorded yet'
          }
          tone={schedTone}
        />
        <Stat
          label="Config backup"
          value={backup == null || backupAgeS == null ? 'never' : `${formatElapsed(backupAgeS, ELAPSED_AGE_COMPACT)} ago`}
          sub={backup == null || backupAgeS == null
            ? 'no off-VM backup recorded'
            : (backup.last_backup_at ?? 'unknown')}
          tone={backupTone}
        />
      </div>

      {cronFailures.length > 0 && (
        // Cross-service cron-failure glance. A non-sync per-service
        // cron erroring every tick was otherwise visible only by opening that
        // service's Cron History; surface it on the standing card.
        <div className="mt-3 rounded-lg border border-amber-500/40 bg-amber-500/5 p-3">
          <div className="text-[11px] sm:text-[10px] uppercase tracking-wider text-amber-700 dark:text-amber-500 mb-1.5">
            Recent cron failures ({cronFailures.length})
          </div>
          <div className="flex flex-wrap gap-2">
            {cronFailures.slice(0, 12).map((f) => (
              <Badge
                key={`${f.service_id}:${f.task}`}
                variant="outline"
                className="text-xs border-amber-500/50"
                title={f.error_message ?? undefined}
              >
                {f.task}
                {f.service_id ? ` · ${f.service_id.slice(0, 8)}` : ''}
              </Badge>
            ))}
          </div>
        </div>
      )}

      {inFlight.length > 0 && (
        <div className="mt-3 flex flex-wrap gap-2">
          {inFlight.map(r => (
            <Badge key={String(r.run_id)} variant="outline" className="text-xs">
              {r.task}
              {r.service_id ? ` · ${r.service_id.slice(0, 8)}` : ''}
            </Badge>
          ))}
        </div>
      )}

      {/* Effective logging/telemetry mode — tells an incident
          responder whether a `jq`/`grep` over docker logs will match JSON
          or bracketed console text, and whether OTel trace fields exist. */}
      {snap.observability && (
        <p className="mt-3 text-[11px] sm:text-[10px] text-muted-foreground">
          Logs: <span className="font-mono">{snap.observability.log_format}</span>
          {' · '}OTel exporter: <span className="font-mono">{snap.observability.otel_exporter}</span>
          {snap.observability.otel_exporter === 'none' && ' (request ids are app-minted; trace fields empty)'}
        </p>
      )}
    </AnalyticsCard>
  )
}
