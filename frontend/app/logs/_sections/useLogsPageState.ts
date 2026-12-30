'use client'

import React, { useCallback, useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { parseAsString, useQueryState } from 'nuqs'
import { client, unwrapClient, queryKeys } from '@/lib/api'
import { showToastWithAction, formatCount } from '@/lib/utils'
import { useSSE, useSyncStatus } from '@/hooks/useSSE'
import { useEffectiveServiceId, useBootstrapSettled, useLogFieldsCatalog } from '@/hooks/useBootstrap'
import { IS_CLOUD_MODE, isCloudMode } from '@/lib/cloud-engine/mode'
import type { components } from '@/types/api.generated'
import type { CronClock } from './LogsCronTab'

export type CronRun = components['schemas']['CronRunEntry']
type CronRunsPayload = components['schemas']['CronRunsResponse'] & { service_id?: string | null }
type CronSchedulePayload = components['schemas']['CronScheduleResponse']

type ProvisionalEntry<T> = {
  paramsKey: string
  controller: AbortController
  promise: Promise<T>
}

function isTerminalAuthError(err: unknown): boolean {
  const e = err as { status?: number; response?: { status?: number } } | null
  const status = e?.status ?? e?.response?.status
  return status === 401 || status === 403
}

function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'))
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new DOMException('The operation was aborted.', 'AbortError'))
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      (value) => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      (err) => {
        signal.removeEventListener('abort', onAbort)
        reject(err)
      },
    )
  })
}

export type CatalogMaps = {
  groups: Record<string, { label: string; description: string }>
  fields: Record<string, { label: string; description: string }>
}

/**
 * Accumulate running and completed jobs, pruning older runs of the same task type to prevent
 * historical clutter: keep the active running job and the single most recent completed job
 * (last run) for each task. Returns `prev` untouched when nothing changed.
 */
function mergeRunningJobs(prev: CronRun[], entries: CronRun[]): CronRun[] {
  const runningTasks = new Set(entries.map((j) => j.task))
  const runningIds = new Set(entries.map((j) => j.id))
  const filtered = prev.filter((j) => runningIds.has(j.id) || !runningTasks.has(j.task))

  const jobsByTask: Record<string, CronRun[]> = {}
  for (const job of filtered) {
    ;(jobsByTask[job.task] ??= []).push(job)
  }

  const pruned: CronRun[] = []
  for (const taskJobs of Object.values(jobsByTask)) {
    const running = taskJobs.filter((j) => runningIds.has(j.id))
    const completed = taskJobs.filter((j) => !runningIds.has(j.id))
    if (running.length > 0) {
      pruned.push(...running.map((j) => ({ ...j, status: 'running' })))
    }
    if (completed.length > 0) {
      const latestCompleted = completed.reduce((max, job) => (job.id > max.id ? job : max), completed[0])
      pruned.push({ ...latestCompleted, status: 'completed' })
    }
  }

  const prunedIds = new Set(pruned.map((j) => j.id))
  const nextJobs = [
    ...pruned,
    ...entries.filter((j) => !prunedIds.has(j.id)).map((j) => ({ ...j, status: 'running' })),
  ]

  const isUnchanged =
    prev.length === nextJobs.length &&
    prev.every((pj) => {
      const nj = nextJobs.find((j) => j.id === pj.id)
      return nj && nj.status === pj.status && nj.duration_s === pj.duration_s && nj.rows_ingested === pj.rows_ingested
    })

  if (isUnchanged) return prev
  return nextJobs
}

/**
 * Orchestrates all state, data queries, and side-effects for the
 * Logs / Data Management page. Returns the entire bag of values
 * needed by the rendering shell + its section components.
 */
export function useLogsPageState(initialTab?: string) {
  const activeServiceId = useEffectiveServiceId() ?? null
  const bootstrapSettled = useBootstrapSettled()
  const cloudMode = IS_CLOUD_MODE || isCloudMode()
  const queryClient = useQueryClient()
  const [activeTab, setActiveTab] = useQueryState('tab', parseAsString.withDefault(initialTab || 'cron'))
  const provisionalCloudCron = cloudMode && !activeServiceId && !bootstrapSettled && activeTab === 'cron'
  const [isPurgeOpen, setIsPurgeOpen] = useState(false)
  const [taskFilter, setTaskFilter] = useQueryState('task', parseAsString.withDefault('all'))
  const [statusFilter, setStatusFilter] = useQueryState('status', parseAsString.withDefault('all'))
  const [eventFilter, setEventFilter] = useQueryState('event', parseAsString.withDefault('all'))
  const { lines, status: sseStatus, error: sseError, start, stop, reset } = useSSE()
  const [isSSEModalOpen, setIsSSEModalOpen] = useState(false)
  const [isSyncModalOpen, setIsSyncModalOpen] = useState(false)
  const [sseTitle, setSseTitle] = useState('')
  const [sseDescription, setSseDescription] = useState('')
  const [consoleOpen, setConsoleOpen] = useState(false)
  const [selectedConsoleJobId, setSelectedConsoleJobId] = useState<number | string | null>(null)
  const [cronExpanded, setCronExpanded] = useState(false)

  const notifyCronRun = useCallback((run: CronRun) => {
    const taskName = run.task
    const label =
      run.status === 'running'
        ? 'Background Sync Started'
        : run.status === 'error'
          ? 'Background Sync Failed'
          : 'Background Sync Completed'
    const details = [
      taskName,
      run.status !== 'running' && run.rows_ingested != null ? `${formatCount(run.rows_ingested)} rows` : null,
      run.status !== 'running' && run.duration_s != null ? `${run.duration_s.toFixed(1)}s` : null,
    ]
      .filter(Boolean)
      .join(' · ')

    showToastWithAction(`${label} (${details})`, {
      actionLabel: 'View Console Logs',
      kind: run.status === 'error' ? 'error' : run.status === 'running' ? 'info' : 'success',
      durationMs: 8000,
      onAction: () => {
        setSelectedConsoleJobId(run.id)
        setConsoleOpen(true)
      },
    })
  }, [])

  const maxSeenIdRef = React.useRef<number | null>(null)
  const prevServiceIdRef = React.useRef<string | null>(activeServiceId)
  const provisionalCronRunsRef = React.useRef<ProvisionalEntry<CronRunsPayload> | null>(null)
  const provisionalRecentRef = React.useRef<ProvisionalEntry<CronRunsPayload> | null>(null)
  const provisionalScheduleRef = React.useRef<ProvisionalEntry<CronSchedulePayload> | null>(null)
  const provisionalServicePromiseRef = React.useRef<Promise<string | null> | null>(null)

  const abortProvisional = useCallback(() => {
    provisionalCronRunsRef.current?.controller.abort()
    provisionalRecentRef.current?.controller.abort()
    provisionalScheduleRef.current?.controller.abort()
    provisionalCronRunsRef.current = null
    provisionalRecentRef.current = null
    provisionalScheduleRef.current = null
    provisionalServicePromiseRef.current = null
  }, [])

  useEffect(() => abortProvisional, [abortProvisional])

  const { data: status } = useSyncStatus()
  const shareCronLogsAsRecent = activeTab === 'cron' && taskFilter === 'all' && statusFilter === 'all'
  const cronPerPage = cronExpanded ? 500 : 50
  const baseCronLogsKey = queryKeys.admin.cronLogs(activeServiceId, taskFilter, statusFilter)
  const cronLogsQueryKey = cronExpanded ? [...baseCronLogsKey, cronPerPage] : baseCronLogsKey
  const cronParamsKey = JSON.stringify([cronPerPage, taskFilter, statusFilter])
  const baseProvisionalCronKey = queryKeys.admin.cronLogs(null, taskFilter, statusFilter)
  const provisionalCronKey = cronExpanded ? [...baseProvisionalCronKey, cronPerPage] : baseProvisionalCronKey
  const provisionalCronState = activeServiceId
    ? queryClient.getQueryState<CronRunsPayload>(provisionalCronKey)
    : undefined
  const provisionalCronMatchesActive =
    !!activeServiceId &&
    typeof provisionalCronState?.data?.service_id === 'string' &&
    provisionalCronState.data.service_id === activeServiceId
  const provisionalRecentState = activeServiceId
    ? queryClient.getQueryState<CronRunsPayload>(queryKeys.admin.cronLogsRecent(null))
    : undefined
  const provisionalRecentMatchesActive =
    !!activeServiceId &&
    typeof provisionalRecentState?.data?.service_id === 'string' &&
    provisionalRecentState.data.service_id === activeServiceId
  const provisionalScheduleState = activeServiceId
    ? queryClient.getQueryState<CronSchedulePayload>(queryKeys.admin.cronSchedule(null))
    : undefined

  const { data: cronLogs, isLoading: isLoadingCron, isFetching: isFetchingCron } = useQuery({
    queryKey: cronLogsQueryKey,
    initialData: provisionalCronMatchesActive ? provisionalCronState?.data : undefined,
    initialDataUpdatedAt: provisionalCronMatchesActive ? provisionalCronState?.dataUpdatedAt : undefined,
    queryFn: async ({ signal }) => {
      const fetchRuns = (reqSignal: AbortSignal) =>
        unwrapClient(
          client.GET('/api/cron-runs', {
            signal: reqSignal,
            params: {
              query: {
                page: 1,
                per_page: cronPerPage,
                task: taskFilter === 'all' ? undefined : taskFilter,
                status: statusFilter === 'all' ? undefined : statusFilter,
              },
            },
          }),
        ) as Promise<CronRunsPayload>

      if (!activeServiceId) {
        provisionalCronRunsRef.current?.controller.abort()
        const controller = new AbortController()
        const promise = fetchRuns(controller.signal)
        provisionalCronRunsRef.current = { paramsKey: cronParamsKey, controller, promise }
        provisionalServicePromiseRef.current = promise.then(
          (data) => (typeof data?.service_id === 'string' ? data.service_id : null),
          () => null,
        )
        return raceWithAbort(promise, signal)
      }

      const pending = provisionalCronRunsRef.current
      provisionalCronRunsRef.current = null
      if (pending) {
        if (pending.paramsKey !== cronParamsKey) {
          pending.controller.abort()
        } else {
          try {
            const data = await raceWithAbort(pending.promise, signal)
            if (data?.service_id === activeServiceId) return data
          } catch (err) {
            if (signal.aborted) {
              pending.controller.abort()
              throw err
            }
            if (isTerminalAuthError(err)) throw err
          }
        }
      }

      return fetchRuns(signal)
    },
    enabled: (!!activeServiceId || provisionalCloudCron) && activeTab === 'cron',
    refetchInterval: 5 * 60_000,
    refetchIntervalInBackground: false,
    staleTime: 30_000,
  })

  const { data: recentCronsQuery } = useQuery({
    queryKey: queryKeys.admin.cronLogsRecent(activeServiceId),
    initialData: provisionalRecentMatchesActive ? provisionalRecentState?.data : undefined,
    initialDataUpdatedAt: provisionalRecentMatchesActive ? provisionalRecentState?.dataUpdatedAt : undefined,
    queryFn: async ({ signal }) => {
      const fetchRecent = (reqSignal: AbortSignal) =>
        unwrapClient(
          client.GET('/api/cron-runs', {
            signal: reqSignal,
            params: {
              query: {
                page: 1,
                per_page: 10,
                since_id: maxSeenIdRef.current != null ? Math.max(0, maxSeenIdRef.current - 1) : undefined,
              },
            },
          }),
        ) as Promise<CronRunsPayload>

      if (!activeServiceId) {
        provisionalRecentRef.current?.controller.abort()
        const controller = new AbortController()
        const promise = fetchRecent(controller.signal)
        provisionalRecentRef.current = { paramsKey: 'recent', controller, promise }
        return raceWithAbort(promise, signal)
      }

      const pending = provisionalRecentRef.current
      provisionalRecentRef.current = null
      if (pending) {
        try {
          const data = await raceWithAbort(pending.promise, signal)
          if (data?.service_id === activeServiceId) return data
        } catch (err) {
          if (signal.aborted) {
            pending.controller.abort()
            throw err
          }
          if (isTerminalAuthError(err)) throw err
        }
      }

      return fetchRecent(signal)
    },
    enabled: (!!activeServiceId || provisionalCloudCron) && !shareCronLogsAsRecent,
    refetchInterval: 5 * 60_000,
    refetchIntervalInBackground: false,
    staleTime: 15_000,
  })

  const recentCrons = React.useMemo(() => {
    if (shareCronLogsAsRecent) {
      return cronLogs ? { ...cronLogs, entries: (cronLogs.entries || []).slice(0, 10) } : undefined
    }
    return recentCronsQuery
  }, [shareCronLogsAsRecent, cronLogs, recentCronsQuery])

  const runningCrons = React.useMemo(
    () => ({ entries: (recentCrons?.entries || []).filter((e) => e.status === 'running') }),
    [recentCrons?.entries],
  )

  const prevRunningCount = React.useRef(0)
  React.useEffect(() => {
    const count = runningCrons?.entries?.length || 0
    if (prevRunningCount.current > 0 && count < prevRunningCount.current) {
      queryClient.invalidateQueries({ queryKey: queryKeys.admin.cronLogsAll() })
      queryClient.invalidateQueries({ queryKey: queryKeys.admin.status() })
    }
    prevRunningCount.current = count
  }, [runningCrons?.entries?.length, queryClient])

  const [displayedJobs, setDisplayedJobs] = useState<CronRun[]>([])
  const runningEntries = runningCrons?.entries
  const [seenRunningEntries, setSeenRunningEntries] = useState<typeof runningEntries | undefined>(undefined)
  if (runningEntries && runningEntries !== seenRunningEntries) {
    setSeenRunningEntries(runningEntries)
    setDisplayedJobs((prev) => mergeRunningJobs(prev, runningEntries))
  }

  useEffect(() => {
    const prev = prevServiceIdRef.current
    prevServiceIdRef.current = activeServiceId
    const resetTransientState = () => {
      maxSeenIdRef.current = null
      setDisplayedJobs([])
      setSeenRunningEntries(undefined)
    }
    const clearNullCronCache = () => {
      queryClient.removeQueries({ queryKey: queryKeys.admin.cronLogsFor(null) })
      queryClient.removeQueries({ queryKey: queryKeys.admin.cronLogsRecent(null) })
      queryClient.removeQueries({ queryKey: queryKeys.admin.cronSchedule(null) })
    }

    if ((prev && prev !== activeServiceId) || (!activeServiceId && bootstrapSettled)) {
      abortProvisional()
      clearNullCronCache()
      resetTransientState()
    } else if (!prev && activeServiceId) {
      const provisionalEntries = queryClient.getQueriesData<CronRunsPayload>({
        queryKey: queryKeys.admin.cronLogsFor(null),
      })
      const mismatched = provisionalEntries.some(
        ([, data]) => data && data.service_id !== activeServiceId,
      )
      if (mismatched) resetTransientState()
      clearNullCronCache()
    }
  }, [activeServiceId, bootstrapSettled, queryClient, abortProvisional])

  const removeDisplayedJob = useCallback((id: number) => {
    setDisplayedJobs((prev) => prev.filter((j) => j.id !== id))
  }, [])

  useEffect(() => {
    if (!recentCrons?.entries?.length) return
    const maxId = Math.max(...recentCrons.entries.map((e) => e.id))
    const enqueueJob = (run: CronRun) => {
      setDisplayedJobs((prev) => (prev.some((j) => j.id === run.id) ? prev : [...prev, { ...run, status: run.status }]))
      notifyCronRun(run)
    }
    if (maxSeenIdRef.current === null) {
      maxSeenIdRef.current = maxId
      recentCrons.entries.filter((e) => e.status === 'running').forEach(enqueueJob)
      return
    }
    if (maxId > maxSeenIdRef.current) {
      const newRuns = recentCrons.entries.filter((e) => e.id > (maxSeenIdRef.current || 0))
      maxSeenIdRef.current = maxId
      newRuns.forEach(enqueueJob)
    }
  }, [recentCrons?.entries, notifyCronRun])

  if (displayedJobs.length > 0) {
    if (selectedConsoleJobId === null || !displayedJobs.some((j) => j.id === selectedConsoleJobId)) {
      setSelectedConsoleJobId(displayedJobs[0].id)
    }
  } else if (selectedConsoleJobId !== null || consoleOpen) {
    setSelectedConsoleJobId(null)
    setConsoleOpen(false)
  }

  const { data: cronSchedule, isLoading: isLoadingSchedule } = useQuery({
    queryKey: queryKeys.admin.cronSchedule(activeServiceId),
    initialData:
      provisionalCronMatchesActive && provisionalScheduleState?.data !== undefined
        ? provisionalScheduleState.data
        : undefined,
    initialDataUpdatedAt:
      provisionalCronMatchesActive && provisionalScheduleState?.data !== undefined
        ? provisionalScheduleState.dataUpdatedAt
        : undefined,
    queryFn: async ({ signal }) => {
      const fetchSchedule = (reqSignal: AbortSignal) =>
        unwrapClient(client.GET('/api/cron-schedule', { signal: reqSignal })) as Promise<CronSchedulePayload>

      if (!activeServiceId) {
        provisionalScheduleRef.current?.controller.abort()
        const controller = new AbortController()
        const promise = fetchSchedule(controller.signal)
        provisionalScheduleRef.current = { paramsKey: 'schedule', controller, promise }
        return raceWithAbort(promise, signal)
      }

      const pending = provisionalScheduleRef.current
      provisionalScheduleRef.current = null
      const servicePromise = provisionalServicePromiseRef.current
      provisionalServicePromiseRef.current = null
      if (pending) {
        try {
          const [data, resolvedSid] = await raceWithAbort(
            Promise.all([pending.promise, servicePromise ?? Promise.resolve(null)]),
            signal,
          )
          if (resolvedSid === activeServiceId) return data
        } catch (err) {
          if (signal.aborted) {
            pending.controller.abort()
            throw err
          }
          if (isTerminalAuthError(err)) throw err
        }
      }

      return fetchSchedule(signal)
    },
    enabled: (!!activeServiceId || provisionalCloudCron) && activeTab === 'cron',
    staleTime: 10_000,
    refetchInterval: 5 * 60_000,
    refetchIntervalInBackground: false,
  })

  const orderedSchedules = React.useMemo(() => {
    const TASK_PRIORITY: Record<string, number> = {
      log_discovery: 1,
      rum_sync: 2,
      rum_discovery: 2,
      alerts: 3,
      metadata_cleanup: 4,
      full_sync: 5,
      gap_heal: 6,
      ngwaf_sync: 7,
      insights_prewarmer: 8,
    }
    const source = cronSchedule?.schedules ?? []
    const hasNgwaf = !!status?.ngwaf_workspace_id
    const filtered = source.filter((s) => s.task !== 'ngwaf_sync' || hasNgwaf)
    const sorted = [...filtered].sort(
      (a, b) => (TASK_PRIORITY[a.task] ?? 999) - (TASK_PRIORITY[b.task] ?? 999) || a.task.localeCompare(b.task),
    )
    return sorted.map((schedule) => ({
      task: schedule.task,
      activeJob: displayedJobs.find((j) => j.task === schedule.task && j.status === 'running'),
      schedule,
    }))
  }, [cronSchedule?.schedules, displayedJobs, status?.ngwaf_workspace_id])

  const { data: catalog } = useLogFieldsCatalog()
  const catalogMaps = React.useMemo<CatalogMaps>(() => {
    if (!catalog) return { groups: {}, fields: {} }
    const groups: Record<string, { label: string; description: string }> = {}
    const fields: Record<string, { label: string; description: string }> = {}
    catalog.groups?.forEach((g) => {
      groups[g.id === null ? 'null' : String(g.id)] = { label: g.label, description: g.description }
    })
    catalog.fields?.forEach((f) => {
      fields[f.id] = { label: f.label, description: f.description }
    })
    return { groups, fields }
  }, [catalog])

  const { data: auditLogs, isLoading: isLoadingAudit, isFetching: isFetchingAudit } = useQuery({
    queryKey: queryKeys.admin.auditLogs(activeServiceId, eventFilter),
    queryFn: ({ signal }) =>
      unwrapClient(
        client.GET('/api/audit-logs', {
          signal,
          params: { query: { page: 1, per_page: 500, event_type: eventFilter === 'all' ? undefined : eventFilter } },
        }),
      ),
    enabled: !!activeServiceId && activeTab === 'service_history',
    staleTime: 60_000,
  })

  const {
    data: ingestedFiles,
    isLoading: isLoadingIngested,
    isError: isErrorIngested,
    error: ingestedError,
    refetch: refetchIngested,
  } = useQuery({
    queryKey: queryKeys.admin.ingestedFiles(activeServiceId),
    queryFn: ({ signal }) => unwrapClient(client.GET('/api/admin/ingested-files', { signal })),
    enabled: !!activeServiceId && activeTab === 'ingestion',
    staleTime: 60_000,
  })

  const { data: schemaData, isLoading: isLoadingSchema } = useQuery({
    queryKey: queryKeys.admin.schema(activeServiceId),
    queryFn: ({ signal }) => unwrapClient(client.GET('/api/schema', { signal })),
    enabled: !!activeServiceId && activeTab === 'schema',
    staleTime: 60_000,
  })

  const purgeMutation = useMutation({
    mutationFn: async () => {
      await unwrapClient(client.DELETE('/api/cron-runs', {}))
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.admin.cronLogsFor(activeServiceId) })
      queryClient.invalidateQueries({ queryKey: queryKeys.admin.cronLogsRecent(activeServiceId) })
      queryClient.invalidateQueries({ queryKey: queryKeys.admin.cronSchedule(activeServiceId) })
      queryClient.invalidateQueries({ queryKey: queryKeys.lastSync(activeServiceId) })
      setIsPurgeOpen(false)
    },
  })

  const handleTabChange = useCallback(
    (value: string) => {
      void setActiveTab(value)
      if (value === 'storage') {
        queryClient.invalidateQueries({ queryKey: queryKeys.admin.storageTree(activeServiceId) })
      } else if (value === 'raw') {
        queryClient.invalidateQueries({ queryKey: queryKeys.admin.rawTree(activeServiceId) })
      }
    },
    [activeServiceId, queryClient, setActiveTab],
  )

  const loadOlderCronRuns = useCallback(() => setCronExpanded(true), [])

  return {
    activeServiceId,
    provisionalCloudCron,
    activeTab,
    handleTabChange,
    taskFilter,
    setTaskFilter,
    statusFilter,
    setStatusFilter,
    eventFilter,
    setEventFilter,
    sseStatus,
    sseError,
    sseTitle,
    sseDescription,
    setSseTitle,
    setSseDescription,
    lines,
    start,
    stop,
    reset,
    isSSEModalOpen,
    setIsSSEModalOpen,
    isSyncModalOpen,
    setIsSyncModalOpen,
    consoleOpen,
    setConsoleOpen,
    selectedConsoleJobId,
    setSelectedConsoleJobId,
    displayedJobs,
    setDisplayedJobs,
    removeDisplayedJob,
    status,
    cronLogs,
    isLoadingCron,
    isFetchingCron,
    cronExpanded,
    loadOlderCronRuns,
    recentCrons,
    orderedSchedules,
    isLoadingSchedule,
    cronClock: (cronSchedule as { clock?: CronClock | null } | undefined)?.clock ?? null,
    catalogMaps,
    auditLogs,
    isLoadingAudit,
    isFetchingAudit,
    ingestedFiles,
    isLoadingIngested,
    isErrorIngested,
    ingestedError,
    refetchIngested,
    schemaData,
    isLoadingSchema,
    purgeMutation,
    isPurgeOpen,
    setIsPurgeOpen,
  }
}
