'use client'

import React, { useState, useEffect, useRef, useMemo } from 'react'
import { Controller, useForm, useWatch } from 'react-hook-form'
import { zodResolver } from '@hookform/resolvers/zod'
import { z } from 'zod'
import { useQueryClient } from '@tanstack/react-query'
import { formatBytes, PERIOD_LABELS } from "@/lib/utils";
import { allowedLogPeriods, effectiveLogPeriod, RUM_PERIOD_OPTIONS } from '@/lib/serviceDefaults'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Label } from '@/components/ui/label'
import { LabelWithInfo, RetentionSelect } from '@/components/ui/confirm-dialog'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { Switch } from '@/components/ui/switch'
import { Input } from '@/components/ui/input'
import { ArrowRight, Settings2, Sparkles } from 'lucide-react'
import { RumVersionPicker } from '@/components/ProvisionWizard/ProvisionWizard'
import { useOpenGeneration, type SSELine } from '@/hooks/useSSE'
import { SSEActionDialogShell, SSEExecutionSection } from '@/components/SSEModal'
import { adminFetch, queryKeys } from "@/lib/api";
import { invalidateCloudConfigMetadata } from '@/lib/cloud-engine/metadata-cache'
import { useRumStatus } from '@/hooks/useDashboardCards'

export {
  EnableRumDialog,
  DisableRumDialog,
  type EnableRumDialogProps,
  type DisableRumDialogProps,
} from './RumLifecycleDialogs'

const RUM_FIELDS = [
  { name: 'rum_cid', bytes: 12, categories: ['base'] },
  { name: 'fastly_req_id', bytes: 12, categories: ['base'] },
  { name: 'rum_pathname', bytes: 256, categories: ['base'] },
  { name: 'rum_connection_speed', bytes: 10, categories: ['base'] },
  { name: 'rum_trace_id', bytes: 32, categories: ['base'] },
  { name: 'rum_span_id', bytes: 16, categories: ['base'] },
  { name: 'rum_metric_name', bytes: 12, categories: ['vitals', 'performance', 'events'] },
  { name: 'rum_metric_value', bytes: 8, categories: ['vitals', 'performance', 'events'] },
  { name: 'rum_metric_rating', bytes: 18, categories: ['vitals'] },
  { name: 'rum_dns_ms', bytes: 5, categories: ['performance'] },
  { name: 'rum_tcp_ms', bytes: 5, categories: ['performance'] },
  { name: 'rum_tls_ms', bytes: 5, categories: ['performance'] },
  { name: 'rum_ttfb_ms', bytes: 5, categories: ['performance'] },
  { name: 'rum_error_message', bytes: 200, categories: ['errors'] },
  { name: 'rum_error_stack', bytes: 400, categories: ['errors'] },
  { name: 'rum_raw_query', bytes: 800, categories: ['events'] },
  { name: 'rum_body', bytes: 1024, categories: ['events'] },
]

interface RumSettingsDialogProps {
  serviceId: string | null
  open: boolean
  onOpenChange: (open: boolean) => void
  availableVersions: string[]
  currentVersion: string | null
  latestVersion: string | null
  onComplete?: () => void
}

/**
 * Remounts the body on every open so toggles, logs and execution state start fresh
 * without an effect that resets state.
 */
export function RumSettingsDialog(props: RumSettingsDialogProps) {
  const { open } = props
  const generation = useOpenGeneration(open)
  return <RumSettingsDialogBody key={generation} {...props} />
}

/** A stored sample rate (0.01–1) as a whole percentage, or the default when unset. */
const ratePercent = (rate: number | null | undefined, fallback: number) =>
  rate == null ? fallback : Math.min(100, Math.max(1, Math.round(rate * 100)))

const SAMPLE_RATE_FIELDS = [
  ['sample_percent', 'rum-sample-percent', 'Sessions', 'Share of browser sessions that report vitals, performance and events.'],
  ['error_sample_percent', 'rum-error-sample-percent', 'Errors', 'Share of browser sessions that report JavaScript errors.'],
  ['resource_sample_percent', 'rum-resource-sample-percent', 'Resource timing', 'Share of page views that report per-request timings.'],
] as const

const rumSettingsSchema = z.object({
  capture_vitals: z.boolean(),
  capture_performance: z.boolean(),
  capture_errors: z.boolean(),
  capture_events: z.boolean(),
  capture_resources: z.boolean(),
  sample_percent: z.number().min(1).max(100),
  error_sample_percent: z.number().min(1).max(100),
  resource_sample_percent: z.number().min(1).max(100),
  custom_condition: z.string(),
  log_period: z.number().int().min(1).max(3600),
  retention_days: z.number().int().min(0).max(3650),
  selected_version: z.string(),
})

function RumSettingsDialogBody({
  serviceId,
  open,
  onOpenChange,
  availableVersions,
  currentVersion,
  latestVersion,
  onComplete,
}: RumSettingsDialogProps) {
  const queryClient = useQueryClient()
  const [isExecuting, setIsExecuting] = useState(false)
  const form = useForm<z.infer<typeof rumSettingsSchema>>({
    resolver: zodResolver(rumSettingsSchema),
    defaultValues: {
      capture_vitals: true,
      capture_performance: true,
      capture_errors: true,
      capture_events: true,
      capture_resources: true,
      sample_percent: 100,
      error_sample_percent: 100,
      resource_sample_percent: 10,
      custom_condition: '',
      log_period: effectiveLogPeriod(300),
      retention_days: 30,
      selected_version: currentVersion ?? latestVersion ?? availableVersions[0] ?? '',
    },
  })
  const {
    capture_vitals: captureVitals,
    capture_performance: capturePerformance,
    capture_errors: captureErrors,
    capture_events: captureEvents,
    capture_resources: captureResources,
    sample_percent: samplePercent,
    error_sample_percent: errorSamplePercent,
    resource_sample_percent: resourceSamplePercent,
    custom_condition: customCondition,
    selected_version: selectedVersion,
  } = useWatch({ control: form.control }) as z.infer<typeof rumSettingsSchema>

  // Local log lines to show during synchronous settings saving
  const [localLogs, setLocalLogs] = useState<string[]>([])
  const [syncStatus, setSyncStatus] = useState<'idle' | 'streaming' | 'done' | 'error'>('idle')
  const [syncError, setSyncError] = useState<string | null>(null)

  const completedRef = useRef(false)

  // Calculate estimated bytes based on active capture toggles
  const estimatedBytes = useMemo(() => {
    const activeCategories = new Set<string>()
    if (captureVitals) activeCategories.add('vitals')
    if (capturePerformance) activeCategories.add('performance')
    if (captureErrors) activeCategories.add('errors')
    if (captureEvents) activeCategories.add('events')

    if (activeCategories.size > 0) {
      activeCategories.add('base')
    }

    const activeFields = RUM_FIELDS.filter(field =>
      field.categories.some(cat => activeCategories.has(cat))
    )

    if (activeFields.length === 0) return 0

    const fieldBytes = activeFields.reduce((sum, field) => sum + field.bytes, 0)
    const structural = 2 + activeFields.length * 5
    return fieldBytes + structural
  }, [captureVitals, capturePerformance, captureErrors, captureEvents])

  // Fetch full status which includes capture toggles
  const { data: statusData, isLoading: isStatusLoading } = useRumStatus(serviceId, { enabled: open })

  useEffect(() => {
    if (statusData && !statusData.unauthorized && serviceId) {
      form.reset({
        capture_vitals: statusData.capture_vitals ?? true,
        capture_performance: statusData.capture_performance ?? true,
        capture_errors: statusData.capture_errors ?? true,
        capture_events: statusData.capture_events ?? true,
        capture_resources: statusData.capture_resources ?? true,
        sample_percent: ratePercent(statusData.sample_rate, 100),
        error_sample_percent: ratePercent(statusData.error_sample_rate, 100),
        resource_sample_percent: ratePercent(statusData.resource_sample_rate, 10),
        custom_condition: statusData.custom_condition ?? '',
        log_period: effectiveLogPeriod(statusData.log_period ?? 300),
        retention_days: statusData.retention_days ?? 30,
        selected_version: currentVersion ?? latestVersion ?? availableVersions[0] ?? '',
      })
    }
  }, [availableVersions, currentVersion, form, latestVersion, serviceId, statusData])

  const invalidateRumCaches = React.useCallback((sid: string) => {
    void queryClient.invalidateQueries({ queryKey: queryKeys.bootstrap() })
    void queryClient.invalidateQueries({ queryKey: queryKeys.services() })
    void queryClient.invalidateQueries({ queryKey: queryKeys.rumStatus(sid) })
    void queryClient.invalidateQueries({ queryKey: queryKeys.rumVersions(sid) })
    invalidateCloudConfigMetadata()
  }, [queryClient])

  useEffect(() => {
    const terminalDone = syncStatus === 'done'
    const terminalError = syncStatus === 'error'
    if ((terminalDone || terminalError) && !completedRef.current) {
      completedRef.current = true
      if (terminalDone) onComplete?.()
      if (serviceId) invalidateRumCaches(serviceId)
    }
    if (!terminalDone && !terminalError) {
      completedRef.current = false
    }
  }, [syncStatus, onComplete, serviceId, invalidateRumCaches])

  if (!serviceId) return null

  const noVersions = availableVersions.length === 0
  const sampleRatesValid = [samplePercent, errorSamplePercent, resourceSamplePercent].every(
    (percent) => Number.isFinite(percent) && percent >= 1 && percent <= 100,
  )
  const isNoOp = !selectedVersion
  const versionChanged = selectedVersion !== currentVersion

  const handleExecute = async () => {
    if (noVersions || isNoOp || isExecuting) return

    setIsExecuting(true)
    setLocalLogs([])
    setSyncError(null)
    setSyncStatus('streaming')

    try {
      const payload: Record<string, unknown> = {
        capture_vitals: captureVitals,
        capture_performance: capturePerformance,
        capture_errors: captureErrors,
        capture_events: captureEvents,
        capture_resources: captureResources,
        sample_rate: samplePercent / 100,
        error_sample_rate: errorSamplePercent / 100,
        resource_sample_rate: resourceSamplePercent / 100,
        custom_condition: customCondition,
        ...(form.formState.dirtyFields.log_period ? { log_period: form.getValues('log_period') } : {}),
        ...(form.formState.dirtyFields.retention_days ? { retention_days: form.getValues('retention_days') } : {}),
        ...(versionChanged ? { faro_version: selectedVersion } : {}),
      }
      const settingsRes = await adminFetch(`/api/services/${serviceId}/rum/settings`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })

      if (!settingsRes.ok) {
        const errorJson = await settingsRes.json().catch(() => ({}))
        const errorMsg =
          (typeof errorJson.detail === 'object' && errorJson.detail?.error) ||
          (typeof errorJson.detail === 'string' && errorJson.detail) ||
          errorJson.error ||
          'Failed to update RUM settings'
        throw new Error(errorMsg)
      }

      const body = (await settingsRes.json().catch(() => ({}))) as { message?: string }
      if (body.message) {
        setLocalLogs([body.message])
      }
      setSyncStatus('done')
    } catch (err) {
      setSyncStatus('error')
      const errorMsg = err instanceof Error ? err.message : String(err)
      setSyncError(errorMsg || 'An error occurred while updating settings')
      setLocalLogs([errorMsg || 'An error occurred'])
    }
  }

  const displayedLines: SSELine[] = localLogs.map((log, index) => ({
    _id: -1000 - index,
    message: log,
    type: syncStatus === 'error' ? 'error' : 'log',
  }))

  return (
    <SSEActionDialogShell
      open={open}
      onOpenChange={onOpenChange}
      reloadOnDone={false}
      status={syncStatus}
      stopDisabled
      isExecuting={isExecuting}
      titleClassName="text-primary"
      title={
        <>
          <Settings2 className="h-6 w-6 text-primary" />
          RUM Tracking Settings
        </>
      }
      headerRight={
        !isExecuting && !isStatusLoading ? (
          <div className="text-xs font-mono text-muted-foreground bg-muted/50 px-2.5 py-1 rounded-md border shrink-0">
            Est. ~{formatBytes(estimatedBytes)} / line (~{formatBytes(Math.max(1, Math.round(estimatedBytes / 15)))} .zst)
          </div>
        ) : undefined
      }
      executionSection={
        <SSEExecutionSection
          title="Applying RUM Settings"
          subtitle="Configuring capture options and publishing the revised tracking wrapper to Object Storage..."
          lines={displayedLines}
          status={syncStatus}
          error={syncError}
          heightClassName="h-[300px]"
          progressLabel="Task Log"
          doneMessage={
            selectedVersion !== currentVersion
              ? `Faro Web SDK upgraded to v${selectedVersion} and RUM capture settings updated successfully!`
              : "RUM capture settings and tracker JS wrapper updated successfully!"
          }
        />
      }
      confirmButton={
        <Button
          variant="default"
          className="h-10 px-8 font-bold bg-primary hover:bg-primary/90"
          onClick={handleExecute}
          disabled={noVersions || isNoOp || isStatusLoading || !sampleRatesValid}
        >
          Apply Settings
        </Button>
      }
      doneLabel="Close"
      idleOrErrorLabel="Close"
    >
      <div className="p-8 space-y-6">
        <Alert className="border-blue-300 bg-blue-50/60 dark:bg-blue-950/20 text-blue-900 dark:text-blue-300">
          <Sparkles className="h-4 w-4 text-blue-600 dark:text-blue-400" />
          <AlertTitle className="text-sm font-bold">Custom Client-Side Telemetry</AlertTitle>
          <AlertDescription className="text-[13px] ml-1 font-medium mt-1">
            Adjust which classes of browser-side events are unrolled and recorded. Deployed updates apply to newly loaded page sessions instantly.
          </AlertDescription>
        </Alert>

        {/* RUM capture toggles section */}
        <div className="space-y-4 rounded-lg border bg-muted/20 p-5">
          <h4 className="text-xs font-bold uppercase tracking-wider text-muted-foreground">Capture Rules</h4>

          {isStatusLoading ? (
            <div className="text-xs text-muted-foreground animate-pulse py-4 text-center">Loading current settings...</div>
          ) : (
            <div className="space-y-4">
              <div className="flex items-start justify-between gap-4">
                <div className="space-y-1">
                  <Label htmlFor="toggle-vitals" className="text-sm font-semibold leading-none cursor-pointer">Core Web Vitals</Label>
                  <p className="text-xs text-muted-foreground">Track page paint, shift, and response metrics (LCP, CLS, INP, FCP).</p>
                </div>
                <Controller control={form.control} name="capture_vitals" render={({ field }) => (
                  <Switch id="toggle-vitals" checked={field.value} onCheckedChange={field.onChange} size="default" />
                )} />
              </div>

              <div className="flex items-start justify-between gap-4 border-t pt-4">
                <div className="space-y-1">
                  <Label htmlFor="toggle-perf" className="text-sm font-semibold leading-none cursor-pointer">Performance Timings</Label>
                  <p className="text-xs text-muted-foreground">Record navigation timelines and page load/rendering budgets.</p>
                </div>
                <Controller control={form.control} name="capture_performance" render={({ field }) => (
                  <Switch id="toggle-perf" checked={field.value} onCheckedChange={field.onChange} size="default" />
                )} />
              </div>

              <div className="flex items-start justify-between gap-4 border-t pt-4">
                <div className="space-y-1">
                  <Label htmlFor="toggle-errors" className="text-sm font-semibold leading-none cursor-pointer">JavaScript Errors</Label>
                  <p className="text-xs text-muted-foreground">Capture uncaught script exceptions and runtime crash details.</p>
                </div>
                <Controller control={form.control} name="capture_errors" render={({ field }) => (
                  <Switch id="toggle-errors" checked={field.value} onCheckedChange={field.onChange} size="default" />
                )} />
              </div>

              <div className="flex items-start justify-between gap-4 border-t pt-4">
                <div className="space-y-1">
                  <Label htmlFor="toggle-events" className="text-sm font-semibold leading-none cursor-pointer">Custom Events</Label>
                  <p className="text-xs text-muted-foreground">Record standard button clicks, user sessions, and custom events.</p>
                </div>
                <Controller control={form.control} name="capture_events" render={({ field }) => (
                  <Switch id="toggle-events" checked={field.value} onCheckedChange={field.onChange} size="default" />
                )} />
              </div>

              <div className="flex items-start justify-between gap-4 border-t pt-4">
                <div className="space-y-1">
                  <Label htmlFor="toggle-resources" className="text-sm font-semibold leading-none cursor-pointer">Resource Timing</Label>
                  <p className="text-xs text-muted-foreground">
                    Report how long each request served by this service took to reach the browser, matched to its
                    request log line. Sampled per page view below, because every page loads many files.
                  </p>
                </div>
                <Controller control={form.control} name="capture_resources" render={({ field }) => (
                  <Switch id="toggle-resources" checked={field.value} onCheckedChange={field.onChange} size="default" />
                )} />
              </div>

              <div className="grid gap-4 border-t pt-4 sm:grid-cols-3">
                {SAMPLE_RATE_FIELDS.map(([name, id, label, help]) => (
                  <div key={name} className="space-y-1">
                    <Label htmlFor={id} className="text-sm font-semibold leading-none">{label} sampled (%)</Label>
                    <Controller control={form.control} name={name} render={({ field }) => (
                      <Input
                        id={id}
                        type="number"
                        min={1}
                        max={100}
                        step={1}
                        className="h-9 text-xs"
                        value={field.value}
                        onChange={(event) => field.onChange(event.target.valueAsNumber)}
                      />
                    )} />
                    <p className="text-xs text-muted-foreground">{help}</p>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>

        {/* Optional RUM VCL Condition */}
        <div className="space-y-4 rounded-lg border bg-muted/20 p-5">
          <h4 className="text-xs font-bold uppercase tracking-wider text-muted-foreground">RUM Routing Exclusions</h4>
          <div className="space-y-2">
            <div className="space-y-1">
              <Label htmlFor="rum-custom-condition" className="text-sm font-semibold leading-none">
                Optional Log Condition
              </Label>
              <p className="text-xs text-muted-foreground leading-normal">
                An additional VCL condition, AND-ed onto{" "}
                <code>req.url.path == &quot;/rum-beacon&quot;</code>. It is evaluated on the beacon
                request itself, so <strong>a condition on <code>req.url.path</code> can never work</strong> —
                the path is always <code>/rum-beacon</code>, making it either always true (a no-op) or
                always false (which silently disables all RUM logging). The page URL lives in the beacon&apos;s
                POST body, which VCL cannot read; filter by page in the tracker instead. Useful here:
                client, geo, or header predicates, e.g.{" "}
                <code>client.geo.country_code != &quot;US&quot;</code>. Strings must use double quotes.
              </p>
            </div>
            <Controller control={form.control} name="custom_condition" render={({ field }) => (
              <Input
                id="rum-custom-condition"
                placeholder='e.g. req.http.User-Agent !~ "(bot|crawler)"'
                className="h-9 font-mono text-xs mt-2"
                {...field}
              />
            )} />
          </div>
          <div className="grid gap-4 border-t pt-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <LabelWithInfo
                htmlFor="rum-log-period"
                label="RUM Log Period"
                info="How often Fastly flushes RUM beacon logs to Object Storage."
              />
              <Controller control={form.control} name="log_period" render={({ field }) => (
                <Select
                  value={String(effectiveLogPeriod(field.value || 300))}
                  onValueChange={(v) => v && field.onChange(Number(v) || 300)}
                >
                  <SelectTrigger id="rum-log-period" className="h-8 text-xs">
                    <SelectValue>{(val) => PERIOD_LABELS[String(val)] || val}</SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    {allowedLogPeriods(RUM_PERIOD_OPTIONS.map(([val]) => val)).map((val) => {
                      const opt = RUM_PERIOD_OPTIONS.find(([k]) => k === val)
                      return (
                        <SelectItem key={val} value={val} className="text-xs">
                          {opt ? opt[1] : val}
                        </SelectItem>
                      )
                    })}
                  </SelectContent>
                </Select>
              )} />
            </div>
            <div className="space-y-1.5">
              <LabelWithInfo
                htmlFor="rum-retention-days"
                label="RUM Telemetry Retention"
                info="How long RUM telemetry is retained before automatic cleanup."
              />
              <Controller control={form.control} name="retention_days" render={({ field }) => (
                <RetentionSelect
                  id="rum-retention-days"
                  value={String(field.value ?? 30)}
                  onValueChange={(v) => field.onChange(Number(v))}
                  triggerClassName="h-8 text-xs"
                  itemClassName="text-xs"
                />
              )} />
            </div>
          </div>
        </div>

        {/* Version picker section */}
        <div className="space-y-4 border-t pt-5">
          <Controller control={form.control} name="selected_version" render={({ field }) => (
            <RumVersionPicker
              serviceId={serviceId}
              value={field.value || null}
              onChange={(value) => field.onChange(value ?? '')}
              availableVersions={availableVersions}
              currentVersion={currentVersion}
              latestVersion={latestVersion}
            />
          )} />

          {selectedVersion !== currentVersion && (
            <div className="flex items-center justify-center gap-3 rounded-md bg-muted/40 border p-4 text-sm font-mono animate-in fade-in duration-300">
              <span className="text-muted-foreground">{currentVersion ?? 'unpinned'}</span>
              <ArrowRight className="h-4 w-4 text-muted-foreground shrink-0" />
              <span className="font-semibold text-primary">{selectedVersion || '—'}</span>
            </div>
          )}
        </div>
      </div>
    </SSEActionDialogShell>
  )
}
