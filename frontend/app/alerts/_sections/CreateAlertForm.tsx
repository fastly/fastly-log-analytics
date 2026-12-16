'use client'

import React from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useForm, useWatch } from 'react-hook-form'
import { zodResolver } from '@hookform/resolvers/zod'
import { Loader2 } from 'lucide-react'
import { client, extractApiError, queryKeys, unwrapClient } from '@/lib/api'
import { useActiveLogFields, useIsAnalyst } from '@/hooks/useBootstrap'
import { useDebounce } from '@/hooks/useDashboardCards'
import { useServiceStore } from '@/stores/filterStore'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { DialogFooter } from '@/components/ui/dialog'
import { LabelWithInfo } from '@/components/ui/confirm-dialog'
import { showToast, oneOf } from '@/lib/utils'
import { AlertPreview } from './AlertPreview'
import {
  type Alert,
  type AlertChannel,
  type AlertPreviewData,
  type AlertFormValues,
  type ChannelType,
  CATEGORIES,
  EVAL_TYPES,
  EVAL_SCOPES,
  OPERATORS,
  METRICS_BY_CATEGORY,
  ALL_METRICS,
  CATEGORY_OPTIONS,
  SCOPE_OPTIONS,
  EVAL_TYPE_OPTIONS,
  COMP_PERIOD_OPTIONS,
  BASELINE_DAYS_OPTIONS,
  OPERATOR_OPTIONS,
  WINDOW_OPTIONS,
  alertFormSchema,
  LabeledSelect,
  parseStatusCodes,
  AlertChannelsSection,
} from './CreateAlertFormFields'

export function CreateAlertForm({
  initialAlert,
  onSuccess,
}: {
  initialAlert?: Alert | null
  onSuccess: () => void
}) {
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const isAnalyst = useIsAnalyst()
  const { ready: activeFieldsReady, isFieldActive } = useActiveLogFields(activeServiceId)
  const queryClient = useQueryClient()

  const {
    register,
    handleSubmit,
    setValue,
    control,
    formState: { errors, isValid },
  } = useForm<AlertFormValues>({
    resolver: zodResolver(alertFormSchema),
    mode: 'onTouched',
    defaultValues: {
      name: initialAlert?.name || '',
      category: initialAlert?.category ?? 'traffic',
      metric: initialAlert?.metric ?? 'requests',
      evalType: initialAlert?.evaluation_type ?? 'absolute',
      evalScope: initialAlert?.evaluation_scope ?? 'all',
      operator: initialAlert?.operator ?? '>',
      threshold: initialAlert?.threshold?.toString() || '',
      windowMin: initialAlert?.window_min?.toString() || '5',
      compPeriodMin: initialAlert?.comparison_period_min?.toString() || '60',
      statusCodesStr: initialAlert?.status_codes?.join(', ') || '',
      webhookUrl: initialAlert?.webhook_url || '',
      zscoreThreshold: initialAlert?.zscore_threshold?.toString() || '3.0',
      baselinePeriodDays: initialAlert?.baseline_period_days?.toString() || '7',
      alertType:
        (initialAlert as { alert_type?: string } | undefined)?.alert_type || 'standard',
      sloObjective:
        (
          initialAlert as { config?: { slo_objective?: number } } | undefined
        )?.config?.slo_objective?.toString() || '0.999',
      sloMinRequests:
        (
          initialAlert as { config?: { min_requests?: number } } | undefined
        )?.config?.min_requests?.toString() || '100',
    },
  })

  const {
    name,
    category,
    metric,
    evalType,
    evalScope,
    operator,
    threshold,
    windowMin,
    compPeriodMin,
    statusCodesStr,
    webhookUrl,
    zscoreThreshold,
    baselinePeriodDays,
    alertType,
    sloObjective,
    sloMinRequests,
  } = useWatch({ control }) as AlertFormValues

  const missingFields = React.useMemo(() => {
    if (!activeFieldsReady || alertType === 'slo_burn') return []
    const metricReqs: Record<string, string[]> = {
      p95_latency: ['elapsed'],
      hit_rate: ['cache'],
      bandwidth: ['resp_bytes'],
      ttfb: ['ottfb'],
    }
    const reqs = [...(metricReqs[metric] ?? [])]
    if (evalScope === 'edge' || evalScope === 'origin') reqs.push('edge')
    return reqs.filter((f) => !isFieldActive(f))
  }, [activeFieldsReady, alertType, metric, evalScope, isFieldActive])

  const [channels, setChannels] = React.useState<AlertChannel[]>(initialAlert?.channels || [])
  const [newChannelType, setNewChannelType] = React.useState<ChannelType>('slack')
  const [newChannelUrl, setNewChannelUrl] = React.useState('')
  const [lookbackHours, setLookbackHours] = React.useState(24)

  const nameError = errors.name?.message ?? null
  const thresholdError = errors.threshold?.message ?? null

  const handleAddChannel = () => {
    if (!newChannelUrl.trim()) return
    setChannels([...channels, { type: newChannelType, url: newChannelUrl.trim() }])
    setNewChannelUrl('')
  }
  const handleRemoveChannel = (channel: AlertChannel) =>
    setChannels(channels.filter((c) => c !== channel))

  const previewParams = React.useMemo(
    () => ({
      activeServiceId,
      metric,
      category,
      evalType,
      evalScope,
      operator,
      windowMin,
      compPeriodMin,
      statusCodesStr,
      threshold,
      zscoreThreshold,
      baselinePeriodDays,
      lookbackHours,
      alertType,
      sloObjective,
      sloMinRequests,
    }),
    [
      activeServiceId,
      metric,
      category,
      evalType,
      evalScope,
      operator,
      windowMin,
      compPeriodMin,
      statusCodesStr,
      threshold,
      zscoreThreshold,
      baselinePeriodDays,
      lookbackHours,
      alertType,
      sloObjective,
      sloMinRequests,
    ],
  )
  const debouncedPreviewParams = useDebounce(previewParams, 500)

  const parsedSloObj = parseFloat(debouncedPreviewParams.sloObjective || '')
  const parsedSloMinReq = parseInt(debouncedPreviewParams.sloMinRequests || '', 10)
  const sloPreviewInputsValid =
    debouncedPreviewParams.alertType !== 'slo_burn' ||
    (!Number.isNaN(parsedSloObj) &&
      parsedSloObj > 0 &&
      parsedSloObj < 1 &&
      !Number.isNaN(parsedSloMinReq) &&
      parsedSloMinReq >= 1)

  const previewQuery = useQuery<AlertPreviewData | null>({
    queryKey: queryKeys.alertPreview(debouncedPreviewParams),
    enabled: Boolean(debouncedPreviewParams.activeServiceId) && !isAnalyst && sloPreviewInputsValid &&
      missingFields.length === 0 && debouncedPreviewParams === previewParams,
    retry: false,
    queryFn: async () => {
      const p = debouncedPreviewParams
      if (!p.activeServiceId) return null
      const isZ = p.evalType === 'anomaly_zscore'
      const isSlo = p.alertType === 'slo_burn'
      const previewBody = {
        service_id: p.activeServiceId,
        name: 'Preview',
        category: isSlo ? 'reliability' : p.category,
        metric: isSlo ? '5xx_rate' : p.metric,
        evaluation_type: isSlo ? 'absolute' : p.evalType,
        evaluation_scope: isSlo ? 'all' : p.evalScope,
        operator: isZ || isSlo ? '>' : p.operator,
        threshold: isSlo
          ? 0
          : isZ
            ? parseFloat(p.zscoreThreshold) || 3.0
            : parseFloat(p.threshold) || 0,
        window_min: isSlo ? 5 : parseFloat(p.windowMin) || 5,
        comparison_period_min:
          !isSlo && p.evalType !== 'absolute' && !isZ ? parseFloat(p.compPeriodMin) : undefined,
        status_codes: isSlo ? undefined : parseStatusCodes(p.metric, p.statusCodesStr),
        enabled: true,
        zscore_threshold: !isSlo && isZ ? parseFloat(p.zscoreThreshold) || 3.0 : undefined,
        baseline_period_days: !isSlo && isZ ? parseInt(p.baselinePeriodDays) || 7 : undefined,
        ...(isSlo
          ? {
              alert_type: 'slo_burn',
              config: {
                slo_objective: parseFloat(p.sloObjective || ''),
                min_requests: parseInt(p.sloMinRequests || '', 10),
              },
            }
          : {}),
      } as Alert
      const data = await unwrapClient(
        client.POST('/api/alerts/preview', {
          params: { query: { lookback_hours: p.lookbackHours } },
          body: previewBody,
        }),
      )
      return data?.data ?? null
    },
  })

  const handleCategoryChange = (val: string | null) => {
    const next = val ? oneOf(CATEGORIES, val) : undefined
    if (!next) return
    setValue('category', next)
    setValue('metric', METRICS_BY_CATEGORY[next][0].value)
  }

  const handleEvalTypeChange = (val: string | null) => {
    const next = val ? oneOf(EVAL_TYPES, val) : undefined
    if (!next) return
    setValue('evalType', next, { shouldValidate: true })
    if (val === 'anomaly_zscore' || val !== 'absolute') setValue('operator', '>')
  }

  const saveMutation = useMutation({
    mutationFn: async (payload: Alert) => {
      if (initialAlert?.id) {
        await unwrapClient(
          client.PUT('/api/alerts/{alert_id}', {
            params: { path: { alert_id: initialAlert.id } },
            body: payload,
          }),
        )
      } else {
        await unwrapClient(client.POST('/api/alerts/', { body: payload }))
      }
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.alertsAll() })
      onSuccess()
    },
    onError: (error) => {
      console.error('Failed to create alert', error)
      showToast(extractApiError(error) || 'Failed to save alert', 'error')
    },
  })
  const isSaving = saveMutation.isPending

  const handleSave = handleSubmit(async () => {
    if (!activeServiceId) return
    const isSlo = alertType === 'slo_burn'
    const isZ = evalType === 'anomaly_zscore'
    const payload: Alert & { alert_type?: string; config?: Record<string, unknown> } = {
      id: initialAlert?.id,
      service_id: activeServiceId,
      name,
      category: isSlo ? 'reliability' : category,
      metric: isSlo ? '5xx_rate' : metric,
      evaluation_type: isSlo ? 'absolute' : evalType,
      evaluation_scope: isSlo ? 'all' : evalScope,
      operator: isZ || isSlo ? '>' : operator,
      threshold: isSlo ? 0 : isZ ? parseFloat(zscoreThreshold) : parseFloat(threshold),
      window_min: isSlo ? 5 : parseFloat(windowMin) || 5,
      comparison_period_min:
        !isSlo && evalType !== 'absolute' && !isZ ? parseFloat(compPeriodMin) : undefined,
      status_codes: isSlo ? undefined : parseStatusCodes(metric, statusCodesStr),
      webhook_url: webhookUrl || undefined,
      channels,
      zscore_threshold: !isSlo && isZ ? parseFloat(zscoreThreshold) : undefined,
      baseline_period_days: !isSlo && isZ ? parseInt(baselinePeriodDays) : undefined,
      enabled: initialAlert ? initialAlert.enabled : true,
      is_alerting: initialAlert?.is_alerting ?? false,
      alert_type: isSlo ? 'slo_burn' : 'standard',
      config: isSlo
        ? {
            slo_objective: parseFloat(sloObjective || '0.999'),
            min_requests: parseInt(sloMinRequests || '100', 10),
          }
        : undefined,
    }
    await saveMutation.mutateAsync(payload).catch(() => {})
  })

  return (
    <form onSubmit={handleSave} className="flex flex-col overflow-hidden">
      <div className="grid md:grid-cols-2 gap-6 py-4 overflow-y-auto px-1 flex-1">
        <div className="space-y-4 pr-2">
          <div className="grid gap-2">
            <LabelWithInfo
              htmlFor="alert-name"
              label="Alert Name"
              info="A descriptive name for your alert, which will appear in notifications and the dashboard."
            />
            <Input
              id="alert-name"
              placeholder="e.g. High 5xx Error Rate"
              {...register('name')}
              aria-invalid={nameError !== null}
              aria-describedby={nameError ? 'alert-name-error' : undefined}
              required
            />
            {nameError && (
              <p id="alert-name-error" role="alert" className="text-[11px] text-destructive">
                {nameError}
              </p>
            )}
          </div>

          <LabeledSelect
            label="Alert Type"
            info="Choose Standard or SLO Burn Rate Alert."
            value={alertType || 'standard'}
            onValueChange={(v) => setValue('alertType', v || 'standard', { shouldValidate: true })}
            options={[
              { value: 'standard', label: 'Standard Alert' },
              { value: 'slo_burn', label: 'SLO Burn Rate Alert' },
            ]}
          />

          {alertType === 'slo_burn' ? (
            <div className="grid grid-cols-2 gap-4">
              <div className="space-y-1">
                <LabelWithInfo label="SLO Objective" info="e.g. 0.999 for 99.9%." />
                <Input {...register('sloObjective')} type="number" step="0.0001" min="0" max="1" />
                {errors.sloObjective?.message && (
                  <p role="alert" className="text-[11px] text-destructive">
                    {errors.sloObjective.message}
                  </p>
                )}
              </div>
              <div className="space-y-1">
                <LabelWithInfo label="Min Requests" info="Minimum requests in the window." />
                <Input {...register('sloMinRequests')} type="number" min="1" />
                {errors.sloMinRequests?.message && (
                  <p role="alert" className="text-[11px] text-destructive">
                    {errors.sloMinRequests.message}
                  </p>
                )}
              </div>
            </div>
          ) : (
            <>
              <div className="grid grid-cols-2 gap-4">
                <LabeledSelect
                  label="Category"
              info="Groups alerts logically. Does not affect evaluation logic."
              value={category}
              onValueChange={handleCategoryChange}
              options={CATEGORY_OPTIONS}
            />
            <LabeledSelect
              label="Metric"
              info="The specific data point to measure. Rate metrics represent a percentage of total traffic."
              value={metric}
              onValueChange={(v) => {
                const m = v ? oneOf(ALL_METRICS, v) : undefined
                if (m) setValue('metric', m)
              }}
              options={METRICS_BY_CATEGORY[category]}
            />
          </div>

          {missingFields.length > 0 && (
            <p className="text-[11px] text-amber-600 dark:text-amber-400">
              Disabled log field{missingFields.length > 1 ? 's' : ''}: {missingFields.join(', ')}. Enable{' '}
              {missingFields.length > 1 ? 'them' : 'it'} in Log Settings so this alert can evaluate.
            </p>
          )}

          {(metric === 'specific_status' || metric === 'specific_status_rate') && (
            <div className="grid gap-2 p-3 bg-muted/30 rounded-md border border-border/50">
              <LabelWithInfo
                htmlFor="status-codes"
                label="HTTP Status Codes"
                info="Enter one or more HTTP status codes (e.g., 503, 504) to match exactly against the log status field."
              />
              <Input
                id="status-codes"
                placeholder="e.g. 503, 504"
                {...register('statusCodesStr')}
                required
              />
              <p className="text-[10px] text-muted-foreground">
                Comma-separated list of HTTP status codes to track.
              </p>
            </div>
          )}

          <div className="grid grid-cols-2 gap-4">
            <LabeledSelect
              label="Evaluation Scope"
              info="Restricts the alert to a specific traffic scope. 'Edge Only' filters for edge responses. 'Origin Only' filters for requests that went to your origin."
              value={evalScope}
              onValueChange={(v) => {
                const sc = v ? oneOf(EVAL_SCOPES, v) : undefined
                if (sc) setValue('evalScope', sc)
              }}
              options={SCOPE_OPTIONS}
            />
            <LabeledSelect
              label="Evaluation Type"
              info={
                <>
                  <b>Absolute</b> triggers if the value crosses a hard limit.
                  <br />
                  <br />
                  <b>Relative</b> compares the current window to the <i>exact same duration</i>{' '}
                  in the past (the baseline).
                </>
              }
              value={evalType}
              onValueChange={handleEvalTypeChange}
              options={EVAL_TYPE_OPTIONS}
            />
          </div>

          {evalType !== 'absolute' && evalType !== 'anomaly_zscore' && (
            <div className="grid gap-2 p-3 bg-muted/30 rounded-md border border-border/50">
              <LabeledSelect
                label="Baseline Comparison Period"
                info="How far back to look for the baseline. If comparing the last 5m to 1 hour ago, it measures against the 5-minute window that ended 60 minutes ago."
                value={compPeriodMin}
                onValueChange={(v) => v && setValue('compPeriodMin', v)}
                options={COMP_PERIOD_OPTIONS}
              />
              <p className="text-[10px] text-muted-foreground">
                Alert will compare the current window to the exact same window this duration ago.
              </p>
            </div>
          )}

          {evalType === 'anomaly_zscore' ? (
            <div className="grid grid-cols-2 gap-4 border-t pt-4">
              <div className="grid gap-2">
                <LabelWithInfo
                  htmlFor="zscore-threshold"
                  label="Z-Score Threshold"
                  info="How many standard deviations above the rolling hourly baseline the current window must be to trigger. Standard value is 3.0."
                />
                <Input
                  id="zscore-threshold"
                  type="number"
                  step="0.1"
                  min="0"
                  placeholder="e.g. 3.0"
                  {...register('zscoreThreshold')}
                  required
                />
              </div>
              <LabeledSelect
                label="Baseline Period (Days)"
                info="The length of the rolling historical baseline period to compute standard deviation and mean over."
                value={baselinePeriodDays}
                onValueChange={(v) => v && setValue('baselinePeriodDays', v)}
                options={BASELINE_DAYS_OPTIONS}
              />
            </div>
          ) : (
            <div className="grid grid-cols-2 gap-4 border-t pt-4">
              <LabeledSelect
                label="Operator"
                info="The mathematical condition to trigger the alert."
                value={operator}
                onValueChange={(v) => {
                  const op = v ? oneOf(OPERATORS, v) : undefined
                  if (op) setValue('operator', op)
                }}
                options={OPERATOR_OPTIONS}
              />
              <div className="grid gap-2">
                <LabelWithInfo
                  htmlFor="threshold"
                  label={`Threshold ${evalType !== 'absolute' || metric.endsWith('_rate') ? '(%)' : ''}`}
                  info="The numeric value to breach. For rate/relative metrics, this is a percentage."
                />
                <Input
                  id="threshold"
                  type="number"
                  step="any"
                  placeholder={
                    evalType !== 'absolute' ? 'e.g. 50 (for 50% increase)' : 'e.g. 100'
                  }
                  {...register('threshold')}
                  aria-invalid={thresholdError !== null}
                  aria-describedby={thresholdError ? 'threshold-error' : undefined}
                  required
                />
                {thresholdError && (
                  <p id="threshold-error" role="alert" className="text-[11px] text-destructive">
                    {thresholdError}
                  </p>
                )}
              </div>
            </div>
          )}

          <LabeledSelect
            htmlFor="window"
            label="Evaluation Window"
            info="The length of time to aggregate data over before evaluating the threshold. A longer window prevents flapping on brief spikes."
            value={windowMin}
            onValueChange={(v) => v && setValue('windowMin', v)}
            options={WINDOW_OPTIONS}
          />
          </>
          )}

          <AlertChannelsSection
            channels={channels}
            newChannelType={newChannelType}
            setNewChannelType={setNewChannelType}
            newChannelUrl={newChannelUrl}
            setNewChannelUrl={setNewChannelUrl}
            handleAddChannel={handleAddChannel}
            handleRemoveChannel={handleRemoveChannel}
          />

          <div className="grid gap-2 border-t pt-4">
            <LabelWithInfo
              htmlFor="webhook"
              label="Legacy Webhook URL (Optional / Prefer Channels)"
              info="Legacy single-destination webhook URL. Use Alert Notification Channels above instead for flexible multi-destination routing."
            />
            <Input
              id="webhook"
              placeholder="https://hooks.slack.com/services/..."
              {...register('webhookUrl')}
            />
            <p className="text-[10px] text-muted-foreground italic">
              Legacy fallback endpoint. We recommend using the dedicated notification channels
              configured above.
            </p>
          </div>
        </div>

        {missingFields.length === 0 && (
          <AlertPreview
            previewData={debouncedPreviewParams === previewParams ? previewQuery.data ?? null : null}
            isPreviewLoading={previewQuery.isFetching || debouncedPreviewParams !== previewParams}
            lookbackHours={lookbackHours}
            setLookbackHours={setLookbackHours}
            metric={alertType === 'slo_burn' ? '5xx_rate' : metric}
            evalType={alertType === 'slo_burn' ? 'absolute' : evalType}
            threshold={
              alertType === 'slo_burn'
                ? String(14.4 * (1 - (parseFloat(sloObjective || '0.999') || 0.999)) * 100)
                : evalType === 'anomaly_zscore'
                  ? zscoreThreshold
                  : threshold
            }
          />
        )}
      </div>

      <DialogFooter className="pt-4 mt-auto border-t">
        <Button type="button" variant="outline" onClick={onSuccess}>
          Cancel
        </Button>
        <Button
          type="submit"
          disabled={isSaving || !isValid}
          title={!isValid ? 'Fill in Name and Threshold to enable submit.' : undefined}
        >
          {isSaving ? <Loader2 className="w-4 h-4 mr-2 animate-spin" /> : null}
          {initialAlert ? 'Save Changes' : 'Create Alert'}
        </Button>
      </DialogFooter>
    </form>
  )
}
