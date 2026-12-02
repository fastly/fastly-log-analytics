import { QueryClient } from '@tanstack/react-query'
import { describe, expect, it } from 'vitest'
import { invalidateLogFieldQueries, queryKeys } from '@/lib/apiQueryKeys'

describe('queryKeys', () => {
  it('preserves service and bootstrap invalidation prefixes', () => {
    expect(queryKeys.rumStatusAll()).toEqual(['rum-status'])
    expect(queryKeys.scoringStatusAll()).toEqual(['scoring-status'])
    expect(queryKeys.serviceLogFields('svc-1')).toEqual(['services', 'svc-1', 'fields'])
    expect(queryKeys.serviceLoggingSettings('svc-1')).toEqual(['services', 'svc-1', 'logging-settings'])
    expect(queryKeys.cmcdAll()).toEqual(['cmcd'])
  })

  it('preserves scoring key segment order and prefix keys', () => {
    expect(queryKeys.casebooksAll()).toEqual(['casebooks'])
    expect(queryKeys.casebooks('svc-1')).toEqual(['casebooks', 'svc-1'])
    expect(queryKeys.scoring.cloudOperationalLogging()).toEqual(['cloud-operational-logging'])
    expect(queryKeys.scoring.analyticsComposite('svc-1')).toEqual(['scoring-analytics-composite', 'svc-1'])
    expect(queryKeys.scoring.configComposite('svc-1')).toEqual(['scoring-config-composite', 'svc-1'])
    expect(queryKeys.scoring.health('svc-1', 24)).toEqual(['scoring-health', 'svc-1', 24])
    expect(queryKeys.scoring.topFlagged('svc-1', 24)).toEqual(['scoring-top-flagged', 'svc-1', 24])
    expect(queryKeys.scoring.topFlaggedFor('svc-1')).toEqual(['scoring-top-flagged', 'svc-1'])
    expect(queryKeys.scoring.scoreDistribution('svc-1', 24)).toEqual(['scoring-score-dist', 'svc-1', 24])
    expect(queryKeys.scoring.latencyTimeseries('svc-1', 24)).toEqual(['scoring-latency-timeseries', 'svc-1', 24])
    expect(queryKeys.scoring.compliance('svc-1', 24)).toEqual(['scoring-compliance', 'svc-1', 24])
    expect(queryKeys.scoring.evaluation('svc-1')).toEqual(['scoring-evaluation', 'svc-1'])
    expect(queryKeys.scoring.curves('svc-1')).toEqual(['scoring-curves', 'svc-1'])
    expect(queryKeys.scoring.evaluationPerReason('svc-1')).toEqual(['scoring-evaluation-per-reason', 'svc-1'])
    expect(queryKeys.scoring.perReasonAuc('svc-1')).toEqual(['scoring-per-reason-auc', 'svc-1'])
    expect(queryKeys.scoring.thresholdPreview('svc-1', 75, 24)).toEqual(['scoring-threshold-preview', 'svc-1', 75, 24])
    expect(queryKeys.scoring.thresholdPreviewFor('svc-1')).toEqual(['scoring-threshold-preview', 'svc-1'])
    expect(queryKeys.scoring.thresholdCommitted('svc-1')).toEqual(['scoring-threshold-committed', 'svc-1'])
    expect(queryKeys.scoring.enforceThreshold('svc-1')).toEqual(['scoring-enforce-threshold', 'svc-1'])
    expect(queryKeys.scoring.enforceStatusCode('svc-1')).toEqual(['scoring-enforce-status-code', 'svc-1'])
    expect(queryKeys.scoring.l2Enforce('svc-1')).toEqual(['scoring-l2-enforce', 'svc-1'])
    expect(queryKeys.scoring.excludeRegex('svc-1')).toEqual(['scoring-exclude-regex', 'svc-1'])
    expect(queryKeys.scoring.matrixVersions('svc-1')).toEqual(['scoring-matrix-versions', 'svc-1'])
    expect(queryKeys.scoring.audit('svc-1', 50)).toEqual(['scoring-audit', 'svc-1', 50])
    expect(queryKeys.scoring.auditFor('svc-1')).toEqual(['scoring-audit', 'svc-1'])
    expect(queryKeys.scoring.sessionEvents('svc-1', 'session-1')).toEqual(['scoring-session-events', 'svc-1', 'session-1'])
    expect(queryKeys.scoring.status('svc-1')).toEqual(['scoring-status', 'svc-1'])
    expect(queryKeys.scoring.byPrefix('scoring-fail-open-breakdown', 'svc-1')).toEqual([
      'scoring-fail-open-breakdown',
      'svc-1',
    ])
  })
})

describe('invalidateLogFieldQueries', () => {
  it('refreshes everything derived from the log field settings, bootstrap included, and nothing else', () => {
    const client = new QueryClient()
    const keys = {
      bootstrap: queryKeys.bootstrap(),
      services: queryKeys.services(),
      customFields: ['custom-fields', 'svc-1'],
      catalog: queryKeys.logFieldsCatalog('svc-1'),
      unrelated: ['assets', 'aggregates', 'svc-1'],
    }
    for (const key of Object.values(keys)) client.setQueryData(key, { seeded: true })

    invalidateLogFieldQueries(client, 'svc-1')

    const invalidated = (key: readonly unknown[]) => client.getQueryState(key)?.isInvalidated
    expect(invalidated(keys.bootstrap)).toBe(true)
    expect(invalidated(keys.services)).toBe(true)
    expect(invalidated(keys.customFields)).toBe(true)
    expect(invalidated(keys.catalog)).toBe(true)
    expect(invalidated(keys.unrelated)).toBe(false)
  })
})
