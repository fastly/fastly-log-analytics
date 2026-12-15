'use client'

import type { components } from '@/types/api.generated'
import {
  INPROCESS_SCHEDULE_COLUMNS,
  INPROCESS_ACTIVE_COLUMNS,
  InProcessSchedulesSection,
  type InProcessScheduleEntry,
  type InProcessActiveRun,
} from './QueueWorkerAndSchedulePanels'

export type LedgerEntry = components['schemas']['IngestLedgerEntry']
export const VALID_LEDGER_STATUSES = [
  'discovered',
  'claimed',
  'appended',
  'archived',
  'acknowledged',
  'source_deleted',
  'source_missing',
] as const

export type LedgerStatusFilter = 'problem' | 'all' | (typeof VALID_LEDGER_STATUSES)[number]

export {
  INPROCESS_SCHEDULE_COLUMNS,
  INPROCESS_ACTIVE_COLUMNS,
  InProcessSchedulesSection,
  type InProcessScheduleEntry,
  type InProcessActiveRun,
}
