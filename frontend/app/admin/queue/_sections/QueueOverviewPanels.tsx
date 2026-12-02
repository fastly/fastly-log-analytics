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
export type LedgerStatusFilter =
  | 'problem'
  | 'all'
  | 'dead_letter'
  | 'quarantined'
  | 'discovered'
  | 'claimed'
  | 'committed'

export const VALID_LEDGER_STATUSES = [
  'discovered',
  'claimed',
  'committed',
  'quarantined',
  'dead_letter',
] as const

export {
  INPROCESS_SCHEDULE_COLUMNS,
  INPROCESS_ACTIVE_COLUMNS,
  InProcessSchedulesSection,
  type InProcessScheduleEntry,
  type InProcessActiveRun,
}
