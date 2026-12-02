'use client'

import React from 'react'
import { Database, Play, Table2, Terminal } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const QueryEditorHelp = () => (
  <HelpSection
    intro="Interactive query builder supporting Structured visual filters or Raw SQL over either HTTP edge logs or RUM beacons."
    items={[
      { icon: Terminal, color: 'text-blue-500', label: 'Structured vs. Raw SQL', body: 'Switch between Structured point-and-click filters and free-form SELECT / GROUP BY SQL; presets load common triage queries.' },
      { icon: Database, color: 'text-emerald-500', label: 'Query Plan & Row Caps', body: 'Enable Explain to inspect ClickHouse/DuckDB execution plans and adjust Max Rows to balance result depth against response speed.' },
    ]}
  />
)

export const QueryResultsHelp = () => (
  <HelpSection
    intro="Tabular query output from the active engine with sortable columns and one-click CSV export."
    items={[
      { icon: Table2, color: 'text-blue-500', label: 'Reading & Exporting', body: 'Click column headers in Structured mode to re-sort, or use Export CSV in the toolbar to download the returned row set.' },
      { icon: Play, color: 'text-emerald-500', label: 'Drill-Down Workflow', body: 'Filter first in Structured mode, then switch to Raw SQL to customize projections or aggregations starting from the generated query.' },
    ]}
  />
)
