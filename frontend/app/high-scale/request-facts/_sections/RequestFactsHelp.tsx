'use client'

import React from 'react'
import { Database, Filter } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const RequestFactsHelp = () => (
  <HelpSection
    intro="Paginated raw request-level fact records queried directly from the ClickHouse distributed cluster for the selected service and time window."
    items={[
      { icon: Filter, color: 'text-blue-500', label: 'Cluster-Wide Filtering', body: 'Narrow results by HTTP status, domain, POP, country, or ingestion batch ID before paging through individual requests.' },
      { icon: Database, color: 'text-emerald-500', label: 'Bounded Pagination', body: 'Uses cursor/page offsets tuned for distributed shard scans so deep request inspection stays responsive on high-volume services.' },
    ]}
  />
)
