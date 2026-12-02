'use client'

import React from 'react'
import { Database, HardDrive, Layers, Table2 } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const CachedDataHelp = () => (
  <HelpSection
    intro="Combined size and item count across all local browser caches populated while exploring Cloud Parquet windows."
    items={[
      { icon: HardDrive, color: 'text-blue-500', label: 'Zero Server Impact', body: 'This data is strictly a local speed-up copy in your browser; clearing it never modifies server-side Fastly Object Storage.' },
    ]}
  />
)

export const OriginQuotaHelp = () => (
  <HelpSection
    intro="Browser-reported storage usage against this origin's available storage quota (navigator.storage.estimate) and persistence status."
    items={[
      { icon: Database, color: 'text-emerald-500', label: 'Persistent vs. Best-Effort', body: 'Best-effort storage may be evicted automatically by the browser under disk pressure; Persistent requests durable retention.' },
    ]}
  />
)

export const OpfsStoreHelp = () => (
  <HelpSection
    intro="Origin Private File System (OPFS) cache storing downloaded Parquet files locally so repeat queries avoid re-fetching from FOS."
    items={[
      { icon: Database, color: 'text-blue-500', label: 'When OPFS Is Unavailable', body: 'Private browsing modes or older browsers may restrict OPFS, falling back to streaming reads or Cache Storage.' },
    ]}
  />
)

export const CacheStorageHelp = () => (
  <HelpSection
    intro="Standard browser Cache API buckets holding immutable HTTP assets, manifests, or supplementary cached responses."
    items={[
      { icon: Layers, color: 'text-blue-500', label: 'Reclaiming Space', body: 'Use Refresh to re-measure or Clear Browser Cache in the header to drop all local Cache Storage and OPFS entries.' },
    ]}
  />
)

export const StorageBreakdownHelp = () => (
  <HelpSection
    intro="Per-store inventory breaking down each OPFS directory and Cache Storage bucket by identifier, entry count, and byte footprint."
    items={[
      { icon: Table2, color: 'text-emerald-500', label: 'Troubleshooting Quota Warnings', body: 'If a write warning banner appears above, use this table to see which cache store grew largest before clearing.' },
    ]}
  />
)
