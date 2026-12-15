'use client'

import React from 'react'
import { AlertTriangle, Bell, BellOff, CheckCircle2, SlidersHorizontal } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const AlertsSummaryHelp = ({ kind }: { kind: 'Total Rules' | 'Alerting' | 'Healthy (OK)' | 'Muted' }) => {
  const map: Record<typeof kind, { icon: typeof Bell; color: string; intro: string; label: string; body: string }> = {
    'Total Rules': {
      icon: Bell,
      color: 'text-blue-500',
      intro: 'Total configured threshold and anomaly alert rules scoped to the current service filter.',
      label: 'Evaluation Loop',
      body: 'Rules run automatically on each log ingestion interval and can also be tested on demand with Evaluate Now.',
    },
    Alerting: {
      icon: AlertTriangle,
      color: 'text-red-500',
      intro: 'Count of active alert rules currently in an ALERTING state after breaching their configured threshold.',
      label: 'Action Needed',
      body: 'Filter the Configured Alerts table to Alerting to inspect breached thresholds, timestamps, and notification targets.',
    },
    'Healthy (OK)': {
      icon: CheckCircle2,
      color: 'text-emerald-500',
      intro: 'Rules evaluated cleanly within normal operating bounds at the most recent check.',
      label: 'Continuous Coverage',
      body: 'OK rules continue monitoring incoming traffic automatically without firing notifications.',
    },
    Muted: {
      icon: BellOff,
      color: 'text-muted-foreground',
      intro: 'Rules temporarily silenced or disabled from firing external Slack, PagerDuty, or Webhook notifications.',
      label: 'Maintenance Mode',
      body: 'Mute rules during planned maintenance windows and unmute once traffic stabilizes.',
    },
  }
  const cfg = map[kind]
  return <HelpSection intro={cfg.intro} items={[{ icon: cfg.icon, color: cfg.color, label: cfg.label, body: cfg.body }]} />
}

export const ConfiguredAlertsHelp = () => (
  <HelpSection
    intro="List of threshold and anomaly detection rules with live evaluation status, target channels, cooldowns, and edit/delete controls."
    items={[
      { icon: SlidersHorizontal, color: 'text-blue-500', label: 'Filtering & Column Visibility', body: 'Use the All / Alerting / OK / Muted pills to triage active incidents and customize visible columns as needed.' },
      { icon: Bell, color: 'text-emerald-500', label: 'On-Demand Check', body: 'Click Evaluate Now in the page header to immediately run all enabled rules against the latest log window.' },
    ]}
  />
)
