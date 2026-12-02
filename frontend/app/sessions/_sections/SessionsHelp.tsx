'use client'

import React from 'react'
import { Activity, AlertTriangle, BarChart3, Clock, Film, Gauge, Layers, Shield, Wifi } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const SessionsScoringControlsHelp = () => (
  <HelpSection
    intro="Filter and tune behavioral session detection thresholds across edge and shield traffic."
    items={[
      { icon: AlertTriangle, color: 'text-amber-500', label: 'Flagged & Streaming Toggles', body: 'Restrict the table to sessions exceeding heuristic risk thresholds or sessions carrying CMCD/HLS/DASH video streaming telemetry.' },
      { icon: Gauge, color: 'text-blue-500', label: 'Dynamic Thresholds', body: 'Override minimum request volume and minimum 4xx error rate on the fly to surface high-volume scrapers or credential-stuffing bursts.' },
    ]}
  />
)

export const SessionsTableHelp = () => (
  <HelpSection
    intro="Aggregated client sessions grouped within a shared time window, showing volume, error ratios, TLS/bot signals, and behavioral labels."
    items={[
      { icon: Shield, color: 'text-amber-500', label: 'Behavioral Scoring & Labeling', body: 'Click any row to open the full request trace, or use the inline flag action to record benign/malicious labels for evaluator scoring.' },
      { icon: Film, color: 'text-blue-500', label: 'Streaming Sessions', body: 'Sessions with CMCD telemetry display playback bitrate and rebuffer links directly into the Stream Detail analyzer.' },
    ]}
  />
)

export const SessionDetailTraceHelp = () => (
  <HelpSection
    intro="Chronological request waveform and error/recovery breakdown across edge and shield hops for this session."
    items={[
      { icon: Activity, color: 'text-blue-500', label: 'Waveform & Scope Filters', body: 'Use the First HTTP Error, Later 2xx Recovery, and Slowest Request buttons to jump straight to failure points or tail latency spikes.' },
    ]}
  />
)

export const SessionDetailClientHelp = () => (
  <HelpSection
    intro="Observed client network identity (masked or raw IP, JA4 TLS fingerprint, User-Agent, country, and ASN) plus edge/shield request split."
    items={[
      { icon: Shield, color: 'text-emerald-500', label: 'Pivot to Dashboard', body: 'Click any unmasked identifier to open the main Dashboard pre-filtered to that IP, JA4 fingerprint, or User-Agent.' },
    ]}
  />
)

export const SessionDetailRecordsHelp = () => (
  <HelpSection
    intro="Individual HTTP request records captured for this session (up to the detail cap shown when partial-data notice appears)."
    items={[
      { icon: Clock, color: 'text-blue-500', label: 'Edge Only Filter', body: 'Toggle Edge only to hide shield-hop duplicates when diagnosing client-facing response statuses and elapsed times.' },
    ]}
  />
)

export const StreamTimelineHelp = () => (
  <HelpSection
    intro="Correlates adaptive bitrate ladder changes (left axis) against player buffer depth in milliseconds (right axis)."
    items={[
      { icon: Activity, color: 'text-blue-500', label: 'Reading Drops & Rebuffers', body: 'Red dashed vertical markers flag buffer starvation events; look for throughput drops right before a downward bitrate step.' },
    ]}
  />
)

export const StreamStatHelp = ({ metric }: { metric: 'Duration' | 'Avg Bitrate' | 'Top Bitrate' | 'Utilization' | 'Rebuffers' | 'Startup Time' | 'Buffer Health' }) => {
  const descriptions: Record<typeof metric, [string, string]> = {
    Duration: ['Total span between the first and last recorded request in this playback session.', 'Pair with segment counts to distinguish short seeks/bounces from full viewing sessions.'],
    'Avg Bitrate': ['Mean encoded media bitrate reported across video segments (cmcd_br) in kbps.', 'Compares realized quality against the highest ladder tier in Top Bitrate.'],
    'Top Bitrate': ['Peak encoded bitrate requested or available via CMCD top-bitrate hints (cmcd_tb).', 'Sets the 100% reference ceiling for Utilization.'],
    Utilization: ['Ratio of Avg Bitrate to Top Bitrate expressed as a percentage.', 'Sustained values well below 80% indicate bandwidth constraints or conservative ABR adaptation.'],
    Rebuffers: ['Count of segments reporting buffer starvation (cmcd_bs=true).', 'Any non-zero count reflects visible playback stalls experienced by the viewer.'],
    'Startup Time': ['Elapsed time from the initial request to the first delivered video segment.', 'High values often trace back to slow manifest fetches or cold origin misses.'],
    'Buffer Health': ['Percentage of segments reporting positive client buffer length (> 0 ms).', 'Values near 100% indicate smooth headroom; drops warn of impending stalls.'],
  }
  const [intro, body] = descriptions[metric]
  return <HelpSection intro={intro} items={[{ icon: Film, color: 'text-blue-500', label: 'How to Interpret', body }]} />
}

export const StreamBitrateHelp = () => (
  <HelpSection
    intro="Segment distribution across encoded bitrate tiers along with total ABR upshift and downshift transitions."
    items={[
      { icon: Gauge, color: 'text-emerald-500', label: 'ABR Stability', body: 'Frequent upshifts and downshifts paired with low top-tier share suggest borderline network throughput or congestion.' },
    ]}
  />
)

export const StreamBufferHelp = () => (
  <HelpSection
    intro="Histogram of client buffer depth (cmcd_bl) bucketed from empty/starved (red) through low headroom (< 2s, amber) to healthy levels."
    items={[
      { icon: BarChart3, color: 'text-amber-500', label: 'Stall Risk', body: 'A heavy tail in 0 (empty) or < 2s means the player is operating with minimal resilience against transient network jitter.' },
    ]}
  />
)

export const StreamNetworkHelp = () => (
  <HelpSection
    intro="Measured throughput estimates (cmcd_mtp) and round-trip times over the playback timeline, tagged with serving Fastly POPs."
    items={[
      { icon: Wifi, color: 'text-blue-500', label: 'Throughput vs. RTT', body: 'Inverse spikes — falling throughput coinciding with rising RTT or a POP switch — pinpoint transport bottlenecks.' },
    ]}
  />
)

export const StreamContentHelp = () => (
  <HelpSection
    intro="Breakdown of CMCD object types (video, audio, init segments, manifests) and Content IDs fetched during the session."
    items={[
      { icon: Layers, color: 'text-blue-500', label: 'Multi-Rendition Traffic', body: 'Shows the mix of init vs media segments; high manifest/init share can explain slow startup or mid-stream stalls.' },
    ]}
  />
)

export const StreamStarvationHelp = () => (
  <HelpSection
    intro="Exact requests where the media player flagged buffer starvation (cmcd_bs=true), including timestamp, bitrate, buffer ms, throughput, and URL."
    items={[
      { icon: AlertTriangle, color: 'text-red-500', label: 'Pinpointing Failed Segments', body: 'Inspect URLs and throughput at the moment of starvation to see whether a slow cache miss or sudden bandwidth drop triggered the stall.' },
    ]}
  />
)
