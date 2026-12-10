import React from 'react'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it } from 'vitest'
import { TransportSection } from '@/app/network/_sections/TransportSection'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { parquetWriteBuffer } from 'hyparquet-writer'
import { NETWORK_RESIDUAL } from '@/lib/cloud-engine/network-residual'
import { transportFromRollup } from '@/lib/cloud-engine/network-rollup'

afterEach(() => setCloudModeRuntime(false))

describe('Transport retransmission metric explanation', () => {
  it.each([true, false])('does not describe current settings as historical proof in Cloud=%s', async (cloud) => {
    setCloudModeRuntime(cloud)
    const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000)
    await accumulator.add(parquetWriteBuffer({
      columnData: [
        { name: 'timestamp', type: 'TIMESTAMP', data: [new Date(1)] },
        { name: 'tcp_rtt', type: 'INT64', data: [BigInt(10000)] },
      ],
    }))
    const transport = transportFromRollup({
      rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000,
    }, [])
    if (!transport || transport.bandwidth_bytes == null) throw new Error('Expected transport data')
    if (transport.tcp_rtt_p50_ms == null) throw new Error('Expected historical RTT')
    expect(transport.missing_fields).toContain('tcp_rtt')
    render(<TransportSection externalData={{ ...transport, bandwidth_bytes: transport.bandwidth_bytes }} />)
    expect(screen.getByText(transport.tcp_rtt_p50_ms.toFixed(1))).toBeVisible()
    const banner = screen.getByTestId('missing-transport-fields-banner')
    expect(banner).toHaveTextContent('Transport fields may be disabled or lack data')
    expect(banner).not.toHaveTextContent('not logged')
    expect(banner).toHaveTextContent('Historical availability depends on the selected time range')
  })

  it.each([true, false])('describes the actual denominator in Cloud=%s', async (cloud) => {
    setCloudModeRuntime(cloud)
    render(<TransportSection />)
    expect(screen.getByText(cloud ? 'TCP requests with retransmissions' : 'Requests with recorded retransmissions')).toBeVisible()
    await userEvent.click(screen.getAllByRole('button', { name: 'About this metric' })[1])
    expect(await screen.findByText(cloud
      ? /Percentage of TCP requests with a positive retransmission delta/
      : /as a percentage of all requests in the selected sample/)).toBeVisible()
    if (cloud) {
      expect(screen.getByText(/QUIC requests are excluded/)).toBeVisible()
      expect(screen.getByText(/proven unsampled traffic/)).toBeVisible()
    } else {
      expect(screen.getByText(/including requests with missing counters or unknown transport/)).toBeVisible()
    }
    expect(screen.queryByText(/^Percentage of TCP segments retransmitted/)).not.toBeInTheDocument()
  })
})
