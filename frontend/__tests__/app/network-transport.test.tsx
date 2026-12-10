import React from 'react'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it } from 'vitest'
import { TransportSection } from '@/app/network/_sections/TransportSection'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'

afterEach(() => setCloudModeRuntime(false))

describe('Transport retransmission metric explanation', () => {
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
