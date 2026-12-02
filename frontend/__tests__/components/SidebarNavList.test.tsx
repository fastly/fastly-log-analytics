import React from 'react'
import { act, fireEvent, render, screen } from '@testing-library/react'
import { hydrateRoot } from 'react-dom/client'
import { renderToString } from 'react-dom/server'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { Activity, Radio, Settings, Users } from 'lucide-react'
import { redirect, type useRouter } from 'next/navigation'
import Home from '@/app/page'
import { SidebarNavList } from '@/components/AppLayoutChrome'
import { useFilterStore } from '@/stores/filterStore'
import { partial } from '@/__tests__/helpers/page-smoke'

vi.mock('next/navigation', () => ({
  usePathname: () => window.location.pathname,
  useSearchParams: () => new URLSearchParams(window.location.search),
  useRouter: () => ({}),
  redirect: vi.fn(),
}))

const start = '2026-11-05T12:00:00Z'
const end = '2026-11-06T12:00:00Z'
const filters = JSON.stringify({ status: { mode: 'exclude', values: ['503'] } })

function renderNavigation(href: string, activeServiceId?: string | null) {
  const router = partial<ReturnType<typeof useRouter>>({ prefetch: vi.fn() })
  const view = render(
    <div onClickCapture={event => {
      const link = (event.target as Element).closest('a')
      if (!link) return
      event.preventDefault()
      window.history.pushState({}, '', link.href)
    }}>
      <SidebarNavList
        items={[{ name: 'Analytics', href, icon: Activity }]}
        ariaLabel="Primary"
        pathname={window.location.pathname}
        activeServiceId={activeServiceId}
        router={router}
      />
    </div>,
  )
  return { ...view, router, link: screen.getByRole('link', { name: 'Analytics' }) }
}

beforeEach(() => {
  window.history.replaceState({}, '', '/dashboard')
  useFilterStore.getState().resetAll()
})

describe('canonical sidebar navigation', () => {
  it.each(['/dashboard', '/origin'])('preserves the selected absolute window and filters when clicking %s', href => {
    const params = new URLSearchParams({ service: 'url-service', start_time: start, end_time: end, filters })
    window.history.replaceState({}, '', `/dashboard?${params}`)
    const { link, router } = renderNavigation(href, 'selected-service')
    const expected = new URL(href, window.location.origin)
    expected.search = new URLSearchParams({ service: 'selected-service', start_time: start, end_time: end, filters }).toString()

    fireEvent.mouseEnter(link)
    expect(router.prefetch).toHaveBeenCalledWith(
      expect.stringContaining('start_time='),
    )
    const actual = new URL(link.getAttribute('href')!, window.location.origin)
    expect(actual.pathname).toBe(expected.pathname)
    expect(Object.fromEntries(actual.searchParams)).toEqual(Object.fromEntries(expected.searchParams))

    fireEvent.click(link)
    expect(window.location.pathname).toBe(href)
    expect(Object.fromEntries(new URLSearchParams(window.location.search))).toEqual({
      service: 'selected-service', start_time: start, end_time: end, filters,
    })
  })

  it('carries relative range and canonical filters but excludes source route tokens, sharing, auth and SQL', () => {
    const params = new URLSearchParams({
      service: 'url-service', range: '6h', filters,
      token: 'detail-SENTINEL', session_token: 'session-SENTINEL',
      auth: 'auth-SENTINEL', share: 'share-SENTINEL', code: 'code-SENTINEL',
      q: 'SELECT private_column FROM logs', mode: 'raw', tab: 'details', metric: 'requests',
    })
    window.history.replaceState({}, '', `/sessions/stream?${params}`)
    const { link } = renderNavigation('/performance', 'selected-service')

    fireEvent.click(link)

    expect(window.location.pathname).toBe('/performance')
    expect(Object.fromEntries(new URLSearchParams(window.location.search))).toEqual({
      service: 'selected-service', range: '6h', filters,
    })
    expect(window.location.href).not.toContain('SENTINEL')
  })

  it('keeps target route options and uses the selected service instead of a stale URL service', () => {
    window.history.replaceState({}, '', '/dashboard?service=stale&range=24h&metric=bytes&token=detail-SENTINEL')
    const { link } = renderNavigation('/network?metric=rtt#map', 'selected-service')

    fireEvent.click(link)

    expect(window.location.pathname).toBe('/network')
    expect(window.location.hash).toBe('#map')
    expect(Object.fromEntries(new URLSearchParams(window.location.search))).toEqual({
      metric: 'rtt', service: 'selected-service', range: '24h',
    })
  })

  it('preserves a URL service before service-store hydration', () => {
    window.history.replaceState({}, '', '/dashboard?service=url-service&range=1h')
    const { link } = renderNavigation('/origin')

    fireEvent.click(link)

    expect(Object.fromEntries(new URLSearchParams(window.location.search))).toEqual({
      service: 'url-service', range: '1h',
    })
  })

  it('leaves navigation without a service or canonical selection unchanged', () => {
    const { link } = renderNavigation('/origin', null)

    expect(link).toHaveAttribute('href', '/origin')
  })

  it('defers unfiltered dashboard store reset when clicking Dashboard from another route, but resets on same-route click', () => {
    const router = partial<ReturnType<typeof useRouter>>({ prefetch: vi.fn() })
    const onClickCapture = (event: React.MouseEvent) => {
      const link = (event.target as Element).closest('a')
      if (!link) return
      event.preventDefault()
      window.history.pushState({}, '', link.href)
    }

    window.history.replaceState({}, '', '/usage?service=svc-1&range=1h')
    useFilterStore.getState().setRelativeRange('1h', '2026-11-30T15:00:00.000Z', '2026-11-30T16:00:00.000Z')
    const crossRoute = render(
      <div onClickCapture={onClickCapture}>
        <SidebarNavList
          items={[{ name: 'Dashboard', href: '/dashboard', icon: Activity }]}
          ariaLabel="Primary"
          pathname="/usage"
          activeServiceId="svc-1"
          router={router}
        />
      </div>,
    )
    const crossLink = screen.getByRole('link', { name: 'Dashboard' })
    expect(crossLink).toHaveAttribute('href', '/dashboard?service=svc-1')
    fireEvent.click(crossLink)
    expect(useFilterStore.getState().relativeRange).toBe('1h')
    crossRoute.unmount()

    window.history.replaceState({}, '', '/dashboard?service=svc-1')
    useFilterStore.getState().setRelativeRange('1h', '2026-11-30T15:00:00.000Z', '2026-11-30T16:00:00.000Z')
    render(
      <div onClickCapture={onClickCapture}>
        <SidebarNavList
          items={[{ name: 'Dashboard', href: '/dashboard', icon: Activity }]}
          ariaLabel="Primary"
          pathname="/dashboard"
          activeServiceId="svc-1"
          router={router}
        />
      </div>,
    )
    const sameRouteLink = screen.getByRole('link', { name: 'Dashboard' })
    fireEvent.click(sameRouteLink)
    expect(useFilterStore.getState().relativeRange).toBeNull()
    expect(useFilterStore.getState().isAutoRange).toBe(true)
  })

  it('redirects root home route to /dashboard without a trailing slash', () => {
    Home()
    expect(vi.mocked(redirect)).toHaveBeenCalledWith('/dashboard')
  })

  it('highlights trailing-slash /dashboard/ and nested /admin/* or /sessions/* subroutes', () => {
    const router = partial<ReturnType<typeof useRouter>>({ prefetch: vi.fn() })
    const items = [
      { name: 'Dashboard', href: '/dashboard', icon: Activity },
      { name: 'Sessions', href: '/sessions', icon: Users },
      { name: 'Admin', href: '/admin', icon: Settings },
    ]

    const trailingView = render(
      <SidebarNavList items={items} ariaLabel="Primary" pathname="/dashboard/" activeServiceId="svc-1" router={router} />,
    )
    expect(screen.getByRole('link', { name: 'Dashboard' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByRole('link', { name: 'Dashboard' }).className).toContain('bg-primary')
    expect(screen.getByRole('link', { name: 'Admin' })).not.toHaveAttribute('aria-current')
    trailingView.unmount()

    const adminView = render(
      <SidebarNavList items={items} ariaLabel="Primary" pathname="/admin/rum" activeServiceId="svc-1" router={router} />,
    )
    expect(screen.getByRole('link', { name: 'Admin' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByRole('link', { name: 'Admin' }).className).toContain('bg-primary')
    expect(screen.getByRole('link', { name: 'Dashboard' })).not.toHaveAttribute('aria-current')
    adminView.unmount()

    render(
      <SidebarNavList items={items} ariaLabel="Primary" pathname="/sessions/detail" activeServiceId="svc-1" router={router} />,
    )
    expect(screen.getByRole('link', { name: 'Sessions' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByRole('link', { name: 'Sessions' }).className).toContain('bg-primary')
  })

  it('optimistically highlights the clicked route before pathname commits without premature Dashboard range reset', () => {
    const router = partial<ReturnType<typeof useRouter>>({ prefetch: vi.fn() })
    window.history.replaceState({}, '', '/streaming?service=svc-1&range=1h')
    useFilterStore.getState().setRelativeRange('1h', '2026-11-30T15:00:00.000Z', '2026-11-30T16:00:00.000Z')
    const items = [
      { name: 'Dashboard', href: '/dashboard', icon: Activity },
      { name: 'Streaming', href: '/streaming', icon: Radio },
    ]

    render(
      <div onClickCapture={(e) => { if ((e.target as Element).closest('a')) e.preventDefault() }}>
        <SidebarNavList items={items} ariaLabel="Primary" pathname="/streaming" activeServiceId="svc-1" router={router} />
      </div>,
    )

    const dashLink = screen.getByRole('link', { name: 'Dashboard' })
    const streamLink = screen.getByRole('link', { name: 'Streaming' })
    expect(streamLink).toHaveAttribute('aria-current', 'page')
    expect(dashLink).not.toHaveAttribute('aria-current')

    fireEvent.click(dashLink, { metaKey: true })
    expect(streamLink).toHaveAttribute('aria-current', 'page')
    expect(dashLink).not.toHaveAttribute('aria-current')

    fireEvent.click(dashLink)
    expect(dashLink).toHaveAttribute('aria-current', 'page')
    expect(dashLink.className).toContain('bg-primary')
    expect(streamLink).not.toHaveAttribute('aria-current')
    expect(streamLink.className).not.toContain('bg-primary')
    expect(useFilterStore.getState().relativeRange).toBe('1h')
  })

  it('patches DOM hrefs cleanly during hydration when static HTML rendered without URL search params', () => {
    const router = partial<ReturnType<typeof useRouter>>({ prefetch: vi.fn() })
    const ssrHtml = renderToString(
      <SidebarNavList
        items={[{ name: 'Origin', href: '/origin', icon: Activity }]}
        ariaLabel="Primary"
        pathname="/streaming"
        activeServiceId={null}
        router={router}
      />,
    )
    const container = document.createElement('div')
    container.innerHTML = ssrHtml
    document.body.appendChild(container)
    window.history.replaceState({}, '', '/streaming?service=svc-cloud&range=6h')

    let root: ReturnType<typeof hydrateRoot> | null = null
    try {
      act(() => {
        root = hydrateRoot(
          container,
          <SidebarNavList
            items={[{ name: 'Origin', href: '/origin', icon: Activity }]}
            ariaLabel="Primary"
            pathname="/streaming"
            activeServiceId={null}
            router={router}
          />,
        )
      })
      const link = container.querySelector('a')
      expect(link?.getAttribute('href')).toBe('/origin?service=svc-cloud&range=6h')
    } finally {
      act(() => {
        root?.unmount()
      })
      container.remove()
    }
  })
})
