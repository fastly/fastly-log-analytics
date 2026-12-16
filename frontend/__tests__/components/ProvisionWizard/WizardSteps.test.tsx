/**
 * @vitest-environment jsdom
 *
 * Consolidated ProvisionWizard component tests: TerraformStep,
 * ModeStep / step ordering, WizardFooter, RumVersionPicker, and ResumeBanner.
 */
import * as React from 'react'
import {
  FULL_CONFIG, without, createTestQueryClient, renderWithQuery, createUseSSEMock,
  getOk, stubMatchMedia, stubPointerCaptureAndScroll, makeQueryWrapper,
} from '@/__tests__/helpers/page-smoke'
import * as apiLib from '@/lib/api'
import { toggleLogFieldGroup, toggleLogFieldOverride, toggleLogFieldPreset, updateLogFieldLimit, getApiBase } from '@/lib/api'
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, test, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { axe } from 'vitest-axe'
import { DeleteDataDialog, TeardownDialog } from '@/components/TeardownDialog'
import { LogSettingsModal } from '@/components/LogSettingsModal/LogSettingsModal'
import { CustomFieldDrawer, CustomFieldsManager } from '@/components/CustomFields/CustomFieldDrawer'
import type { ServiceConfig } from '@/types/api'
import type { components } from '@/types/api.generated'
import {
  ProvisionWizard, TerraformStep, ModeStep, ResumeBanner, WizardFooter,
  INITIAL_CONFIG, WIZARD_DRAFT_VERSION, getStepsForMode,
  type LogFieldsCatalog, type WizardDraft, type WizardState,
} from '@/components/ProvisionWizard/ProvisionWizard'
import { RumVersionPicker, StorageStep } from '@/components/ProvisionWizard/steps/StorageStep'
import { TokenStep } from '@/components/ProvisionWizard/steps/CredentialsStep'
import {
  WIZARD_DRAFT_KEY, buildHandleModalClose, buildValidateOnSuccess, clearDraft, loadDraft,
  mergePersistedConfig, runCheckDomain,
  runDeploy, runExportTerraform, runFetchTerraformPreview, saveDraft, stripSecretsFromConfig,
  validateMutationFn,
} from '@/components/ProvisionWizard/useWizardState'
import { useServiceStore } from '@/stores/filterStore'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { server } from '@/__tests__/helpers/msw/handlers'

vi.mock('@tanstack/react-virtual', async () => (await import('../../helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('@monaco-editor/react', () => ({
  default: ({ value, onChange }: { value?: string; onChange: (next: string) => void }) => (
    <textarea
      data-testid="mock-monaco"
      value={value}
      onChange={(e) => onChange(e.target.value)}
    />
  ),
}))

stubMatchMedia()
stubPointerCaptureAndScroll()
window.HTMLElement.prototype.scrollIntoView = vi.fn()

vi.mock('@/components/ui/scroll-area', () => ({
  ScrollArea: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}))

vi.mock('@/stores/filterStore', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/stores/filterStore')>()),
  useTimezoneStore: () => ({ timezone: 'UTC' }),
}))

const { state: sseState, start: mockStart, stop: mockStop, resetState } = createUseSSEMock()
vi.mock('@/hooks/useSSE', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSSE')>()), useSSE: () => sseState,
}))

const API_BASE = getApiBase()
const SVC = 'svc-new-1'

afterEach(() => {
  server.resetHandlers()
  vi.useRealTimers()
  vi.restoreAllMocks()
})

describe('TerraformStep', () => {
  const tfState = {
    terraformFiles: { instructions: '# Apply', 'main.tf': 'resource "x" "y" {}' },
    selectedTfFile: 'main.tf',
    setSelectedTfFile: vi.fn(),
    isFetchingTerraform: false,
    handleExportTerraform: vi.fn(),
    config: { ...INITIAL_CONFIG, fos_bucket_name: 'fla-0123456789abcdef01234567', terraform_managed: false },
    isDone: false,
  } as unknown as WizardState

  test('copy button writes the selected file to the clipboard', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
    render(<TerraformStep s={tfState} />)
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Copy main.tf to clipboard' })) })
    expect(writeText).toHaveBeenCalledWith('resource "x" "y" {}')
  })

  test('a rejected clipboard write is swallowed instead of surfacing as an unhandled rejection', async () => {
    const writeText = vi.fn().mockRejectedValue(new Error('denied'))
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
    render(<TerraformStep s={tfState} />)
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Copy main.tf to clipboard' })) })
    await new Promise((r) => setTimeout(r, 0))
    expect(writeText).toHaveBeenCalledTimes(1)
  })

  test('renders provisioned banner when terraform_managed deploy completes and wires Export as ZIP', async () => {
    const handleExportTerraform = vi.fn()
    render(
      <TerraformStep
        s={{
          ...tfState,
          handleExportTerraform,
          isDone: true,
          config: { ...INITIAL_CONFIG, terraform_managed: true, fos_bucket_name: 'fla-abcdef0123456789abcdef01' },
        } as unknown as WizardState}
      />,
    )
    expect(screen.getByTestId('terraform-provisioned-banner')).toHaveTextContent('fla-abcdef0123456789abcdef01')
    await userEvent.click(screen.getByRole('button', { name: /Export as ZIP/i }))
    expect(handleExportTerraform).toHaveBeenCalledOnce()
  })
})

function makeModeState(overrides: Partial<WizardState> = {}): WizardState {
  return {
    step: 'mode', setStep: vi.fn(), setMode: vi.fn(), mode: null,
    config: INITIAL_CONFIG, setConfig: vi.fn(),
    lines: [], status: 'idle', sseError: null,
    selectedService: null, selectedCdnService: null,
    setSelectedService: vi.fn(), setSelectedCdnService: vi.fn(),
    servicesData: [],
    ...overrides,
  } as WizardState
}

describe('ProvisionWizard 2-card ModeStep (High-Scale and Cloud)', () => {
  afterEach(() => setCloudModeRuntime(false))

  it('offers both Automatic and Terraform Managed cards in High-Scale mode', () => {
    setCloudModeRuntime(false)
    render(<ModeStep s={makeModeState()} />)
    expect(screen.getAllByRole('button')).toHaveLength(2)
    expect(screen.getByRole('button', { name: /Configure Fastly Service Automatically/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /My Fastly Service is Managed by Terraform/i })).toBeEnabled()
    expect(screen.getAllByText(/CDN proxy/i).length).toBe(2)
    expect(screen.queryByRole('button', { name: /analyst/i })).not.toBeInTheDocument()
  })

  it('offers both Automatic and Terraform Managed cards in Cloud mode without CDN proxy copy', () => {
    setCloudModeRuntime(true)
    render(<ModeStep s={makeModeState()} />)
    expect(screen.getAllByRole('button')).toHaveLength(2)
    expect(screen.getByRole('button', { name: /Configure Fastly Service Automatically/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /My Fastly Service is Managed by Terraform/i })).toBeEnabled()
    expect(screen.queryByText(/CDN proxy/i)).not.toBeInTheDocument()
  })

  it.each([
    ['provision', false, 'managed', /Configure Fastly Service Automatically/i],
    ['terraform', true, 'terraform', /My Fastly Service is Managed by Terraform/i],
  ] as const)('selecting %s sets terraform_managed=%s and advances to token', async (mode, terraformManaged, capture, labelRe) => {
    let nextCfg = { ...INITIAL_CONFIG }
    const setConfig = vi.fn((updater: ((prev: typeof INITIAL_CONFIG) => typeof INITIAL_CONFIG) | typeof INITIAL_CONFIG) => {
      nextCfg = typeof updater === 'function' ? updater(nextCfg) : updater
    })
    const s = makeModeState({ setConfig: setConfig as WizardState['setConfig'] })
    render(<ModeStep s={s} />)
    await userEvent.click(screen.getByRole('button', { name: labelRe }))
    expect(s.setMode).toHaveBeenCalledWith(mode)
    expect(nextCfg.terraform_managed).toBe(terraformManaged)
    expect(nextCfg.capture).toBe(capture)
    expect(s.setStep).toHaveBeenCalledWith('token')
  })
})

describe('getStepsForMode', () => {
  const ids = (mode: Parameters<typeof getStepsForMode>[0], cfg?: { logging_enabled?: boolean; capture?: 'managed' | 'attached' | 'terraform' }) =>
    getStepsForMode(mode, cfg).map((x) => x.id)

  it('returns the full step list for provision and terraform modes', () => {
    expect(ids('provision')).toEqual(['mode', 'token', 'service', 'features', 'storage', 'ngwaf', 'fields', 'execute'])
    expect(ids('terraform')).toEqual(['mode', 'token', 'service', 'features', 'storage', 'ngwaf', 'fields', 'execute'])
  })

  it('drops the NGWAF and log-field steps when logging is disabled', () => {
    expect(ids('terraform', { logging_enabled: false })).toEqual(['mode', 'token', 'service', 'features', 'storage', 'execute'])
    expect(ids('provision', { logging_enabled: false })).toEqual(['mode', 'token', 'service', 'features', 'storage', 'execute'])
  })

  it('keeps the mode step in Cloud mode as well', () => {
    setCloudModeRuntime(true)
    try {
      expect(ids('provision')).toEqual(['mode', 'token', 'service', 'features', 'storage', 'ngwaf', 'fields', 'execute'])
      expect(ids('terraform')).toEqual(['mode', 'token', 'service', 'features', 'storage', 'ngwaf', 'fields', 'execute'])
      expect(ids('provision', { logging_enabled: false })).toEqual(['mode', 'token', 'service', 'features', 'storage', 'execute'])
    } finally {
      setCloudModeRuntime(false)
    }
  })

  it('never contains removed connect or analyst-join steps', () => {
    for (const mode of ['provision', 'terraform', null] as const) {
      for (const removed of ['connect', 'join', 'analyze', 'settings', 'confirm']) expect(ids(mode)).not.toContain(removed)
    }
  })
})

function makeFooterState(overrides: Partial<WizardState> = {}): WizardState {
  return {
    step: 'terraform', setStep: vi.fn(), mode: 'provision', isDeploying: false, status: 'idle', isDone: false,
    handleModalClose: vi.fn(), token: 'tok', isLoadingServices: false, handleTokenSubmit: vi.fn(),
    selectedService: { id: 'svc', name: 'Svc' }, validateMutation: { isPending: false }, domainStatus: 'available',
    config: { ...INITIAL_CONFIG, fos_bucket_name: 'fla-0123456789abcdef01234567', ngwaf_workspace_id: '' }, fetchTerraformPreview: vi.fn(),
    handleDeploy: vi.fn(), stop: vi.fn(),
    ...overrides,
  } as WizardState
}

describe('WizardFooter — execute & Cloud mode navigation', () => {
  afterEach(() => setCloudModeRuntime(false))

  it('storage Continue goes to NGWAF in both self-hosted and Cloud modes', async () => {
    const selfHosted = vi.fn()
    const { unmount } = render(<WizardFooter s={makeFooterState({ step: 'storage', setStep: selfHosted, config: { ...INITIAL_CONFIG, logging_enabled: true } })} />)
    await userEvent.click(screen.getByRole('button', { name: /^continue$/i }))
    expect(selfHosted).toHaveBeenCalledWith('ngwaf')
    unmount()
    setCloudModeRuntime(true)
    const cloud = vi.fn()
    render(<WizardFooter s={makeFooterState({ step: 'storage', setStep: cloud, config: { ...INITIAL_CONFIG, logging_enabled: true } })} />)
    await userEvent.click(screen.getByRole('button', { name: /^continue$/i }))
    expect(cloud).toHaveBeenCalledWith('ngwaf')
  })

  it('Back from log fields returns to NGWAF, Back from NGWAF returns to storage, and Back from token returns to mode', async () => {
    setCloudModeRuntime(true)
    const setStep = vi.fn()
    const { unmount } = render(<WizardFooter s={makeFooterState({ step: 'fields', setStep, config: { ...INITIAL_CONFIG, logging_enabled: true } })} />)
    await userEvent.click(screen.getByRole('button', { name: /back/i }))
    expect(setStep).toHaveBeenCalledWith('ngwaf')
    unmount()

    const setStep2 = vi.fn()
    const { unmount: unmount2 } = render(<WizardFooter s={makeFooterState({ step: 'ngwaf', setStep: setStep2, config: { ...INITIAL_CONFIG, logging_enabled: true } })} />)
    await userEvent.click(screen.getByRole('button', { name: /back/i }))
    expect(setStep2).toHaveBeenCalledWith('storage')
    unmount2()

    const setStep3 = vi.fn()
    render(<WizardFooter s={makeFooterState({ step: 'token', setStep: setStep3 })} />)
    await userEvent.click(screen.getByRole('button', { name: /back/i }))
    expect(setStep3).toHaveBeenCalledWith('mode')
  })

  it('execute step labels primary CTA for terraform_managed vs automatic deploy', async () => {
    const handleDeploy = vi.fn()
    const { rerender } = render(
      <WizardFooter s={makeFooterState({ step: 'execute', handleDeploy, config: { ...INITIAL_CONFIG, fos_bucket_name: 'fla-0123456789abcdef01234567', terraform_managed: true } })} />,
    )
    const tfBtn = screen.getByRole('button', { name: /Provision Storage & Generate Terraform/i })
    await userEvent.click(tfBtn)
    expect(handleDeploy).toHaveBeenCalledOnce()

    rerender(
      <WizardFooter s={makeFooterState({ step: 'execute', handleDeploy, config: { ...INITIAL_CONFIG, fos_bucket_name: 'fla-0123456789abcdef01234567', terraform_managed: false } })} />,
    )
    expect(screen.getByRole('button', { name: /Deploy to Fastly/i })).toBeEnabled()
  })
})

describe('StorageStep — bucket read-only, Cloud visibility, and RUM automation controls', () => {
  afterEach(() => setCloudModeRuntime(false))

  const storageState = (cfgOverrides: Partial<typeof INITIAL_CONFIG> = {}, setConfig = vi.fn()) => makeFooterState({
    step: 'storage', checkDomain: vi.fn(), setConfig, domainMessage: '',
    config: {
      ...INITIAL_CONFIG,
      logging_enabled: true,
      fos_bucket_name: 'fla-0123456789abcdef01234567',
      cdn_prefix: 'demo',
      ...cfgOverrides,
    },
  } as Partial<WizardState>)

  it('defaults INITIAL_CONFIG.edge_only to false', () => {
    expect(INITIAL_CONFIG.edge_only).toBe(false)
  })

  it('displays read-only opaque fla-<24hex> bucket name without an editable bucket input', () => {
    renderWithQuery(<StorageStep s={storageState()} />)
    const bucketDisplay = screen.getByTestId('provision-bucket-readonly')
    expect(bucketDisplay).toHaveTextContent('fla-0123456789abcdef01234567')
    expect(screen.queryByDisplayValue('fla-0123456789abcdef01234567')).not.toBeInTheDocument()
  })

  it('self-hosted shows the CDN front, Background Sync, and Cloud Snapshot Interval controls', () => {
    renderWithQuery(<StorageStep s={storageState()} />)
    expect(screen.getByText(/CDN Performance Front/i)).toBeInTheDocument()
    expect(screen.getByLabelText('Background Sync')).toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Cloud Snapshot Interval' })).toBeInTheDocument()
  })

  it('Cloud hides them: the Cloud server has no CDN prefix, domain check, cron sync, or snapshot interval', () => {
    setCloudModeRuntime(true)
    renderWithQuery(<StorageStep s={storageState()} />)
    expect(screen.queryByText(/CDN Performance Front/i)).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Background Sync')).not.toBeInTheDocument()
    expect(screen.queryByRole('combobox', { name: 'Cloud Snapshot Interval' })).not.toBeInTheDocument()
  })

  it('AutomationSection exposes rum_log_period and rum_retention_days when RUM is enabled', async () => {
    const user = userEvent.setup()
    let currentCfg = { ...INITIAL_CONFIG, logging_enabled: true, rum_enabled: true, fos_bucket_name: 'fla-0123456789abcdef01234567' }
    const setConfig = vi.fn((next: typeof INITIAL_CONFIG) => { currentCfg = next })

    const { rerender } = renderWithQuery(<StorageStep s={storageState({ rum_enabled: true }, setConfig)} />)
    expect(screen.getByText('RUM Telemetry Retention')).toBeInTheDocument()
    expect(screen.getByText('RUM Log Period')).toBeInTheDocument()

    const combos = screen.getAllByRole('combobox')
    const rumPeriodTrigger = combos.find((el) => el.textContent?.includes('5 minutes'))
    expect(rumPeriodTrigger).toBeDefined()
    await user.click(rumPeriodTrigger!)
    await user.click(await screen.findByRole('option', { name: '10 minutes' }))
    expect(currentCfg.rum_log_period).toBe(600)

    rerender(<StorageStep s={storageState({ rum_enabled: true, rum_log_period: 600 }, setConfig)} />)
    const retentionCombos = screen.getAllByRole('combobox').filter((el) => el.textContent?.includes('30 days'))
    expect(retentionCombos).toHaveLength(2)
    await user.click(retentionCombos[1]!)
    await user.click(await screen.findByRole('option', { name: '90 days' }))
    expect(currentCfg.rum_retention_days).toBe(90)
  })
})

describe('TokenStep — role copy matches the server role check', () => {
  afterEach(() => setCloudModeRuntime(false))

  const tokenState = () => makeFooterState({ step: 'token', token: '', setToken: vi.fn() } as Partial<WizardState>)
  const roleCopy = () =>
    screen.getByText((_, el) => el?.tagName === 'P' && (el.textContent ?? '').includes('engineer'))

  it('self-hosted accepts an engineer token with access to all services, or a superuser token', () => {
    render(<TokenStep s={tokenState()} />)
    const copy = roleCopy()
    expect(copy).toHaveTextContent(/engineer token with access to all services, or a superuser token/)
    expect(copy).not.toHaveTextContent(/cannot create new services/)
  })

  it('Cloud accepts an engineer token with access to all services, or a superuser token', () => {
    setCloudModeRuntime(true)
    render(<TokenStep s={tokenState()} />)
    const copy = roleCopy()
    expect(copy).toHaveTextContent(/engineer token with access to all services, or a superuser token/)
    expect(copy).not.toHaveTextContent(/cannot create new services/)
  })
})

describe('WizardFooter — terraform (Terraform & VCL preview) step', () => {
  it("provision and terraform modes: 'Back to Review' returns to Review without deploying", async () => {
    for (const mode of ['provision', 'terraform'] as const) {
      const setStep = vi.fn(), handleDeploy = vi.fn()
      const { unmount } = render(<WizardFooter s={makeFooterState({ mode, setStep, handleDeploy })} />)
      expect(screen.queryByRole('button', { name: /deploy to fastly/i })).not.toBeInTheDocument()
      await userEvent.click(screen.getByRole('button', { name: /back to review/i }))
      expect(setStep).toHaveBeenCalledWith('execute')
      expect(handleDeploy).not.toHaveBeenCalled()
      unmount()
    }
  })
})

const renderPicker = (onChange: (v: string | null) => void, value: string | null = null) =>
  renderWithQuery(<RumVersionPicker serviceId={SVC} value={value} onChange={onChange} />)

describe('RumVersionPicker', () => {
  it('renders the loading state without crashing while the fetch is in flight', () => {
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/rum/versions`, async () => {
        await new Promise(() => {})
        return HttpResponse.json({ available: [] })
      }),
    )
    const { container } = renderPicker(() => {})
    expect(screen.getByText(/faro web sdk version/i)).toBeInTheDocument()
    expect(container.querySelector('[data-slot="skeleton"]')).toBeTruthy()
  })

  it('lists available versions, marks latest, and reports a selection', async () => {
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/rum/versions`, () =>
        HttpResponse.json({ available: ['1.9.0', '1.8.0', '1.7.0'], current: null, latest: '1.9.0', update_available: false }),
      ),
    )
    const seen: (string | null)[] = []
    const user = userEvent.setup()
    renderPicker((v) => seen.push(v))
    await waitFor(() => expect(seen).toContain('1.9.0'))
    await user.click(screen.getByRole('combobox', { name: /faro web sdk version/i }))
    await user.click(await screen.findByRole('option', { name: /1\.7\.0/ }))
    expect(seen).toContain('1.7.0')
  })

  it('degrades to an inline message + retry on a registry 503 or empty version list', async () => {
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/rum/versions`, () =>
        HttpResponse.json({ error: 'faro_registry_unavailable', message: 'registry down' }, { status: 503 }),
      ),
    )
    const { unmount } = renderPicker(() => { throw new Error('onChange must not fire on a degraded fetch') })
    expect(await screen.findByText(/couldn't reach the npm registry/i)).toBeInTheDocument()
    expect(screen.getByText(/default self-hosted version/i)).toBeInTheDocument()
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /retry/i })).toBeEnabled()
    unmount()

    server.use(
      http.get(`${API_BASE}/api/services/:service_id/rum/versions`, () =>
        HttpResponse.json({ available: [], current: null, latest: null, update_available: false }),
      ),
    )
    renderPicker(() => { throw new Error('onChange must not fire when there is nothing to default to') })
    expect(await screen.findByText(/no versions available/i)).toBeInTheDocument()
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument()
  })

  it('retry re-fires the request after a registry outage clears', async () => {
    let calls = 0
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/rum/versions`, () => {
        calls += 1
        if (calls === 1) return HttpResponse.json({ error: 'faro_registry_unavailable' }, { status: 503 })
        return HttpResponse.json({ available: ['2.0.0'], current: null, latest: '2.0.0', update_available: false })
      }),
    )
    const seen: (string | null)[] = []
    const user = userEvent.setup()
    renderPicker((v) => seen.push(v))
    await screen.findByText(/couldn't reach the npm registry/i)
    await user.click(screen.getByRole('button', { name: /retry/i }))
    await waitFor(() => expect(seen).toContain('2.0.0'))
    expect(calls).toBe(2)
  })
})

const draftQueryClient = createTestQueryClient()

function makeDraft(overrides: Partial<WizardDraft> = {}): WizardDraft {
  return {
    version: WIZARD_DRAFT_VERSION, draftId: 'draft-1', mode: 'provision', step: 'fields', currentStep: 'fields',
    selectedServiceId: 'svc-1', selectedServiceName: 'My Service', selectedCdnServiceId: null, selectedCdnServiceName: null,
    tokenInfo: { id: 'tok-1', name: 'tok', type: 'user' },
    config: stripSecretsFromConfig({
      ...INITIAL_CONFIG, endpoint_name: 'My EP', fos_bucket_name: 'b', cdn_secret: 'CDN-LEAK',
    }),
    updatedAt: new Date().toISOString(), createdAt: new Date().toISOString(),
    ...overrides,
  }
}

describe('ResumeBanner', () => {
  beforeEach(() => window.localStorage.removeItem(WIZARD_DRAFT_KEY))
  afterEach(() => window.localStorage.removeItem(WIZARD_DRAFT_KEY))

  it('renders the step label from the saved draft and fires the action callbacks', async () => {
    const user = userEvent.setup()
    const onResume = vi.fn(), onStartFresh = vi.fn()
    render(<ResumeBanner draft={makeDraft({ currentStep: 'fields' })} onResume={onResume} onStartFresh={onStartFresh} />)
    expect(screen.getByText(/Resume previous wizard/i)).toBeInTheDocument()
    expect(screen.getByTestId('resume-banner-resume')).toHaveTextContent(/Resume from Log Fields/i)
    await user.click(screen.getByTestId('resume-banner-resume'))
    expect(onResume).toHaveBeenCalledOnce()
    await user.click(screen.getByTestId('resume-banner-start-fresh'))
    expect(onStartFresh).toHaveBeenCalledOnce()
  })

  it('hydrates the saved draft from localStorage when the wizard opens', () => {
    saveDraft(makeDraft({ currentStep: 'fields' }))
    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: draftQueryClient })
    expect(screen.getByText(/Resume previous wizard/i)).toBeInTheDocument()
  })
})

describe('ProvisionWizard — opens on 2-card mode step in both High-Scale and Cloud modes and handles terraform_managed flow', () => {
  afterEach(() => {
    setCloudModeRuntime(false)
    window.localStorage.removeItem(WIZARD_DRAFT_KEY)
    resetState()
  })

  it('opens on the 2-card mode step in Cloud mode with Step 1 of 8', () => {
    setCloudModeRuntime(true)
    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: draftQueryClient })
    expect(screen.getByText(/Select Setup Mode/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Configure Fastly Service Automatically/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /My Fastly Service is Managed by Terraform/i })).toBeEnabled()
    expect(screen.getByText((_, el) => el?.textContent === 'Step 1 of 8')).toBeInTheDocument()
  })

  it('shows ResumeBanner when pendingDraft exists in Cloud mode, and Start fresh resets to mode', async () => {
    setCloudModeRuntime(true)
    const user = userEvent.setup()
    saveDraft(makeDraft({ currentStep: 'fields' }))
    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: draftQueryClient })
    expect(screen.getByText(/Resume previous wizard/i)).toBeInTheDocument()
    await user.click(screen.getByTestId('resume-banner-start-fresh'))
    expect(screen.queryByText(/Resume previous wizard/i)).not.toBeInTheDocument()
    expect(screen.getByText(/Select Setup Mode/i)).toBeInTheDocument()
  })

  it('starts on the mode step in non-Cloud mode', () => {
    setCloudModeRuntime(false)
    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: draftQueryClient })
    expect(screen.getByText(/Select Setup Mode/i)).toBeInTheDocument()
    expect(screen.queryByText(/Enter Fastly API Token/i)).not.toBeInTheDocument()
  })

  it('terraform_managed deploy auto-advances to TerraformStep, fetches service-only Terraform, and renders export', async () => {
    resetState()
    const user = userEvent.setup()
    let previewPayload: Record<string, unknown> | null = null
    server.use(
      http.get(`${API_BASE}/api/provision/services`, () =>
        HttpResponse.json([{ id: 'svc-tf', name: 'TF Svc', provisioned: false }]),
      ),
      http.post(`${API_BASE}/api/provision/validate`, () =>
        HttpResponse.json({
          token_info: { id: 'tok-1', name: 'me', type: 'user' },
          service_name: 'TF Svc',
          defaults: { fos_bucket_name: 'fla-0123456789abcdef01234567', fos_region: 'us-east-1' },
        }),
      ),
      http.get(`${API_BASE}/api/log-fields/catalog`, () =>
        HttpResponse.json({ groups: [], fields: [], insights: [], presets: {} }),
      ),
      http.get(`${API_BASE}/api/provision/ngwaf-workspaces`, () =>
        HttpResponse.json({ workspaces: [] }),
      ),
      http.post(`${API_BASE}/api/provision/terraform/preview`, async ({ request }) => {
        previewPayload = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({
          instructions: '# Service-only instructions',
          'logging_service.tf.json': '{"resource":{"fastly_service_logging_s3":{}}}',
        })
      }),
    )

    const { rerender } = renderWithQuery(
      <ProvisionWizard open={true} onOpenChange={vi.fn()} />,
      { queryClient: createTestQueryClient() },
    )
    await user.click(screen.getByRole('button', { name: /My Fastly Service is Managed by Terraform/i }))
    await user.type(screen.getByLabelText(/api token/i), 'tok-tf-123')
    await user.click(screen.getByRole('button', { name: /fetch services/i }))
    await user.click(await screen.findByRole('button', { name: /Select service TF Svc, id svc-tf/i }))

    await screen.findByText(/Select features to deploy/i)
    await user.click(screen.getByRole('button', { name: /^continue$/i }))
    await screen.findByTestId('provision-bucket-readonly')
    await user.click(screen.getByRole('button', { name: /^continue$/i }))
    await user.click(await screen.findByRole('button', { name: /^skip$/i }))
    await user.click(await screen.findByRole('button', { name: /Review Settings/i }))

    await user.click(await screen.findByRole('button', { name: /Provision Storage & Generate Terraform/i }))
    expect(mockStart).toHaveBeenCalledWith(
      '/api/provision/execute',
      expect.objectContaining({
        terraform_managed: true,
        capture: 'terraform',
        service_id: 'svc-tf',
      }),
    )

    sseState.status = 'done'
    sseState.isDone = true
    rerender(<ProvisionWizard open={true} onOpenChange={vi.fn()} />)

    expect(await screen.findByTestId('terraform-provisioned-banner')).toHaveTextContent('fla-0123456789abcdef01234567')
    await waitFor(() => expect(previewPayload?.service_only).toBe(true))
    expect(await screen.findByText(/# Service-only instructions/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Export as ZIP/i })).toBeEnabled()
  })
})

describe('ProvisionWizard — token submission (/api/provision/services)', () => {
  afterEach(() => {
    setCloudModeRuntime(false)
    window.localStorage.removeItem(WIZARD_DRAFT_KEY)
  })

  it('calls POST /api/provision/services with JSON { token } in Cloud mode and advances to service step', async () => {
    setCloudModeRuntime(true)
    const user = userEvent.setup()
    let receivedPost: unknown = null
    let getCalled = false
    server.use(
      http.post(`${API_BASE}/api/provision/services`, async ({ request }) => {
        receivedPost = await request.json()
        return HttpResponse.json({
          customer_id: 'cust-1',
          services: [{ id: 'svc-1', name: 'Cloud Svc', type: 'vcl', customer_id: 'cust-1' }],
        })
      }),
      http.get(`${API_BASE}/api/provision/services`, () => {
        getCalled = true
        return HttpResponse.json({ error: 'cloud_endpoint_unsupported' }, { status: 501 })
      }),
    )

    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: createTestQueryClient() })
    await user.click(screen.getByRole('button', { name: /Configure Fastly Service Automatically/i }))
    await user.type(screen.getByLabelText(/api token/i), 'tok-cloud-123')
    await user.click(screen.getByRole('button', { name: /fetch services/i }))

    expect(await screen.findByText('Cloud Svc')).toBeInTheDocument()
    expect(receivedPost).toEqual({ token: 'tok-cloud-123' })
    expect(getCalled).toBe(false)
  })

  it('sends the Fastly token in Authorization in non-Cloud mode', async () => {
    setCloudModeRuntime(false)
    const user = userEvent.setup()
    let receivedAuthorization: string | null = null
    let postCalled = false
    server.use(
      http.get(`${API_BASE}/api/provision/services`, ({ request }) => {
        receivedAuthorization = request.headers.get('Authorization')
        return HttpResponse.json([{ id: 'svc-2', name: 'Local Svc', provisioned: false }])
      }),
      http.post(`${API_BASE}/api/provision/services`, () => {
        postCalled = true
        return HttpResponse.json({}, { status: 405 })
      }),
    )

    renderWithQuery(<ProvisionWizard open={true} onOpenChange={vi.fn()} />, { queryClient: createTestQueryClient() })
    await user.click(screen.getByRole('button', { name: /Configure Fastly Service Automatically/i }))
    await user.type(screen.getByLabelText(/api token/i), 'tok-local-456')
    await user.click(screen.getByRole('button', { name: /fetch services/i }))

    expect(await screen.findByText('Local Svc')).toBeInTheDocument()
    expect(receivedAuthorization).toBe('Bearer tok-local-456')
    expect(postCalled).toBe(false)
  })
})

const buildToggleGroup = (catalog: LogFieldsCatalog | null | undefined) => (
  prev: typeof INITIAL_CONFIG, groupId: string, checked: boolean,
) => ({ ...prev, log_fields: toggleLogFieldGroup(prev.log_fields, catalog, groupId, checked) })

const applyToggleField = (
  prev: typeof INITIAL_CONFIG, fieldId: string, checked: boolean, defaultEnabledByGroup: boolean,
) => ({ ...prev, log_fields: toggleLogFieldOverride(prev.log_fields, fieldId, checked, defaultEnabledByGroup) })

const applyUpdateFieldLimit = (
  prev: typeof INITIAL_CONFIG, fieldId: string, limit?: number,
) => ({ ...prev, log_fields: updateLogFieldLimit(prev.log_fields, fieldId, limit) })

const buildTogglePreset = (
  catalog: LogFieldsCatalog | null | undefined, isPresetActive: (groups: string[]) => boolean,
) => (prev: typeof INITIAL_CONFIG, presetGroups: string[]) => ({
  ...prev, log_fields: toggleLogFieldPreset(prev.log_fields, catalog, presetGroups, isPresetActive),
})

const group = (id: string, label: string, requires: string | null = null) => ({
  id, label, description: '', locked: false, requires, note: null, recommended_with: null, total_bytes: 0, fields: [],
})

const PRESETS = {
  minimal: { label: 'Minimal', description: '', groups: ['core'] },
  standard: { label: 'Standard', description: '', groups: ['core', 'http'] },
  full: { label: 'Full', description: '', groups: ['core', 'http', 'tls', 'security'] },
}

const CATALOG: LogFieldsCatalog = {
  groups: [
    group('core', 'Core'), group('http', 'HTTP', 'core'), group('tls', 'TLS', 'core'),
    group('security', 'Security', 'http'), group('detail', 'Detail', 'http'),
  ],
  presets: PRESETS,
}

const configWithGroups = (groups: string[]) => ({ ...INITIAL_CONFIG, log_fields: { ...INITIAL_CONFIG.log_fields, groups } })

describe('buildToggleGroup', () => {
  it('adds a group with no dependencies and auto-adds required ancestor groups', () => {
    const toggle = buildToggleGroup(CATALOG)
    expect(toggle(configWithGroups([]), 'core', true).log_fields.groups).toEqual(['core'])
    expect(new Set(toggle(configWithGroups([]), 'security', true).log_fields.groups)).toEqual(new Set(['security', 'http', 'core']))
    expect(new Set(toggle(configWithGroups(['http']), 'security', true).log_fields.groups)).toEqual(new Set(['http', 'core', 'security']))
  })

  it('removes a group without touching dependencies of others and is idempotent', () => {
    const toggle = buildToggleGroup(CATALOG)
    const next = toggle(configWithGroups(['core', 'http', 'security']), 'security', false)
    expect(new Set(next.log_fields.groups)).toEqual(new Set(['core', 'http']))
    expect(toggle(configWithGroups(['core']), 'core', true).log_fields.groups).toEqual(['core'])
  })

  it('does not mutate input config and tolerates null catalog or missing groups', () => {
    const toggle = buildToggleGroup(CATALOG)
    const input = configWithGroups(['core'])
    const inputGroupsRef = input.log_fields.groups
    toggle(input, 'http', true)
    expect(input.log_fields.groups).toBe(inputGroupsRef)
    expect(buildToggleGroup(null)(configWithGroups([]), 'core', true).log_fields.groups).toEqual(['core'])
    const config: typeof INITIAL_CONFIG = {
      ...INITIAL_CONFIG, log_fields: without(INITIAL_CONFIG.log_fields, 'groups') as typeof INITIAL_CONFIG.log_fields,
    }
    expect(toggle(config, 'core', true).log_fields.groups).toEqual(['core'])
  })
})

describe('applyToggleField & applyUpdateFieldLimit', () => {
  it('sets or clears field overrides based on group default', () => {
    const c1 = { ...INITIAL_CONFIG, log_fields: { ...INITIAL_CONFIG.log_fields, field_overrides: {} } }
    expect(applyToggleField(c1, 'cookie_id', true, false).log_fields.field_overrides).toEqual({ cookie_id: true })
    const c2 = { ...INITIAL_CONFIG, log_fields: { ...INITIAL_CONFIG.log_fields, field_overrides: { cookie_id: true, ip: false } } }
    expect(applyToggleField(c2, 'cookie_id', true, true).log_fields.field_overrides).toEqual({ ip: false })
    const c3 = { ...INITIAL_CONFIG, log_fields: { ...without(INITIAL_CONFIG.log_fields, 'field_overrides') } }
    expect(applyToggleField(c3, 'cookie_id', false, true).log_fields.field_overrides).toEqual({ cookie_id: false })
  })

  it('keeps default_off + individually_toggleable fields opt-in in CollapsibleGroup and byte estimates', async () => {
    const user = userEvent.setup()
    const { CollapsibleGroup } = await import('@/components/LogSettingsModal/LogSettingsModal')
    const { estimateLogFieldBytesPerLine } = await import('@/lib/api')
    const optInCatalog: LogFieldsCatalog = {
      groups: [
        { id: 'H', label: 'TLS Fingerprinting', description: '', locked: false, requires: null, note: null, recommended_with: null, total_bytes: 79, fields: ['ja4', 'tls_cipher'] },
      ],
      fields: [
        { id: 'ja4', group: 'H', label: 'JA4 Fingerprint', description: 'JA4', sql_type: 'VARCHAR', typical_bytes: 43, required_by: [], individually_toggleable: true },
        { id: 'tls_cipher', group: 'H', label: 'TLS Client Cipher', description: 'Negotiated cipher', sql_type: 'VARCHAR', typical_bytes: 36, required_by: [], individually_toggleable: true, default_off: true },
      ],
      presets: { security: { label: 'Security', description: '', groups: ['H'] } },
      insights: [],
    }
    const baseCfg = { groups: ['H'], field_overrides: {} }
    expect(estimateLogFieldBytesPerLine(baseCfg, optInCatalog)).toBe(43)
    expect(estimateLogFieldBytesPerLine({ groups: ['H'], field_overrides: { tls_cipher: true } }, optInCatalog)).toBe(79)

    const toggleField = vi.fn()
    render(
      <CollapsibleGroup
        group={optInCatalog.groups![0]!}
        catalog={optInCatalog}
        config={baseCfg}
        toggleGroup={vi.fn()}
        toggleField={toggleField}
        updateFieldLimit={vi.fn()}
      />,
    )
    await user.click(screen.getByRole('button', { name: /TLS Fingerprinting/i }))
    expect(screen.getByText('OPT-IN')).toBeInTheDocument()
    const ja4Box = screen.getByRole('checkbox', { name: /JA4 Fingerprint/i })
    const cipherBox = screen.getByRole('checkbox', { name: /TLS Client Cipher/i })
    expect(ja4Box).toBeChecked()
    expect(cipherBox).not.toBeChecked()
    await user.click(cipherBox)
    expect(toggleField).toHaveBeenCalledWith('tls_cipher', true, false)
  })

  it('sets, overwrites, and removes numeric field limits', () => {
    const c1 = { ...INITIAL_CONFIG, log_fields: { ...INITIAL_CONFIG.log_fields, field_limits: {} } }
    expect(applyUpdateFieldLimit(c1, 'url', 2048).log_fields.field_limits).toEqual({ url: 2048 })
    const c2 = { ...INITIAL_CONFIG, log_fields: { ...INITIAL_CONFIG.log_fields, field_limits: { url: 2048, ua: 512 } } }
    expect(applyUpdateFieldLimit(c2, 'url', undefined).log_fields.field_limits).toEqual({ ua: 512 })
    expect(applyUpdateFieldLimit(c2, 'url', 1024).log_fields.field_limits).toEqual({ url: 1024, ua: 512 })
    const c3 = { ...INITIAL_CONFIG, log_fields: { ...without(INITIAL_CONFIG.log_fields, 'field_limits') } }
    expect(applyUpdateFieldLimit(c3, 'url', 4096).log_fields.field_limits).toEqual({ url: 4096 })
  })
})

describe('buildTogglePreset', () => {
  const isPresetActiveFor = (groups: string[]) => {
    const set = new Set(groups)
    return (presetGroups: string[]) => presetGroups.every((g) => set.has(g))
  }

  it('adds preset groups, removes unprotected groups on toggle-off, and cascades dependents', () => {
    const toggle = buildTogglePreset(CATALOG, isPresetActiveFor([]))
    expect(new Set(toggle(configWithGroups([]), PRESETS.full.groups).log_fields.groups)).toEqual(new Set(['core', 'http', 'tls', 'security']))
    const isolatedCatalog = { ...CATALOG, presets: { standard: PRESETS.standard } }
    const startingGroups = ['core', 'http', 'detail']
    const toggleOff = buildTogglePreset(isolatedCatalog, isPresetActiveFor(startingGroups))
    expect(toggleOff(configWithGroups(startingGroups), PRESETS.standard.groups).log_fields.groups).toEqual([])
  })

  it('keeps groups protected by other active presets and tolerates missing/null catalog', () => {
    const startingStd = ['core', 'http']
    expect(buildTogglePreset(CATALOG, isPresetActiveFor(startingStd))(configWithGroups(startingStd), PRESETS.standard.groups).log_fields.groups).toEqual(['core'])
    const startingFull = ['core', 'http', 'tls', 'security']
    const toggleFull = buildTogglePreset(CATALOG, isPresetActiveFor(startingFull))
    expect(new Set(toggleFull(configWithGroups(startingFull), PRESETS.standard.groups).log_fields.groups)).toEqual(new Set(['core', 'http', 'tls', 'security']))
    expect(buildTogglePreset({ groups: CATALOG.groups }, isPresetActiveFor([]))(configWithGroups([]), ['core']).log_fields.groups).toEqual(['core'])
    expect(buildTogglePreset(null, isPresetActiveFor([]))(configWithGroups([]), ['core']).log_fields.groups).toEqual(['core'])
  })
})

describe('wizard-draft persistence', () => {
  beforeEach(() => window.localStorage.clear())
  afterEach(() => window.localStorage.clear())

  it('strips secrets and mergePersistedConfig always returns blank secret fields', () => {
    const stripped = stripSecretsFromConfig({
      ...INITIAL_CONFIG, endpoint_name: 'My EP', sample_rate: 50,
      cdn_secret: 'CDN',
    })
    expect(stripped).not.toHaveProperty('cdn_secret')
    expect(stripped).toMatchObject({ endpoint_name: 'My EP', sample_rate: 50 })

    const leaked = {
      ...stripSecretsFromConfig(INITIAL_CONFIG), cdn_secret: 'LEAK',
    } as unknown as Parameters<typeof mergePersistedConfig>[0]
    const merged = mergePersistedConfig(leaked)
    expect(merged.cdn_secret).toBe('')
  })

  it('roundtrips a non-secret draft with zero secret keys or values in localStorage', () => {
    saveDraft(makeDraft())
    const loaded = loadDraft()
    expect(loaded).not.toBeNull()
    expect(loaded!.draftId).toBe('draft-1')
    expect(loaded!.config.endpoint_name).toBe('My EP')
    const raw = window.localStorage.getItem(WIZARD_DRAFT_KEY)!
    expect(raw).not.toContain('CDN-LEAK')
  })

  it('discards a v1 or v2 draft', () => {
    expect(WIZARD_DRAFT_VERSION).toBe(3)
    window.localStorage.setItem(WIZARD_DRAFT_KEY, JSON.stringify({ ...makeDraft(), version: 1 }))
    expect(loadDraft()).toBeNull()
    expect(window.localStorage.getItem(WIZARD_DRAFT_KEY)).toBeNull()
    window.localStorage.setItem(WIZARD_DRAFT_KEY, JSON.stringify({ ...makeDraft(), version: 2 }))
    expect(loadDraft()).toBeNull()
  })

  it('rejects a draft whose mode is the removed analyst join mode', () => {
    window.localStorage.setItem(WIZARD_DRAFT_KEY, JSON.stringify({ ...makeDraft(), mode: 'join' }))
    expect(loadDraft()).toBeNull()
  })

  it('persists no analyst-import fields', () => {
    saveDraft(makeDraft())
    const raw = window.localStorage.getItem(WIZARD_DRAFT_KEY)!
    for (const k of ['importMode', 'importRange', 'syncEnabled', 'syncIntervalMins']) expect(raw).not.toContain(k)
  })

  it('handles version mismatch, mode step, invalid JSON, clearDraft, and broken localStorage', () => {
    saveDraft(makeDraft({ version: WIZARD_DRAFT_VERSION + 1 }))
    expect(loadDraft()).toBeNull()
    expect(window.localStorage.getItem(WIZARD_DRAFT_KEY)).toBeNull()

    saveDraft(makeDraft({ step: 'mode', currentStep: 'mode' }))
    expect(loadDraft()).toBeNull()

    window.localStorage.setItem(WIZARD_DRAFT_KEY, '{not json')
    expect(loadDraft()).toBeNull()

    clearDraft()
    expect(loadDraft()).toBeNull()

    const origSet = window.localStorage.setItem
    window.localStorage.setItem = () => { throw new Error('quota') }
    try { expect(() => saveDraft(makeDraft())).not.toThrow() } finally { window.localStorage.setItem = origSet }
  })
})

describe('validateMutationFn', () => {
  it('POSTs to /api/provision/validate and returns the data body', async () => {
    let bodyReceived: unknown = null
    server.use(
      http.post(`${API_BASE}/api/provision/validate`, async ({ request }) => {
        bodyReceived = await request.json()
        return HttpResponse.json({ token_info: { id: 't1', name: 'me', type: 'user' } })
      }),
    )
    const result = await validateMutationFn('TOKEN_XYZ')('service-123')
    expect(bodyReceived).toMatchObject({ token: 'TOKEN_XYZ', service_id: 'service-123' })
    expect(result).toEqual({ token_info: { id: 't1', name: 'me', type: 'user' } })
  })

  it('fresh install (no active service): the validate call is NOT aborted', async () => {
    const prev = useServiceStore.getState().activeServiceId
    ;(useServiceStore.getState() as { activeServiceId: string | null }).activeServiceId = null
    try {
      let reached = false
      server.use(
        http.post(`${API_BASE}/api/provision/validate`, async () => {
          reached = true
          return HttpResponse.json({ token_info: { id: 't1', name: 'me', type: 'user' } })
        }),
      )
      const result = await validateMutationFn('TOKEN_XYZ')('service-123')
      expect(reached).toBe(true)
      expect(result).toEqual({ token_info: { id: 't1', name: 'me', type: 'user' } })
    } finally {
      ;(useServiceStore.getState() as { activeServiceId: string | null }).activeServiceId = prev
    }
  })
})

describe('buildValidateOnSuccess', () => {
  const makeDeps = (mode: 'provision' | 'terraform' = 'provision') => ({
    token: 'TOK', mode, setTokenInfo: vi.fn(), setConfig: vi.fn(), setStep: vi.fn(),
  })

  it('writes token_info via setTokenInfo when present and skips when absent', () => {
    const deps = makeDeps()
    buildValidateOnSuccess(deps)({ token_info: { id: 't1', name: 'me', type: 'user' } })
    expect(deps.setTokenInfo).toHaveBeenCalledWith({ id: 't1', name: 'me', type: 'user' })
    const emptyDeps = makeDeps()
    buildValidateOnSuccess(emptyDeps)({})
    expect(emptyDeps.setTokenInfo).not.toHaveBeenCalled()
    expect(emptyDeps.setConfig).not.toHaveBeenCalled()
    expect(emptyDeps.setStep).toHaveBeenCalled()
  })

  it('applies defaults via setConfig with independent opaque names and never derives cdn_prefix from fos_bucket_name', () => {
    const opaqueRe = /^fla-[0-9a-f]{24}$/
    const deps = makeDeps()
    buildValidateOnSuccess(deps)({ service_name: 'my-svc', defaults: { fos_bucket_name: 'MyBucket-Logs-Prod', fos_prefix: 'logs/' } })
    const cfgFromBucket = deps.setConfig.mock.calls[0][0](INITIAL_CONFIG)
    expect(cfgFromBucket).toMatchObject({
      endpoint_name: 'Fastly Object Storage Logs',
      fos_region: 'us-east-1',
      fos_bucket_name: 'mybucket-logs-prod',
      cdn_service_name: 'my-svc (CDN)',
    })
    expect(cfgFromBucket.cdn_prefix).toMatch(opaqueRe)
    expect(cfgFromBucket.cdn_prefix).not.toContain('mybucket')
    expect(cfgFromBucket.cdn_prefix).not.toContain('my-svc')
    expect(cfgFromBucket.cdn_prefix.startsWith('fos-')).toBe(false)

    for (const m of ['provision', 'terraform'] as const) {
      const blankDeps = makeDeps(m)
      buildValidateOnSuccess(blankDeps)({ service_name: 'acme-edge-svc', defaults: { fos_prefix: 'logs/' } })
      const cfgBlank = blankDeps.setConfig.mock.calls[0][0](INITIAL_CONFIG)
      expect(cfgBlank.fos_bucket_name).toMatch(opaqueRe)
      expect(cfgBlank.cdn_prefix).toMatch(opaqueRe)
      expect(cfgBlank.fos_bucket_name).not.toBe(cfgBlank.cdn_prefix)
      expect(cfgBlank.fos_bucket_name).not.toContain('acme')
      expect(cfgBlank.cdn_prefix).not.toContain('acme')

      const cfgRetry = blankDeps.setConfig.mock.calls[0][0](cfgBlank)
      expect(cfgRetry.fos_bucket_name).toBe(cfgBlank.fos_bucket_name)
      expect(cfgRetry.cdn_prefix).toBe(cfgBlank.cdn_prefix)
    }

    const explicitDeps = makeDeps()
    buildValidateOnSuccess(explicitDeps)({
      service_name: 'svc',
      defaults: { endpoint_name: 'Custom EP', fos_region: 'us-west-2', fos_bucket_name: 'override', cdn_service_name: 'explicit cdn', cdn_prefix: 'EXPLICIT' },
    })
    expect(explicitDeps.setConfig.mock.calls[0][0](INITIAL_CONFIG)).toMatchObject({
      endpoint_name: 'Custom EP', fos_region: 'us-west-2', fos_bucket_name: 'override', cdn_service_name: 'explicit cdn', cdn_prefix: 'explicit',
    })
  })

  it.each([
    ['terraform' as const, 'features'],
    ['provision' as const, 'features'],
  ])('routes %s mode to the %s step', (mode, expectedStep) => {
    const deps = makeDeps(mode)
    buildValidateOnSuccess(deps)({})
    expect(deps.setStep).toHaveBeenCalledWith(expectedStep)
  })
})

describe('runCheckDomain', () => {
  const makeArgs = (overrides: Partial<Parameters<typeof runCheckDomain>[0]> = {}): Parameters<typeof runCheckDomain>[0] => ({
    prefix: 'myco', setDomainStatus: vi.fn(), setDomainMessage: vi.fn(), ...overrides,
  })

  it.each(['no', ''])('returns early for short/empty prefix (%j)', async (prefix) => {
    const args = makeArgs({ prefix })
    await runCheckDomain(args)
    expect(args.setDomainStatus).not.toHaveBeenCalled()
  })

  it.each([
    ['available', () => HttpResponse.json({ available: true }), 'available', 'Domain available!'],
    ['taken', () => HttpResponse.json({ available: false }), 'taken', 'This domain prefix is already in use.'],
    ['error', () => HttpResponse.error(), 'error', null],
  ])('handles %s domain response', async (_label, respFn, expectedStatus, expectedMsg) => {
    server.use(http.get(`${API_BASE}/api/provision/check-domain`, respFn))
    const args = makeArgs()
    await runCheckDomain(args)
    expect(args.setDomainStatus).toHaveBeenNthCalledWith(1, 'checking')
    expect(args.setDomainStatus).toHaveBeenLastCalledWith(expectedStatus)
    if (expectedMsg) expect(args.setDomainMessage).toHaveBeenCalledWith(expectedMsg)
  })
})

describe('runFetchTerraformPreview & runExportTerraform', () => {
  const makeArgs = (overrides: Partial<Parameters<typeof runFetchTerraformPreview>[0]> = {}): Parameters<typeof runFetchTerraformPreview>[0] => ({
    token: 'TOK', selectedService: { id: 'svc-1', name: 'svc', provisioned: false }, config: FULL_CONFIG,
    setIsFetchingTerraform: vi.fn(), setTerraformFiles: vi.fn(), setSelectedTfFile: vi.fn(), ...overrides,
  })

  it('returns early when no service is selected', async () => {
    const args = makeArgs({ selectedService: null })
    await runFetchTerraformPreview(args)
    expect(args.setIsFetchingTerraform).not.toHaveBeenCalled()
  })

  it.each([
    ['selects instructions when present', { instructions: '# Guide', 'main.tf': 'resource "..." {}' }, 'instructions'],
    ['selects main.tf when instructions is absent', { 'main.tf': 'resource "..." {}', 'variables.tf': 'variable "..." {}' }, 'main.tf'],
    ['falls back to first file when instructions and main.tf are absent', { 'logging_service.tf.json': '{}' }, 'logging_service.tf.json'],
  ])('%s and sends service_only: true', async (_label, files, expectedFile) => {
    const captured: { body: Record<string, unknown> | null } = { body: null }
    server.use(http.post(`${API_BASE}/api/provision/terraform/preview`, async ({ request }) => {
      captured.body = (await request.json()) as Record<string, unknown>
      return HttpResponse.json(files)
    }))
    const args = makeArgs()
    await runFetchTerraformPreview(args)
    expect(captured.body?.service_only).toBe(true)
    expect(args.setIsFetchingTerraform).toHaveBeenNthCalledWith(1, true)
    expect(args.setTerraformFiles).toHaveBeenCalledWith(files)
    expect(args.setSelectedTfFile).toHaveBeenCalledWith(expectedFile)
    expect(args.setIsFetchingTerraform).toHaveBeenLastCalledWith(false)
  })

  it('still flips loading off if the request errors', async () => {
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {})
    server.use(http.post(`${API_BASE}/api/provision/terraform/preview`, () => HttpResponse.error()))
    const args = makeArgs()
    await runFetchTerraformPreview(args)
    expect(args.setIsFetchingTerraform).toHaveBeenLastCalledWith(false)
    expect(args.setTerraformFiles).not.toHaveBeenCalled()
    expect(errSpy).toHaveBeenCalled()
    errSpy.mockRestore()
  })

  it('runExportTerraform posts service_only payload to /api/provision/terraform/export', async () => {
    const captured: { body: Record<string, unknown> | null } = { body: null }
    const origCreateObjectURL = URL.createObjectURL
    const origRevokeObjectURL = URL.revokeObjectURL
    const createObjectURL = vi.fn(() => 'blob:tf-zip')
    Object.defineProperty(URL, 'createObjectURL', { value: createObjectURL, configurable: true, writable: true })
    Object.defineProperty(URL, 'revokeObjectURL', { value: vi.fn(), configurable: true, writable: true })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})
    server.use(
      http.post('*/api/provision/terraform/export', async ({ request }) => {
        captured.body = (await request.json()) as Record<string, unknown>
        return new HttpResponse(new Uint8Array([0x50, 0x4b, 0x05, 0x06]), {
          headers: { 'Content-Type': 'application/zip' },
        })
      }),
    )
    try {
      await runExportTerraform({
        token: 'TOK',
        selectedService: { id: 'svc-1', name: 'svc', provisioned: false },
        config: FULL_CONFIG,
      })
      expect(captured.body?.service_only).toBe(true)
      expect(captured.body?.logging_service_id).toBe('svc-1')
      expect(createObjectURL).toHaveBeenCalledOnce()
    } finally {
      Object.defineProperty(URL, 'createObjectURL', { value: origCreateObjectURL, configurable: true, writable: true })
      Object.defineProperty(URL, 'revokeObjectURL', { value: origRevokeObjectURL, configurable: true, writable: true })
    }
  })
})

describe('buildHandleModalClose', () => {
  const makeDeps = (overrides: Partial<Parameters<typeof buildHandleModalClose>[0]> = {}) => ({
    status: 'idle', isDone: false, onOpenChange: vi.fn(), selectedService: null, setActiveServiceId: vi.fn(),
    queryClient: { invalidateQueries: vi.fn() }, setStep: vi.fn(), setMode: vi.fn(), setSearch: vi.fn(),
    setSelectedService: vi.fn(), setIsDeploying: vi.fn(),
    reset: vi.fn(), resetConfig: vi.fn(), setNgwafWorkspaces: vi.fn(), setNgwafFetching: vi.fn(), setNgwafFetchError: vi.fn(),
    ...overrides,
  })

  it('refuses to close while streaming and propagates open=true unchanged', () => {
    const streaming = makeDeps({ status: 'streaming' })
    buildHandleModalClose(streaming)(false)
    expect(streaming.onOpenChange).not.toHaveBeenCalled()
    const opening = makeDeps()
    buildHandleModalClose(opening)(true)
    expect(opening.onOpenChange).toHaveBeenCalledWith(true)
    expect(opening.setStep).not.toHaveBeenCalled()
  })

  it('on close after done/isDone: switches active service + invalidates bootstrap', () => {
    const reload = vi.fn()
    Object.defineProperty(window, 'location', { configurable: true, value: { reload } })
    const deps = makeDeps({ status: 'done', selectedService: { id: 'svc-new', name: 'new', provisioned: false } })
    buildHandleModalClose(deps)(false)
    expect(deps.onOpenChange).toHaveBeenCalledWith(false)
    expect(deps.setActiveServiceId).toHaveBeenCalledWith('svc-new')
    expect(deps.queryClient.invalidateQueries).toHaveBeenCalledWith({ queryKey: ['bootstrap'] })
    expect(reload).toHaveBeenCalled()
  })

  it('on close after error even when isDone is true: does not reload or select failed service', () => {
    vi.useFakeTimers()
    const reload = vi.fn()
    Object.defineProperty(window, 'location', { configurable: true, value: { reload } })
    const deps = makeDeps({ status: 'error', isDone: true, selectedService: { id: 'svc-fail', name: 'fail', provisioned: false } })
    buildHandleModalClose(deps)(false)
    expect(deps.setActiveServiceId).not.toHaveBeenCalled()
    expect(reload).not.toHaveBeenCalled()
    vi.advanceTimersByTime(300)
    expect(deps.reset).toHaveBeenCalled()
  })

  it('on close mid-flight: defers a reset chain via setTimeout(300)', () => {
    vi.useFakeTimers()
    const deps = makeDeps({ status: 'idle' })
    buildHandleModalClose(deps)(false)
    expect(deps.setStep).not.toHaveBeenCalled()
    vi.advanceTimersByTime(300)
    expect(deps.setStep).toHaveBeenCalledWith('mode')
    expect(deps.setMode).toHaveBeenCalledWith(null)
    expect(deps.reset).toHaveBeenCalled()
    expect(deps.resetConfig).toHaveBeenCalled()
  })
})

describe('runDeploy', () => {
  const makeArgs = (overrides: Partial<Parameters<typeof runDeploy>[0]> = {}) => ({
    token: 'TOK', selectedService: { id: 'svc-1', name: 'svc', provisioned: false },
    config: FULL_CONFIG, setIsDeploying: vi.fn(), start: vi.fn(), ...overrides,
  })

  it('skips when no service is selected', () => {
    const args = makeArgs({ selectedService: null })
    runDeploy(args)
    expect(args.setIsDeploying).not.toHaveBeenCalled()
    expect(args.start).not.toHaveBeenCalled()
  })

  it('starts the execute SSE with the full deploy body and handles optional config variations', () => {
    const args = makeArgs()
    runDeploy(args)
    expect(args.setIsDeploying).toHaveBeenCalledWith(true)
    const [path, body] = (args.start as ReturnType<typeof vi.fn>).mock.calls[0]
    expect(path).toBe('/api/provision/execute')
    expect(body).toMatchObject({
      token: 'TOK', service_id: 'svc-1', service_name: 'svc', endpoint_name: 'My EP',
      fos_bucket_name: 'fla-000000000000000000000001', sample_rate: '1', log_period: '60',
      snapshot_interval_minutes: 5,
      cdn_url: 'https://mycdn.global.ssl.fastly.net',
    })

    const noCdn = makeArgs({ config: { ...FULL_CONFIG, cdn_prefix: '', snapshot_interval_minutes: 60, faro_version: '1.9.0', log_fields: { groups: ['core', 'http'] } } })
    runDeploy(noCdn)
    const [, bodyNoCdn] = (noCdn.start as ReturnType<typeof vi.fn>).mock.calls[0]
    expect(bodyNoCdn).not.toHaveProperty('cdn_url')
    expect(bodyNoCdn.snapshot_interval_minutes).toBe(60)
    expect(bodyNoCdn.faro_version).toBe('1.9.0')
    expect(bodyNoCdn.log_fields).toBe('{"groups":["core","http"]}')

    const nullFields = makeArgs({ config: { ...(without(FULL_CONFIG, 'log_fields') as typeof FULL_CONFIG), faro_version: null } })
    runDeploy(nullFields)
    const [, bodyNull] = (nullFields.start as ReturnType<typeof vi.fn>).mock.calls[0]
    expect(bodyNull.faro_version).toBeNull()
    expect(bodyNull.log_fields).toBeNull()
  })
})

test('LogSettingsModal navigates through wizard steps', async () => {
  const user = userEvent.setup()
  const onOpenChange = vi.fn()

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({ groups: [{ id: 'core', label: 'Core', fields: [] }], fields: [], presets: {} })
    }
    if (url.includes('/logging-settings')) {
      return getOk({ log_period: '60', sample_rate: 100, edge_only: true, custom_condition: 'req.url ~ "test"' })
    }
    if (url.includes('/log-fields')) {
      return getOk({ groups: ['core'] })
    }
    return getOk({})
  })

  renderWithQuery(
    <LogSettingsModal
      service={{ service_id: "test-svc", name: "Test Service" } as ServiceConfig}
      open={true}
      onOpenChange={onOpenChange}
    />
  )

  await waitFor(() => expect(screen.getByText('Log Period')).toBeDefined())
  expect(screen.getByText('1. Standard Fields')).toBeDefined()

  const customConditionInput = screen.getByLabelText(/^Optional Log Condition$/i) as HTMLInputElement
  expect(customConditionInput.value).toBe('req.url ~ "test"')

  await user.clear(customConditionInput)
  await user.type(customConditionInput, 'req.url ~ "updated"')
  expect(customConditionInput.value).toBe('req.url ~ "updated"')

  await user.click(screen.getByRole('button', { name: /Next Step/i }))

  await waitFor(() => expect(screen.getByText('2. Custom Fields')).toBeDefined())
  expect(screen.getByText('Define Custom Log Fields')).toBeDefined()

  await user.click(screen.getByRole('button', { name: /Next Step/i }))

  await waitFor(() => expect(screen.getByText('3. Review')).toBeDefined())
  expect(screen.getByText('Review Log Configuration Changes')).toBeDefined()

  expect(screen.getByText('req.url ~ "updated"')).toBeDefined()
  expect(screen.getByText(/Custom Condition:/)).toBeDefined()

  expect(screen.getByText('Deploy to Fastly')).toBeDefined()

  await user.click(screen.getByRole('button', { name: /^Back$/i }))

  await waitFor(() => expect(screen.getByText('Define Custom Log Fields')).toBeDefined())
})

test('LogSettingsModal hides computed Aggregate Metrics from field selection', async () => {
  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({
        groups: [
          { id: 'core', label: 'Core', fields: [] },
          { id: 'METRICS', label: 'Aggregate Metrics', fields: [], locked: true, total_bytes: 0 },
        ],
        fields: [],
        presets: {},
      })
    }
    return getOk({ log_fields: { groups: ['core'] } })
  })

  renderWithQuery(
    <LogSettingsModal
      service={{ service_id: 'test-svc', name: 'Test Service' } as ServiceConfig}
      open
      onOpenChange={vi.fn()}
    />,
  )

  await waitFor(() => expect(screen.getByText('Core')).toBeInTheDocument())
  expect(screen.queryByText('Aggregate Metrics')).not.toBeInTheDocument()
})

test('LogSettingsModal shows custom fields in review step', async () => {
  const user = userEvent.setup()
  const onOpenChange = vi.fn()

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({
          groups: [{ id: 'core', label: 'Core', fields: ['ip'] }],
          fields: [
            { id: 'ip', label: 'IP Address', group: 'core', is_custom: false },
            { id: 'x_custom', label: 'My Custom Field', group: 'custom', is_custom: true }
          ],
          presets: {}
      })
    }
    return getOk({ log_fields: { groups: ['core'] } })
  })

  renderWithQuery(
    <LogSettingsModal
      service={{ service_id: "test-svc", name: "Test Service" } as ServiceConfig}
      open={true}
      onOpenChange={onOpenChange}
    />
  )

  await waitFor(() => expect(screen.getAllByText('1. Standard Fields').length).toBeGreaterThan(0))
  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])

  await waitFor(() => expect(screen.getAllByText('Define Custom Log Fields').length).toBeGreaterThan(0))

  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])

  await waitFor(() => expect(screen.getByText('Review Log Configuration Changes')).toBeDefined())

  await waitFor(() => expect(screen.getByText(/Custom Fields \(\d+\)/)).toBeDefined())
  expect(screen.getByText('My Custom Field')).toBeDefined()
  expect(screen.getByText('(x_custom)')).toBeDefined()
})

test('LogSettingsModal Deploy POSTs body wrapped in { log_fields }', async () => {
  const user = userEvent.setup()
  const onOpenChange = vi.fn()
  sseState.start.mockClear()

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({
          groups: [{ id: 'core', label: 'Core', fields: ['ip'] }],
          fields: [{ id: 'ip', label: 'IP Address', group: 'core', is_custom: false }],
          presets: {},
      })
    }
    return getOk({ log_fields: { groups: ['core'], field_overrides: {}, custom_fields: [] } })
  })

  const postSpy = vi.fn(async (_url?: string) => ({ data: { ok: true } }))
  vi.spyOn(apiLib.client, 'POST').mockImplementation(postSpy)

  renderWithQuery(
    <LogSettingsModal
      service={{ service_id: 'test-svc', name: 'Test Service' } as ServiceConfig}
      open={true}
      onOpenChange={onOpenChange}
    />
  )

  await waitFor(() => expect(screen.getAllByText('1. Standard Fields').length).toBeGreaterThan(0))
  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])
  await waitFor(() => expect(screen.getAllByText('Define Custom Log Fields').length).toBeGreaterThan(0))
  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])
  await waitFor(() => expect(screen.getAllByText('Review Log Configuration Changes').length).toBeGreaterThan(0))
  await user.click(screen.getAllByRole('button', { name: /Deploy to Fastly/i })[0])

  await waitFor(() => {
    expect(sseState.start).toHaveBeenCalledTimes(1)
  })

  const [url, body] = sseState.start.mock.calls[0]
  expect(url).toMatch(/^\/api\/services\/test-svc\/logging-settings\/update\?/)
  expect(body).toHaveProperty('log_fields')
  expect(body.log_fields).toHaveProperty('groups')
  expect(body.log_fields).toHaveProperty('field_overrides')
  expect(body.log_fields).toHaveProperty('custom_fields')
  const logFieldsCall = postSpy.mock.calls.find(([u]) =>
    typeof u === 'string' && u.includes('/log-fields')
  )
  expect(logFieldsCall).toBeUndefined()
})

test.each(['attached', 'managed'])('LogSettingsModal preserves scoring fields and respects %s capture', async (capture) => {
  const user = userEvent.setup()
  sseState.start.mockClear()

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({
        groups: [{ id: 'core', label: 'Core', fields: ['ip'] }],
        fields: [{ id: 'ip', label: 'IP Address', group: 'core', is_custom: false, typical_bytes: 24 }],
        presets: {},
      })
    }
    if (url.includes('/logging-settings')) {
      return getOk({ period: 60, sample_rate: 100, edge_only: true, custom_condition: '' })
    }
    return getOk({
      log_fields: {
        groups: ['core'],
        field_overrides: {},
        custom_fields: [
          { name: 'edge_score', label: 'Edge Score', description: 'Combined score', bytes_estimate: 4, enabled: true },
        ],
      },
    })
  })

  renderWithQuery(
    <LogSettingsModal
      service={{ service_id: 'test-svc', name: 'Test Service', capture } as ServiceConfig}
      open={true}
      onOpenChange={vi.fn()}
    />,
  )

  await waitFor(() => expect(screen.getByText('Session Scoring Fields')).toBeInTheDocument())
  expect(screen.getByText(/Est\. ~28 B \/ line/)).toBeInTheDocument()
  const heading = screen.getByText('Session Scoring Fields')
  const toggle = heading.closest('div')!.querySelector('[role="checkbox"]')
  await user.click(heading)
  const field = screen.getByRole('checkbox', { name: /Edge Score/ })
  if (capture === 'attached') {
    await user.click(field)
    expect(toggle).not.toBeChecked()
    expect(screen.getByText(/Est\. ~24 B \/ line/)).toBeInTheDocument()
  } else {
    expect(toggle).toHaveAttribute('aria-disabled', 'true')
    expect(field).toHaveAttribute('aria-disabled', 'true')
  }
  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])
  await waitFor(() => expect(screen.getAllByText('Define Custom Log Fields').length).toBeGreaterThan(0))
  await user.click(screen.getAllByRole('button', { name: /Next Step/i })[0])
  await waitFor(() => expect(screen.getAllByText('Review Log Configuration Changes').length).toBeGreaterThan(0))
  expect(screen.getByText(capture === 'attached' ? /~24 B \/ line/ : /~28 B \/ line/)).toBeInTheDocument()
  await user.click(screen.getAllByRole('button', { name: /Deploy to Fastly/i })[0])

  await waitFor(() => expect(sseState.start).toHaveBeenCalledTimes(1))
  const [, body] = sseState.start.mock.calls[0]
  expect(body.log_fields.custom_fields).toEqual([
    expect.objectContaining({ name: 'edge_score', enabled: capture !== 'attached' }),
  ])
})

test('LogSettingsModal has no axe-detectable a11y violations', async () => {
  const realError = console.error
  const actFilter = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => {
    if (typeof args[0] === 'string' && args[0].includes('not wrapped in act')) return
    realError(...args)
  })

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({
          groups: [{ id: 'core', label: 'Core', fields: ['ip'] }],
          fields: [{ id: 'ip', label: 'IP Address', group: 'core', is_custom: false }],
          presets: {},
      })
    }
    return getOk({ log_fields: { groups: ['core'], field_overrides: {} } })
  })

  const { container } = renderWithQuery(
    <LogSettingsModal
      service={{ service_id: 'test-svc', name: 'Test Service' } as ServiceConfig}
      open={true}
      onOpenChange={vi.fn()}
    />,
  )

  await waitFor(() => expect(screen.getByText('Log Period')).toBeDefined())

  const results = await axe(container, {
    rules: {
      'color-contrast': { enabled: false },
      region: { enabled: false },
    },
  })
  expect(results).toHaveNoViolations()
  actFilter.mockRestore()
})

test('submits valid custom field and displays validation errors when invalid', async () => {
  const realError = console.error
  const actFilter = vi
    .spyOn(console, 'error')
    .mockImplementation((...args: unknown[]) => {
      if (typeof args[0] === 'string' && args[0].includes('not wrapped in act')) return
      realError(...args)
    })
  const restoreActFilter = () => actFilter.mockRestore()

  vi.useFakeTimers({ shouldAdvanceTime: true })
  const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime })

  const onSave = vi.fn()
  const onOpenChange = vi.fn()

  vi.spyOn(apiLib.customFieldsApi, 'validateCustomVcl').mockResolvedValue({
    valid: true,
    errors: [],
    warnings: [],
    format_length_limit: 8000,
  })

  vi.spyOn(apiLib.customFieldsApi, 'createCustomField').mockRejectedValueOnce(
    new Error('Field name must be lowercase alphanumeric + underscore'),
  )

  renderWithQuery(
    <CustomFieldDrawer
      serviceId="test-svc"
      open={true}
      onOpenChange={onOpenChange}
      onSave={onSave}
      field={null}
    />,
  )

  await waitFor(() => expect(screen.getByText('Basic Information')).toBeDefined())

  const labelInput = screen.getByLabelText(/^Label/i)
  const nameInput = screen.getByLabelText(/^Field Name/i)
  const vclInput = screen.getByLabelText('VCL Log Expression')

  await user.type(labelInput, 'My Bad Field!')
  fireEvent.change(nameInput, { target: { value: 'BAD_NAME_!@#' } })
  await user.type(vclInput, 'req.http.Host')

  await act(async () => {
    await vi.advanceTimersByTimeAsync(500)
  })

  const saveBtn = screen.getByRole('button', { name: /save field/i })
  await waitFor(() => expect((saveBtn as HTMLButtonElement).disabled).toBe(false), {
    timeout: 500,
  })

  await user.click(saveBtn)

  await waitFor(() => {
    expect(
      screen.getByText('Field name must be lowercase alphanumeric + underscore'),
    ).toBeDefined()
  })

  fireEvent.change(nameInput, { target: { value: 'valid_name' } })

  vi.spyOn(apiLib.customFieldsApi, 'createCustomField').mockResolvedValueOnce(
    {
      _is_cached: false,
      field: {
        name: 'valid_name',
        label: 'My Bad Field!',
        description: '',
        vcl_log_expression: 'req.http.Host',
        collection_stage: 'edge',
        origin_log_frequency: 'all',
        sql_type: 'VARCHAR',
        value_type: 'string',
        bytes_estimate: 32,
        nullable: true,
        enabled: true,
        show_in_dashboard: false,
        show_in_logs: false,
        filterable: false,
      },
      warnings: [],
    },
  )

  await user.click(saveBtn)

  await waitFor(() => {
    expect(onSave).toHaveBeenCalled()
  })

  vi.useRealTimers()
  restoreActFilter()
})

test('CustomFieldDrawer has no axe-detectable a11y violations', async () => {
  vi.spyOn(apiLib.customFieldsApi, 'validateCustomVcl').mockResolvedValue({
    valid: true,
    errors: [],
    warnings: [],
    format_length_limit: 8000,
  })

  const { container } = renderWithQuery(
    <CustomFieldDrawer
      serviceId="test-svc"
      open={true}
      onOpenChange={vi.fn()}
      onSave={vi.fn()}
      field={null}
    />,
  )
  await waitFor(() => expect(screen.getByLabelText(/^Field Name/i)).toBeDefined())

  const results = await axe(container, {
    rules: {
      'color-contrast': { enabled: false },
      region: { enabled: false },
    },
  })
  expect(results).toHaveNoViolations()
})

test('renders custom fields and handles deletion', async () => {
  const user = userEvent.setup()
  vi.spyOn(apiLib.customFieldsApi, 'listCustomFields').mockResolvedValue({
    _is_cached: false,
    fields: [
      {
        name: 'test_field_1',
        label: 'Test Field One',
        description: 'A test field',
        vcl_log_expression: 'req.http.Host',
        collection_stage: 'edge',
        origin_log_frequency: 'all',
        sql_type: 'VARCHAR',
        value_type: 'string',
        bytes_estimate: 20,
        nullable: true,
        enabled: true,
        show_in_dashboard: true,
        show_in_logs: true,
        filterable: true,
      },
    ],
  })

  const deleteSpy = vi
    .spyOn(apiLib.customFieldsApi, 'deleteCustomField')
    .mockResolvedValue({} as components['schemas']['CustomFieldResponse'])

  renderWithQuery(<CustomFieldsManager serviceId="test-svc" />)

  await waitFor(() => expect(screen.getByText('Test Field One')).toBeDefined())
  expect(screen.getByText('test_field_1')).toBeDefined()
  expect(screen.getByText('VARCHAR')).toBeDefined()

  vi.spyOn(window, 'confirm').mockImplementation(() => true)

  const deleteBtn = screen.getByTitle('Delete')
  await user.click(deleteBtn)

  await waitFor(() => expect(deleteSpy).toHaveBeenCalledWith('test-svc', 'test_field_1'))
})

describe('DeleteDataDialog & TeardownDialog', () => {
  beforeEach(() => {
    resetState()
    useServiceStore.setState({ activeServiceId: 'some-other-active-service', isInitialized: true })
  })

  function renderDialog(props: Partial<React.ComponentProps<typeof DeleteDataDialog>> = {}) {
    const qc = createTestQueryClient()
    return render(
      <DeleteDataDialog
        service={{
          service_id: 'test-svc',
          name: 'Test Service',
        } as ServiceConfig}
        open={true}
        onOpenChange={vi.fn()}
        {...props}
      />,
      { wrapper: makeQueryWrapper(qc) },
    )
  }

  test('DeleteDataDialog shows ClickHouse and Fastly Object Storage Archive scope before confirming', async () => {
    sseState.status = 'idle'
    renderDialog()

    expect(screen.getByText('Delete Data: Test Service')).toBeDefined()
    expect(screen.getByText(/ClickHouse and canonical Archive Parquet in Fastly Object Storage/i)).toBeInTheDocument()
  })

  test('DeleteDataDialog keeps Delete Data disabled on a near-miss confirmation', async () => {
    sseState.status = 'idle'
    const user = userEvent.setup()

    renderDialog()

    const deleteBtn = screen.getByRole('button', { name: /^delete data$/i })
    const confirmInput = screen.getByLabelText(/type.*to confirm/i)

    await user.type(confirmInput, 'test service')
    expect((deleteBtn as HTMLButtonElement).disabled).toBe(true)

    await user.clear(confirmInput)
    await user.type(confirmInput, 'Test Servic')
    expect((deleteBtn as HTMLButtonElement).disabled).toBe(true)

    await user.type(confirmInput, 'e')
    expect((deleteBtn as HTMLButtonElement).disabled).toBe(false)
  })

  test('DeleteDataDialog explains the destructive scope and starts the SSE stream on confirm', async () => {
    sseState.status = 'idle'
    const user = userEvent.setup()
    const onOpenChange = vi.fn()
    const onComplete = vi.fn()

    renderDialog({ onOpenChange, onComplete })

    expect(screen.getByText('Delete Data: Test Service')).toBeDefined()
    expect(screen.getByText(/ClickHouse and canonical Archive Parquet in Fastly Object Storage/i)).toBeDefined()
    expect(screen.getByText(/preserved:/i)).toBeDefined()

    const deleteBtn = screen.getByRole('button', { name: /^delete data$/i })
    expect((deleteBtn as HTMLButtonElement).disabled).toBe(true)
    await user.type(screen.getByLabelText(/type.*to confirm/i), 'Test Service')
    expect((deleteBtn as HTMLButtonElement).disabled).toBe(false)
    await user.click(deleteBtn)

    await waitFor(() => {
      expect(mockStart).toHaveBeenCalledWith(
        '/api/admin/reset-logs?service_id=test-svc',
        { confirm: 'test-svc' },
      )
    })
  })

  test('DeleteDataDialog blocks the Cancel/Close path while streaming and only offers Stop', async () => {
    sseState.status = 'idle'
    const user = userEvent.setup()
    const onOpenChange = vi.fn()

    const qc = createTestQueryClient()
    const { rerender } = render(
      <DeleteDataDialog
        service={{ service_id: 'test-svc', name: 'Test Service' } as ServiceConfig}
        open={true}
        onOpenChange={onOpenChange}
      />,
      { wrapper: makeQueryWrapper(qc) },
    )

    await user.type(screen.getByLabelText(/type.*to confirm/i), 'Test Service')
    await user.click(screen.getByRole('button', { name: /^delete data$/i }))
    sseState.status = 'streaming'
    rerender(
      <DeleteDataDialog
        service={{ service_id: 'test-svc', name: 'Test Service' } as ServiceConfig}
        open={true}
        onOpenChange={onOpenChange}
      />,
    )

    expect(screen.queryByRole('button', { name: /cancel/i })).toBeNull()
    const stopBtn = screen.getByRole('button', { name: /^stop$/i })
    await user.click(stopBtn)
    expect(mockStop).toHaveBeenCalled()
  })

  test('TeardownDialog starts the SSE stream when the user enters a token and clicks Execute Teardown', async () => {
    const user = userEvent.setup()
    const onOpenChange = vi.fn()
    const onComplete = vi.fn()

    render(
      <TeardownDialog
        service={{ service_id: 'test-svc', name: 'Test Service', rum_enabled: true } as ServiceConfig}
        open={true}
        onOpenChange={onOpenChange}
        onComplete={onComplete}
      />,
    )

    expect(screen.getByText('Teardown: Test Service')).toBeDefined()

    const teardownBtn = screen.getByRole('button', { name: /execute teardown/i })
    expect((teardownBtn as HTMLButtonElement).disabled).toBe(true)

    const tokenInput = screen.getByLabelText(/fastly token with the/i)
    await user.type(tokenInput, 'test-admin-token-value')

    expect((teardownBtn as HTMLButtonElement).disabled).toBe(false)
    await user.click(teardownBtn)

    await waitFor(() => {
      expect(mockStart).toHaveBeenCalledWith(
        '/api/provision/teardown',
        {
          service_id: 'test-svc',
          remove_logging: true,
          remove_rum: true,
          remove_cdn: true,
          remove_bucket: true,
          remove_cloud_files: true,
          remove_cache: true,
          token: 'test-admin-token-value',
        },
      )
    })
  })

  test('TeardownDialog blocks whitespace tokens and a zero-action selection', async () => {
    const user = userEvent.setup()
    render(
      <TeardownDialog
        service={{ service_id: 'test-svc', name: 'Test Service', rum_enabled: true } as ServiceConfig}
        open={true}
        onOpenChange={vi.fn()}
      />,
    )

    const execute = screen.getByRole('button', { name: /execute teardown/i })
    const token = screen.getByLabelText(/fastly token with the/i)
    await user.type(token, '   ')
    expect(execute).toBeDisabled()

    await user.click(screen.getByRole('switch', { name: /remove request logging/i }))
    await user.click(screen.getByRole('switch', { name: /remove real user monitoring/i }))
    await user.click(screen.getByRole('switch', { name: /purge local database and cache/i }))
    expect(execute).toBeDisabled()
  })

  test('TeardownDialog hides the CDN proxy and local-cache rows in Cloud, which has neither', () => {
    setCloudModeRuntime(true)
    try {
      render(
        <TeardownDialog
          service={{ service_id: 'test-svc', name: 'Test Service', rum_enabled: true } as ServiceConfig}
          open={true}
          onOpenChange={vi.fn()}
        />,
      )
      expect(screen.queryByText(/Delete CDN VCL proxy service/i)).toBeNull()
      expect(screen.queryByText(/Purge local database and cache/i)).toBeNull()
      expect(screen.getByText(/Delete Fastly logging endpoint/i)).toBeDefined()
    } finally {
      setCloudModeRuntime(false)
    }
  })

})

describe('ProvisionWizard generated flags & collision-retry signaling', () => {
  it('marks fos_bucket_generated and cdn_domain_generated true on validate defaults and sends them in runDeploy', () => {
    let current = { ...INITIAL_CONFIG }
    const setConfig = vi.fn((updater: (prev: typeof INITIAL_CONFIG) => typeof INITIAL_CONFIG) => {
      current = updater(current)
    })
    const onSuccess = buildValidateOnSuccess({
      token: 'tok',
      setTokenInfo: vi.fn(),
      setConfig,
      setStep: vi.fn(),
      mode: 'provision',
    })
    onSuccess({
      service_name: 'Acme Store',
      defaults: {
        endpoint_name: 'Fastly Object Storage Logs',
        fos_region: 'us-east-1',
        fos_bucket_name: 'fla-0123456789abcdef01234567',
        cdn_prefix: 'fla-fedcba9876543210fedcba98',
      },
    } as never)

    expect(current.fos_bucket_generated).toBe(true)
    expect(current.cdn_domain_generated).toBe(true)

    const start = vi.fn()
    runDeploy({
      token: 'tok',
      selectedService: { id: 'svc-1', name: 'Acme Store' } as never,
      config: current,
      setIsDeploying: vi.fn(),
      start,
    })
    expect(start).toHaveBeenCalledWith(
      '/api/provision/execute',
      expect.objectContaining({
        bucket_generated: true,
        cdn_domain_generated: true,
      }),
    )
  })

  it('keeps fos_bucket_name read-only and clears cdn_domain_generated to false when user edits CDN prefix in StorageStep', () => {
    let latestConfig = {
      ...INITIAL_CONFIG,
      logging_enabled: true,
      fos_bucket_name: 'fla-0123456789abcdef01234567',
      fos_bucket_generated: true,
      cdn_prefix: 'fla-fedcba9876543210fedcba98',
      cdn_domain_generated: true,
    }
    const setConfig = vi.fn((next: typeof latestConfig) => {
      latestConfig = next
    })
    const makeState = () =>
      makeFooterState({
        step: 'storage',
        checkDomain: vi.fn(),
        setConfig,
        domainMessage: '',
        config: latestConfig,
      } as Partial<WizardState>)

    renderWithQuery(<StorageStep s={makeState()} />)
    expect(screen.getByTestId('provision-bucket-readonly')).toHaveTextContent('fla-0123456789abcdef01234567')
    expect(screen.queryByDisplayValue('fla-0123456789abcdef01234567')).not.toBeInTheDocument()

    const cdnInput = screen.getByDisplayValue('fla-fedcba9876543210fedcba98')
    fireEvent.change(cdnInput, { target: { value: 'my-custom-cdn' } })
    expect(latestConfig.cdn_prefix).toBe('my-custom-cdn')
    expect(latestConfig.cdn_domain_generated).toBe(false)

    const start = vi.fn()
    runDeploy({
      token: 'tok',
      selectedService: { id: 'svc-1', name: 'Acme Store' } as never,
      config: latestConfig,
      setIsDeploying: vi.fn(),
      start,
    })
    expect(start).toHaveBeenCalledWith(
      '/api/provision/execute',
      expect.objectContaining({
        bucket_generated: true,
        cdn_domain_generated: false,
      }),
    )
  })
})

test('LogSettingsModal shows Save & View Terraform for terraform storage_mode and opens ServiceTerraformDialog on done', async () => {
  const user = userEvent.setup()
  resetState()
  sseState.status = 'idle'
  mockStart.mockClear()

  vi.spyOn(apiLib.client, 'GET').mockImplementation(async (url: string) => {
    if (url.includes('/api/log-fields/catalog')) {
      return getOk({ groups: [{ id: 'core', label: 'Core', fields: ['ip'] }], fields: [{ id: 'ip', label: 'IP', group: 'core', is_custom: false }], presets: {} })
    }
    return getOk({ log_fields: { groups: ['core'], field_overrides: {}, custom_fields: [] }, period: 60, sample_rate: 100, edge_only: true, custom_condition: '' })
  })
  server.use(
    http.get(`${API_BASE}/api/services/:service_id/terraform/preview`, () =>
      HttpResponse.json({ instructions: '# Service TF guide', 'logging_service.tf.json': '{"resource":{}}' }),
    ),
  )

  const tfService = { service_id: 'svc-tf-modal', name: 'TF Modal Service', storage_mode: 'terraform', fos_bucket: 'fla-0123456789abcdef01234567' } as unknown as ServiceConfig
  const qc = createTestQueryClient()
  const { rerender } = renderWithQuery(
    <LogSettingsModal service={tfService} open={true} onOpenChange={vi.fn()} />,
    { queryClient: qc },
  )

  await waitFor(() => expect(screen.getByText('1. Standard Fields')).toBeInTheDocument())
  await user.click(screen.getByRole('button', { name: /Next Step/i }))
  await waitFor(() => expect(screen.getByText('Define Custom Log Fields')).toBeInTheDocument())
  await user.click(screen.getByRole('button', { name: /Next Step/i }))
  await waitFor(() => expect(screen.getByText('Review Log Configuration Changes')).toBeInTheDocument())

  const saveTfBtn = screen.getByRole('button', { name: /Save & View Terraform/i })
  expect(saveTfBtn).toBeEnabled()
  await user.click(saveTfBtn)
  await waitFor(() => expect(mockStart).toHaveBeenCalledTimes(1))

  sseState.status = 'done'
  sseState.isDone = true
  rerender(<LogSettingsModal service={tfService} open={true} onOpenChange={vi.fn()} />)

  const viewTfBtn = await screen.findByRole('button', { name: /^View Terraform$/i })
  await user.click(viewTfBtn)
  expect(await screen.findByText(/Terraform Configuration — TF Modal Service/i)).toBeInTheDocument()
  expect(await screen.findByText(/# Service TF guide/)).toBeInTheDocument()
})
