import type { components } from './api.generated'

export type ProductRole = components['schemas']['ProductRole']

export interface ProductRoleCapabilities {
  edition: 'high_scale' | 'cloud'
  invitable_roles?: readonly unknown[] | null
}

const PRODUCT_ROLES = new Set<ProductRole>(['admin', 'analyst', 'analyst_masked'])

export function normalizeProductRole(value: unknown): ProductRole {
  if (value === 'analyst-no-pii') return 'analyst_masked'
  return PRODUCT_ROLES.has(value as ProductRole) ? value as ProductRole : 'analyst_masked'
}

export function productRoleFromBootstrap(value: unknown): ProductRole {
  const bootstrap = value as {
    role?: unknown
    product_role?: unknown
    user?: { role?: unknown } | null
    settings?: {
      role?: unknown
      product_role?: unknown
      is_remote_analyst?: unknown
      mask_ips?: unknown
    } | null
  } | null | undefined
  const settings = bootstrap?.settings
  const explicitRole =
    bootstrap?.product_role ??
    bootstrap?.role ??
    bootstrap?.user?.role ??
    settings?.product_role ??
    settings?.role

  if (explicitRole !== undefined && explicitRole !== null && explicitRole !== '') {
    const role = normalizeProductRole(explicitRole)
    return settings?.mask_ips === true && role !== 'analyst_masked'
      ? 'analyst_masked'
      : role
  }
  if (settings?.is_remote_analyst === true) {
    return settings.mask_ips === true ? 'analyst_masked' : 'analyst'
  }
  if (settings?.is_remote_analyst === false && settings.mask_ips !== true) return 'admin'
  return 'analyst_masked'
}

export const productRoleIsAnalyst = (role: ProductRole): boolean => role !== 'admin'

export const productRoleMasksPii = (role: ProductRole): boolean => role === 'analyst_masked'

const ROLE_LABELS: Record<ProductRole, string> = {
  admin: 'Admin',
  analyst: 'Analyst',
  analyst_masked: 'Analyst (masked)',
}

export function getProductRoleOptions(capabilities: ProductRoleCapabilities) {
  const fallback: ProductRole[] = capabilities.edition === 'cloud'
    ? ['admin', 'analyst', 'analyst_masked']
    : ['analyst', 'analyst_masked']
  const configured = capabilities.invitable_roles
  const invitable = new Set<ProductRole>(
    Array.isArray(configured)
      ? configured.flatMap((role) => {
          if (role === 'analyst-no-pii') return ['analyst_masked' as const]
          return PRODUCT_ROLES.has(role as ProductRole) ? [role as ProductRole] : []
        })
      : fallback,
  )

  return (['admin', 'analyst', 'analyst_masked'] as const).map((value) => ({
    value,
    label: ROLE_LABELS[value],
    invitable: invitable.has(value),
  }))
}
