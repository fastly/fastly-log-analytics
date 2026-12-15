import { describe, expect, it } from 'vitest'

import {
  getProductRoleOptions,
  normalizeProductRole,
  productRoleFromBootstrap,
  productRoleIsAnalyst,
  productRoleMasksPii,
} from '@/types/product-role'

describe('product role normalization', () => {
  it('normalizes canonical and one-release legacy role values', () => {
    expect(normalizeProductRole('admin')).toBe('admin')
    expect(normalizeProductRole('analyst')).toBe('analyst')
    expect(normalizeProductRole('analyst_masked')).toBe('analyst_masked')
    expect(normalizeProductRole('analyst-no-pii')).toBe('analyst_masked')
  })

  it.each([undefined, null, '', 'owner', 'ADMIN', 0])(
    'fails closed for missing or unknown role %p',
    (role) => {
      expect(normalizeProductRole(role)).toBe('analyst_masked')
    },
  )

  it('keeps ordinary analysts unmasked and masks only analyst_masked', () => {
    expect(productRoleIsAnalyst('analyst')).toBe(true)
    expect(productRoleMasksPii('analyst')).toBe(false)
    expect(productRoleMasksPii('admin')).toBe(false)
    expect(productRoleMasksPii('analyst_masked')).toBe(true)
  })

  it('reads canonical bootstrap roles and accepts legacy bootstrap fields', () => {
    expect(productRoleFromBootstrap({ user: { role: 'analyst_masked' } })).toBe('analyst_masked')
    expect(productRoleFromBootstrap({ user: { role: 'analyst-no-pii' } })).toBe('analyst_masked')
    expect(productRoleFromBootstrap({
      settings: { is_remote_analyst: true, mask_ips: false },
    })).toBe('analyst')
    expect(productRoleFromBootstrap({
      settings: { is_remote_analyst: true, mask_ips: true },
    })).toBe('analyst_masked')
    expect(productRoleFromBootstrap({
      settings: { is_remote_analyst: false, mask_ips: false },
    })).toBe('admin')
  })

  it('never infers admin from absent, unknown, or contradictory bootstrap data', () => {
    expect(productRoleFromBootstrap({})).toBe('analyst_masked')
    expect(productRoleFromBootstrap({ user: { role: 'owner' } })).toBe('analyst_masked')
    expect(productRoleFromBootstrap({
      user: { role: 'admin' },
      settings: { mask_ips: true },
    })).toBe('analyst_masked')
  })
})

describe('invitable product roles', () => {
  it('shows the shared vocabulary but disables High-Scale Admin', () => {
    expect(getProductRoleOptions({
      edition: 'high_scale',
      invitable_roles: ['analyst', 'analyst_masked'],
    })).toEqual([
      { value: 'admin', label: 'Admin', invitable: false },
      { value: 'analyst', label: 'Analyst', invitable: true },
      { value: 'analyst_masked', label: 'Analyst (masked)', invitable: true },
    ])
  })

  it('allows Cloud to invite Admin explicitly', () => {
    expect(getProductRoleOptions({
      edition: 'cloud',
      invitable_roles: ['admin', 'analyst', 'analyst_masked'],
    }).find((option) => option.value === 'admin')).toEqual({
      value: 'admin',
      label: 'Admin',
      invitable: true,
    })
  })
})
