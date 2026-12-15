import { beforeEach, describe, expect, it } from 'vitest'
import type { Page } from '@playwright/test'
import { insightTabBoxes } from '../e2e/insight-tab-geometry'

const keys = ['all', 'security', 'origin', 'edge', 'network', 'traffic']

describe('Insights tab geometry', () => {
  let top: number
  let page: Page

  beforeEach(() => {
    top = 100
    document.body.innerHTML = keys.map(key => `<button data-tab="${key}">${key}</button>`).join('')
    for (const button of document.querySelectorAll('button')) {
      button.getBoundingClientRect = () => ({
        x: 0, y: top, top, left: 0, right: 100, bottom: top + 44, width: 100, height: 44,
        toJSON: () => ({}),
      })
      button.getClientRects = () => [button.getBoundingClientRect()] as unknown as DOMRectList
    }

    page = {
      locator: (selector: string) => {
        const locator = {
          or: () => locator,
          first: () => locator,
          boundingBox: async () => {
            const button = document.querySelector(selector) as HTMLButtonElement | null
            const box = button?.getBoundingClientRect() ?? null
            if (selector.includes('"edge"')) top = 120
            return box
          },
        }
        return locator
      },
      evaluate: async (fn: (keys: string[]) => unknown, args: string[]) => fn(args),
    } as unknown as Page
  })

  it('compares a single layout even when separate requests straddle a reflow', async () => {
    const boxes = await insightTabBoxes(page, keys)
    expect(boxes).toHaveLength(6)
    expect(boxes.every(box => box !== null && box.y === boxes[0]!.y && box.height === boxes[0]!.height)).toBe(true)
  })

  it('preserves actual misalignment and missing tabs', async () => {
    const traffic = document.querySelector<HTMLButtonElement>('[data-tab="traffic"]')!
    traffic.getBoundingClientRect = () => ({
      x: 0, y: 120, top: 120, left: 0, right: 100, bottom: 170, width: 100, height: 50,
      toJSON: () => ({}),
    })
    const boxes = await insightTabBoxes(page, keys)
    expect(boxes[5]!.y - boxes[0]!.y).toBe(20)
    expect(boxes[5]!.height - boxes[0]!.height).toBe(6)
    traffic.remove()
    expect((await insightTabBoxes(page, keys))[5]).toBeNull()
  })

  it('resolves aliases and rejects a tab without a layout box', async () => {
    const edge = document.querySelector<HTMLButtonElement>('[data-tab="edge"]')!
    edge.removeAttribute('data-tab')
    edge.dataset.alias = 'edge'
    expect((await insightTabBoxes(page, keys))[3]).toEqual({ y: 100, height: 44 })
    edge.getClientRects = () => [] as unknown as DOMRectList
    expect((await insightTabBoxes(page, keys))[3]).toBeNull()
  })
})
