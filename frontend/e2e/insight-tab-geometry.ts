import type { Page } from '@playwright/test'

export async function insightTabBoxes(page: Page, keys: readonly string[]) {
  return page.evaluate(tabKeys => tabKeys.map(key => {
    const tab = document.querySelector(`button[data-tab="${key}"], button[data-alias="${key}"]`)
    if (!tab || tab.getClientRects().length === 0) return null
    const box = tab.getBoundingClientRect()
    return { y: box.y, height: box.height }
  }), keys)
}
