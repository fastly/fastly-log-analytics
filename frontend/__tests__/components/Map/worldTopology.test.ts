import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, it } from 'vitest'
import { feature } from 'topojson-client'
import type { GeometryCollection, Topology } from 'topojson-specification'
import type { FeatureCollection } from 'geojson'
import { NORMALIZE_COUNTRY } from '@/components/Map/NetworkMap/types'
import { resolveCountryName } from '@/lib/utils'

const topo = JSON.parse(
  readFileSync(path.resolve(__dirname, '../../../public/geo/world.topo.json'), 'utf8'),
) as Topology<{ world: GeometryCollection }>
const fc = feature(topo, topo.objects.world) as FeatureCollection
const names = new Set(fc.features.map((f) => f.properties?.name as string))

// The country maps colour a feature by matching its name to the English
// region name of the ISO code in the logs (ChoroplethMap, NetworkMap).
const mapName = (code: string) => {
  const english = resolveCountryName(code)
  return NORMALIZE_COUNTRY[english] || english
}

describe('world.topo.json', () => {
  it('gives every feature a unique alpha-3 id and a name', () => {
    const ids = fc.features.map((f) => f.id)
    expect(ids.every((id) => typeof id === 'string' && /^[A-Z]{3}$/.test(id))).toBe(true)
    expect(new Set(ids).size).toBe(ids.length)
    expect(fc.features.every((f) => typeof f.properties?.name === 'string' && f.properties.name)).toBe(true)
  })

  it.each([
    'US', 'GB', 'FR', 'DE', 'JP', 'BR', 'IN', 'AU', 'ZA', 'CZ', 'TR', 'CI', 'CD', 'MM',
    'SG', 'HK', 'BH', 'MT', 'LU', 'RS', 'MK', 'GF', 'RE', 'PR', 'XK', 'RU', 'KR', 'VN',
  ])('has a feature that %s traffic colours', (code) => {
    expect(names).toContain(mapName(code))
  })

  it('maps every NORMALIZE_COUNTRY target to a feature in world.topo.json', () => {
    for (const target of Object.values(NORMALIZE_COUNTRY)) {
      expect(names).toContain(target)
    }
  })
})
