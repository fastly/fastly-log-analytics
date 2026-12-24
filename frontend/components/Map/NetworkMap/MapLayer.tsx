'use client'

import { useEffect, useRef, type MutableRefObject } from 'react'
import * as maplibregl from 'maplibre-gl'
import countryMapData from '@/lib/country-codes.json'
import { CHART_COLORS } from '@/lib/utils'
import {
  rafThrottle,
  countryFill,
  observeMapResize,
  type MapFillColor,
  addCountryBaseLayer,
  updateCountryBaseLayerTheme,
  createBaseMap,
  type NetworkMapData,
  type MapCity,
  type CityTooltipData,
  type TooltipInfo,
} from './types'

const A2_TO_A3: Record<string, string> = countryMapData

function cityMetric(c: MapCity, metric: string): number | null {
  const v = (c as Record<string, unknown>)[metric]
  if (typeof v === 'number' && Number.isFinite(v)) return v
  return null
}

const asCityString = (v: unknown): string => (typeof v === 'string' ? v : '')

const SCORE_BANDS: Record<string, { highIsGood: boolean; t: [number, number, number] }> = {
  health_score: { highIsGood: true, t: [90, 70, 50] },
  throughput_bps: { highIsGood: true, t: [100_000_000, 10_000_000, 1_000_000] },
  rtt_med_us: { highIsGood: false, t: [50_000, 150_000, 300_000] },
  avg_ploss: { highIsGood: false, t: [0.01, 0.05, 0.10] },
  error_pct: { highIsGood: false, t: [1, 5, 10] },
}

export function getScoreColor(val: number | null, metric: string): string {
  if (val == null) return 'transparent'
  const band = SCORE_BANDS[metric]
  if (!band) return CHART_COLORS.info
  const [g, y, o] = band.t
  if (band.highIsGood) {
    if (val >= g) return '#22c55e'
    if (val >= y) return '#eab308'
    if (val >= o) return '#f97316'
    return CHART_COLORS.danger
  }
  if (val <= g) return '#22c55e'
  if (val <= y) return '#eab308'
  if (val <= o) return '#f97316'
  return CHART_COLORS.danger
}

export interface UseMapInitArgs {
  mapContainer: MutableRefObject<HTMLDivElement | null>
  isDark: boolean
  isDarkRef: MutableRefObject<boolean>
  cbsaDataRef: MutableRefObject<Record<number, CityTooltipData>>
  setTooltip: (t: TooltipInfo | null) => void
  onMapError?: () => void
}

/**
 * Initializes the MapLibre instance, adds sources/layers, and wires hover
 * handlers for the city-scatter and cbsa-fill layers.
 */
export function useMapInit({
  mapContainer,
  isDark,
  isDarkRef,
  cbsaDataRef,
  setTooltip,
  onMapError,
}: UseMapInitArgs): MutableRefObject<maplibregl.Map | null> {
  const map = useRef<maplibregl.Map | null>(null)
  // Callers pass an inline callback; keeping it out of the effect deps stops every render from rebuilding the map.
  const onMapErrorRef = useRef(onMapError)
  useEffect(() => {
    onMapErrorRef.current = onMapError
  }, [onMapError])
  useEffect(() => {
    if (!mapContainer.current) return
    let stopResizeObserver: (() => void) | null = null

    if (!map.current) {
      try {
        map.current = createBaseMap(maplibregl, mapContainer.current, {
          renderWorldCopies: false,
          zoom: 1,
          cooperativeGestures: true,
        })
        map.current.on('error', (e) => {
          console.error('[NetworkMap:map] MapLibre error event:', e)
        })
        stopResizeObserver = observeMapResize(mapContainer.current, () => map.current)

        map.current.on('load', () => {
          if (!map.current) return
          const noTransition = { duration: 0, delay: 0 }
          map.current.addSource('cbsa', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
          map.current.addSource('heatmap', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
          addCountryBaseLayer(map.current, {
            isDark: isDarkRef.current,
            extraPaint: { 'fill-opacity': 0.8, 'fill-color-transition': noTransition },
          })
          map.current.addLayer({
            id: 'cbsa-fill',
            type: 'fill',
            source: 'cbsa',
            paint: { 'fill-opacity': 0.7, 'fill-color': 'transparent' },
          })
          map.current.addLayer({
            id: 'city-scatter',
            type: 'circle',
            source: 'heatmap',
            paint: {
              'circle-radius': ['get', 'radius'],
              'circle-color': ['get', 'color'],
              'circle-opacity': 0.8,
              'circle-stroke-width': 1,
              'circle-stroke-color': isDarkRef.current ? '#18181b' : '#ffffff',
            },
          })

          // Paint transitions default to 300ms and cross-fade colors between playback frames.
          if (map.current.getLayer('countries')) {
            map.current.setPaintProperty('countries', 'fill-color-transition', noTransition)
          }
          map.current.setPaintProperty('cbsa-fill', 'fill-color-transition', noTransition)

          const pushTooltip = (e: maplibregl.MapLayerMouseEvent, cityData: CityTooltipData) => {
            setTooltip({
              clientX: e.originalEvent.clientX,
              clientY: e.originalEvent.clientY,
              city: asCityString(cityData.city),
              country: asCityString(cityData.country) || undefined,
              cityData,
            })
          }

          const bindHover = (
            layer: string,
            resolveData: (f: maplibregl.MapGeoJSONFeature) => CityTooltipData | undefined,
          ) => {
            if (!map.current) return
            map.current.on('mouseenter', layer, (e) => {
              if (!e.features?.length || !map.current) return
              const cityData = resolveData(e.features[0])
              if (!cityData) return
              map.current.getCanvas().style.cursor = 'pointer'
              pushTooltip(e, cityData)
            })
            map.current.on(
              'mousemove',
              layer,
              rafThrottle((e: maplibregl.MapLayerMouseEvent) => {
                if (!e.features?.length) return
                const cityData = resolveData(e.features[0])
                if (cityData) pushTooltip(e, cityData)
              }),
            )
            map.current.on('mouseleave', layer, () => {
              if (map.current) map.current.getCanvas().style.cursor = ''
              setTooltip(null)
            })
          }

          bindHover('city-scatter', (f) => f.properties ?? {})
          bindHover('cbsa-fill', (f) => cbsaDataRef.current[Number(f.properties?.cbsa_code)])
        })
      } catch {
        map.current = null
        onMapErrorRef.current?.()
      }
    }
    return () => {
      setTooltip(null)
      stopResizeObserver?.()
      map.current?.remove()
      map.current = null
    }
  }, [cbsaDataRef, isDarkRef, mapContainer, setTooltip])

  useEffect(() => {
    if (!map.current) return
    updateCountryBaseLayerTheme(map.current, isDark)
    if (map.current.getLayer('city-scatter')) {
      map.current.setPaintProperty('city-scatter', 'circle-stroke-color', isDark ? '#18181b' : '#ffffff')
    }
  }, [isDark])
  return map
}

export interface UseMapDataArgs {
  map: MutableRefObject<maplibregl.Map | null>
  cbsaDataRef: MutableRefObject<Record<number, CityTooltipData>>
  data: NetworkMapData | null | undefined
  bucketIdx: number
  metric: string
  isDark: boolean
  setTooltip: (t: TooltipInfo | null) => void
}

type MapBucket = NonNullable<NetworkMapData['map_buckets']>[number]

export function findMapBucket(
  mapBuckets: NetworkMapData['map_buckets'],
  bucketIdx: number,
): MapBucket | undefined {
  if (!mapBuckets || mapBuckets.length === 0) return undefined
  if (mapBuckets.some((b) => b.bucket_idx != null)) {
    return mapBuckets.find((b) => b.bucket_idx === bucketIdx)
  }
  return mapBuckets[bucketIdx]
}

/**
 * Pushes the current bucket's city data into the map's heatmap source and
 * recomputes per-country and per-CBSA fill colors.
 */
export function useMapData({ map, cbsaDataRef, data, bucketIdx, metric, isDark, setTooltip }: UseMapDataArgs) {
  const cbsaLoadedRef = useRef(false)
  useEffect(() => {
    if (!map.current) cbsaLoadedRef.current = false
  }, [map, data])
  useEffect(() => {
    if (!map.current || !data?.map_buckets) return
    const mapBuckets = data.map_buckets
    const cityEntries = data.cities ?? []
    let pendingStyleDataHandler: (() => void) | null = null

    const updateMap = () => {
      if (!map.current) return
      if (!map.current.getLayer('countries') || !map.current.getSource('heatmap')) {
        if (pendingStyleDataHandler) map.current.off('styledata', pendingStyleDataHandler)
        const onStyleData = () => {
          if (map.current?.getLayer('countries') && map.current?.getSource('heatmap')) {
            map.current.off('styledata', onStyleData)
            pendingStyleDataHandler = null
            updateMap()
          }
        }
        pendingStyleDataHandler = onStyleData
        map.current.on('styledata', onStyleData)
        return
      }

      setTooltip(null)
      const bucketData = findMapBucket(mapBuckets, bucketIdx)
      if (!bucketData?.cities) {
        const src = map.current.getSource('heatmap') as maplibregl.GeoJSONSource | undefined
        src?.setData({ type: 'FeatureCollection', features: [] })
        cbsaDataRef.current = {}
        return
      }

      const resolveCity = (c: MapCity) => {
        const entry = c.city_idx >= 0 && c.city_idx < cityEntries.length ? cityEntries[c.city_idx] : undefined
        return { name: entry?.name ?? '', lat: entry?.lat ?? null, lon: entry?.lon ?? null }
      }

      const features: GeoJSON.Feature[] = []
      const cbsaColors: Record<number, string> = {}
      const countryScores: Record<string, { sum: number; count: number }> = {}
      const nextCbsaData: Record<number, CityTooltipData> = {}

      bucketData.cities.forEach((c) => {
        const val = cityMetric(c, metric)
        const reqs = c.reqs
        const color = getScoreColor(val, metric)
        const city = resolveCity(c)

        if (c.country) {
          const a3 = A2_TO_A3[c.country]
          if (a3 && val != null) {
            if (!countryScores[a3]) countryScores[a3] = { sum: 0, count: 0 }
            countryScores[a3].sum += val * reqs
            countryScores[a3].count += reqs
          }
        }

        const cbsaId = Number(c.metro_code)
        const isUsCbsa = Number.isFinite(cbsaId) && cbsaId >= 10000 && cbsaId <= 99999 && (!c.country || c.country === 'US')
        if (c.metro_code && isUsCbsa) {
          cbsaColors[cbsaId] = color
          nextCbsaData[cbsaId] = { ...c, city: city.name }
        } else if (city.lat != null && city.lon != null) {
          features.push({
            type: 'Feature',
            geometry: { type: 'Point', coordinates: [city.lon, city.lat] },
            properties: {
              city: city.name,
              country: c.country || '',
              color,
              radius: Math.max(3, Math.min(15, Math.log10(reqs + 1) * 2.5)),
              reqs,
              health_score: c.health_score,
              rtt_med_us: c.rtt_med_us,
              avg_ploss: c.avg_ploss,
              error_pct: c.error_pct,
              throughput_bps: c.throughput_bps,
            },
          })
        }
      })

      cbsaDataRef.current = nextCbsaData

      const matchCountry: unknown[] = ['match', ['to-string', ['id']]]
      Object.entries(countryScores).forEach(([a3, stats]) => {
        matchCountry.push(a3, getScoreColor(stats.sum / stats.count, metric))
      })
      matchCountry.push(countryFill(isDark))

      map.current.setPaintProperty(
        'countries',
        'fill-color',
        (Object.keys(countryScores).length > 0 ? matchCountry : countryFill(isDark)) as MapFillColor,
      )

      const source = map.current.getSource('heatmap') as maplibregl.GeoJSONSource
      source?.setData({ type: 'FeatureCollection', features })

      if (map.current.getLayer('cbsa-fill')) {
        const cbsaEntries = Object.entries(cbsaColors)
        if (cbsaEntries.length > 0) {
          if (!cbsaLoadedRef.current) {
            const cbsaSource = map.current.getSource('cbsa') as maplibregl.GeoJSONSource | undefined
            cbsaSource?.setData('/geo/cbsa.geojson')
            cbsaLoadedRef.current = true
          }
          const matchCbsa: unknown[] = ['match', ['get', 'cbsa_code']]
          cbsaEntries.forEach(([code, color]) => {
            matchCbsa.push(Number(code), color)
          })
          matchCbsa.push('transparent')
          map.current.setPaintProperty('cbsa-fill', 'fill-color', matchCbsa as MapFillColor)
        } else {
          map.current.setPaintProperty('cbsa-fill', 'fill-color', 'transparent')
        }
      }
    }

    updateMap()
    const currentMap = map.current
    return () => {
      if (pendingStyleDataHandler) {
        currentMap?.off('styledata', pendingStyleDataHandler)
        pendingStyleDataHandler = null
      }
    }
  }, [bucketIdx, data, metric, isDark, cbsaDataRef, map, setTooltip])
}

export const MapLayer = { getScoreColor, findMapBucket, useMapInit, useMapData }
