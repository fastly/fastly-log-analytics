'use client'

import { useState, useCallback, useRef, useEffect } from 'react'
import { buildServiceHref } from '@/lib/utils'
import { useServiceStore } from '@/stores/filterStore'
import { buildStreamRequest, extractSSEFrameData, extractSSEFrameEvent, parseSSEJson } from './sseStreamAppliers'
import { runEventStream } from './useEventStream'

export * from './sseStreamAppliers'
export * from './useEventStream'
export * from './useAdminStream'
export * from './useClipboardToast'
export * from './usePersistentPreferences'

export type SSEStatus = 'idle' | 'streaming' | 'done' | 'error'
export interface SSELine {
  type?: string
  message?: string
  _id?: number
  [key: string]: unknown
}

export interface UseSSEOptions<T = SSELine> {
  maxLines?: number
  reconnect?: boolean
  transform?: (line: SSELine) => T | null
}

export function useSSE<T = SSELine>({ maxLines, transform, reconnect = false }: UseSSEOptions<T> = {}) {
  const [lines, setLines] = useState<T[]>([])
  const [status, setStatus] = useState<SSEStatus>('idle')
  const [error, setError] = useState<string | null>(null)
  const abortRef = useRef<AbortController | null>(null)
  const requestIdRef = useRef<number>(0)
  const mountedRef = useRef<boolean>(true)
  const lineSeqRef = useRef<number>(0)
  const transformRef = useRef(transform)
  useEffect(() => {
    transformRef.current = transform
  }, [transform])

  const stop = useCallback(() => {
    if (abortRef.current) {
      try {
        abortRef.current.abort()
      } catch {
      }
      abortRef.current = null
    }
    requestIdRef.current++
    if (mountedRef.current) setStatus('idle')
  }, [])

  const start = useCallback(
    async (urlPath: string, body?: Record<string, unknown>, extraHeaders?: Record<string, string>) => {
      stop()
      const serviceId = useServiceStore.getState().activeServiceId
      let finalUrlPath = urlPath
      if (serviceId && !finalUrlPath.includes('service=') && !finalUrlPath.includes('/services/')) {
        finalUrlPath = buildServiceHref(finalUrlPath, serviceId)
      }
      if (mountedRef.current) {
        setLines([])
        setStatus('streaming')
        setError(null)
        lineSeqRef.current = 0
      }
      const currentReqId = requestIdRef.current
      const abort = new AbortController()
      abortRef.current = abort
      const isActive = () => currentReqId === requestIdRef.current && mountedRef.current
      let terminal = false

      try {
        const request = buildStreamRequest({
          path: finalUrlPath,
          serviceId,
          method: body ? 'POST' : 'GET',
          body: body ? JSON.stringify(body) : undefined,
          cache: 'no-store',
          extraHeaders: { 'Content-Type': 'application/json', 'Cache-Control': 'no-cache', ...extraHeaders },
        })
        await runEventStream({
          ...request,
          signal: abort.signal,
          isActive,
          onOpen: reconnect ? () => setStatus('streaming') : undefined,
          onReconnect: reconnect && !body ? () => setStatus('idle') : undefined,
          onFrame: (frame) => {
            if (!isActive()) return
            const frameEvent = extractSSEFrameEvent(frame)
            const dataStr = extractSSEFrameData(frame)
            if (!dataStr) return
            const data = parseSSEJson<SSELine>(dataStr)
            if (!data) {
              console.error('Failed to parse SSE message:', dataStr)
              return
            }
            let finalStatus: SSEStatus | null = null
            let finalError: string | null = null
            if (data.type === 'done') finalStatus = 'done'
            else if (data.type === 'error') {
              finalStatus = 'error'
              finalError = typeof data.message === 'string' ? data.message : 'Unknown error'
            }
            if (mountedRef.current) {
              const stamped: SSELine = {
                ...data,
                ...(data.event === undefined && frameEvent ? { event: frameEvent } : {}),
                _id: ++lineSeqRef.current,
              }
              const transformed = transformRef.current ? transformRef.current(stamped) : (stamped as unknown as T)
              if (transformed !== null) {
                setLines((prev) => {
                  const next = [...prev, transformed]
                  return maxLines && next.length > maxLines ? next.slice(next.length - maxLines) : next
                })
              }
              if (finalStatus) {
                terminal = true
                setStatus(finalStatus)
                if (finalError) setError(finalError)
                abort.abort()
              }
            }
          },
        })
        if (!isActive()) return
        if (terminal) return
        setStatus((prev) => {
          if (prev === 'streaming') {
            setError('Connection closed unexpectedly before completion.')
            return 'error'
          }
          return prev
        })
      } catch (err) {
        if (!isActive() || terminal) return
        setStatus('error')
        if (err instanceof TypeError && (err.message === 'Failed to fetch' || err.message.includes('network error'))) {
          setError('Backend API unreachable. Ensure the FastAPI server is running (usually on port 8000).')
        } else {
          setError(err instanceof Error ? err.message : 'Unknown error')
        }
      } finally {
        if (abortRef.current === abort) abortRef.current = null
      }
    },
    [stop, maxLines, reconnect],
  )

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      if (abortRef.current) {
        try {
          abortRef.current.abort()
        } catch {
        }
        abortRef.current = null
      }
    }
  }, [])

  const reset = useCallback(() => {
    stop()
    if (mountedRef.current) {
      setLines([])
      setStatus('idle')
      setError(null)
    }
  }, [stop])

  return { lines, status, isDone: status === 'done' || status === 'error', error, start, stop, reset }
}
