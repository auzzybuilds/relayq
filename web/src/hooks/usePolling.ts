import { useCallback, useEffect, useRef, useState } from 'react'

export interface PollingState<T> {
  data: T | undefined
  error: string | undefined
  loading: boolean
  updatedAt: number | undefined
  refresh: () => void
}

/**
 * Runs an async fetcher immediately and then every intervalMs. A change of
 * `key` restarts the cycle (for example when filters change). `fetcher` is
 * stored in a ref so callers can pass inline arrow functions.
 */
export function usePolling<T>(fetcher: () => Promise<T>, intervalMs?: number, key = ''): PollingState<T> {
  const [data, setData] = useState<T>()
  const [error, setError] = useState<string>()
  const [loading, setLoading] = useState(true)
  const [updatedAt, setUpdatedAt] = useState<number>()
  const [tick, setTick] = useState(0)
  const fetcherRef = useRef(fetcher)
  fetcherRef.current = fetcher

  const refresh = useCallback(() => setTick((t) => t + 1), [])

  useEffect(() => {
    setLoading(true)
  }, [key])

  useEffect(() => {
    let cancelled = false
    const run = async () => {
      try {
        const result = await fetcherRef.current()
        if (cancelled) return
        setData(result)
        setError(undefined)
        setUpdatedAt(Date.now())
        setLoading(false)
      } catch (e) {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Unknown error')
        setLoading(false)
      }
    }
    void run()
    if (!intervalMs || intervalMs <= 0) {
      return () => {
        cancelled = true
      }
    }
    const id = window.setInterval(() => {
      void run()
    }, intervalMs)
    return () => {
      cancelled = true
      window.clearInterval(id)
    }
  }, [tick, intervalMs, key])

  return { data, error, loading, updatedAt, refresh }
}
