import { act, renderHook, waitFor } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { usePolling } from '../hooks/usePolling'
import { useTheme } from '../hooks/useTheme'
import { formatDuration, formatNumber, formatRelative, prettyJSON, shortId } from '../format'

describe('usePolling', () => {
  it('loads immediately and keeps polling', async () => {
    let calls = 0
    const fetcher = vi.fn(async () => ++calls)
    const { result } = renderHook(() => usePolling(fetcher, 25))
    expect(result.current.loading).toBe(true)
    await waitFor(() => expect(result.current.data).toBeGreaterThanOrEqual(1))
    expect(result.current.loading).toBe(false)
    await waitFor(() => expect(result.current.data).toBeGreaterThanOrEqual(3), { timeout: 1000 })
    expect(fetcher.mock.calls.length).toBeGreaterThanOrEqual(3)
    expect(result.current.updatedAt).toBeTypeOf('number')
  })

  it('surfaces errors and clears them after a successful refresh', async () => {
    let fail = true
    const fetcher = vi.fn(async () => {
      if (fail) throw new Error('API offline')
      return 'ok'
    })
    const { result } = renderHook(() => usePolling(fetcher))
    await waitFor(() => expect(result.current.error).toBe('API offline'))
    expect(result.current.loading).toBe(false)
    fail = false
    act(() => result.current.refresh())
    await waitFor(() => expect(result.current.data).toBe('ok'))
    expect(result.current.error).toBeUndefined()
  })

  it('restarts when the key changes', async () => {
    const fetcher = vi.fn(async () => 'first')
    const { result, rerender } = renderHook(({ k }) => usePolling(fetcher, 0, k), { initialProps: { k: 'a' } })
    await waitFor(() => expect(result.current.data).toBe('first'))
    expect(fetcher).toHaveBeenCalledTimes(1)
    fetcher.mockImplementation(async () => 'second')
    rerender({ k: 'b' })
    await waitFor(() => expect(result.current.data).toBe('second'))
    expect(fetcher).toHaveBeenCalledTimes(2)
  })
})

describe('useTheme', () => {
  it('toggles between light and dark and stores the choice', () => {
    const { result } = renderHook(() => useTheme())
    const first = result.current.theme
    act(() => result.current.toggle())
    expect(result.current.theme).not.toBe(first)
    expect(document.documentElement.dataset.theme).toBe(result.current.theme)
    expect(window.localStorage.getItem('relayq-theme')).toBe(result.current.theme)
  })
})

describe('format helpers', () => {
  it('formats numbers, durations, relative times and JSON', () => {
    expect(formatNumber(1234)).toBe('1,234')
    expect(formatNumber(undefined)).toBe('—')
    expect(formatDuration(250)).toBe('250 ms')
    expect(formatDuration(1500)).toBe('1.50 s')
    expect(formatDuration(120000)).toBe('2.0 min')
    expect(formatDuration(undefined)).toBe('—')
    const now = Date.parse('2026-12-18T19:00:00Z')
    expect(formatRelative('2026-12-18T18:59:57Z', now)).toBe('just now')
    expect(formatRelative('2026-12-18T18:59:30Z', now)).toBe('30s ago')
    expect(formatRelative('2026-12-18T18:55:00Z', now)).toBe('5m ago')
    expect(formatRelative('2026-12-18T16:00:00Z', now)).toBe('3h ago')
    expect(formatRelative(undefined, now)).toBe('—')
    expect(shortId('11111111-2222')).toBe('11111111')
    expect(prettyJSON({ a: 1 })).toBe('{\n  "a": 1\n}')
    expect(prettyJSON('raw')).toBe('raw')
  })
})
