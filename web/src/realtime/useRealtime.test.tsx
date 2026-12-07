import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, screen, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import type { ReactNode } from 'react'
import { setAccessToken } from '@/auth/session'
import { ToastProvider } from '@/components/Toast'
import { makeJwt } from '@/test/jwt'
import { server } from '@/test/server'
import { useRealtime, type WebSocketLike } from './useRealtime'

class FakeSocket implements WebSocketLike {
  onopen: (() => void) | null = null
  onmessage: ((ev: { data: string }) => void) | null = null
  onclose: (() => void) | null = null
  onerror: (() => void) | null = null
  closed = false
  constructor(public url: string) {}
  close() {
    this.closed = true
  }
}

function setup(
  enabled = true,
  opts: { ticket?: (n: number) => Response; manual?: boolean } = {},
) {
  setAccessToken(makeJwt({ sub: 'u1', role: 'candidate' }))
  let n = 0
  server.use(
    http.post('http://localhost:8080/v1/ws/ticket', () => {
      n++
      return opts.ticket?.(n) ?? HttpResponse.json({ ticket: `t${n}`, expires_in: 30 })
    }),
  )
  const pending: (() => void)[] = []
  const cancel = vi.fn()
  const sockets: FakeSocket[] = []
  const delays: number[] = []
  const queryClient = new QueryClient()
  const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>
      <ToastProvider>{children}</ToastProvider>
    </QueryClientProvider>
  )
  const hook = renderHook(
    ({ enabled, userId }) =>
      useRealtime({
        enabled,
        userId,
        socketFactory: (url) => {
          const s = new FakeSocket(url)
          sockets.push(s)
          return s
        },
        schedule: (fn, ms) => {
          delays.push(ms)
          if (opts.manual) pending.push(fn)
          else fn()
          return cancel
        },
      }),
    { wrapper, initialProps: { enabled, userId: 'u1' } },
  )
  return { hook, sockets, delays, invalidate, cancel, pending, tickets: () => n }
}

describe('useRealtime', () => {
  it('reconnects with a new socket when the user id changes', async () => {
    const { hook, sockets, tickets } = setup()
    await waitFor(() => expect(sockets).toHaveLength(1))
    hook.rerender({ enabled: true, userId: 'u2' })
    await waitFor(() => expect(sockets).toHaveLength(2))
    expect(sockets[0].closed).toBe(true)
    expect(sockets[1].closed).toBe(false)
    expect(tickets()).toBe(2)
  })

  it('connects with a ticket from POST /v1/ws/ticket', async () => {
    const { hook, sockets } = setup()
    await waitFor(() => expect(sockets).toHaveLength(1))
    expect(sockets[0].url).toBe('ws://localhost:8080/v1/ws?ticket=t1')
    expect(hook.result.current.connected).toBe(false)
    act(() => sockets[0].onopen?.())
    expect(hook.result.current.connected).toBe(true)
  })

  it('reconnects with backoff and a fresh ticket', async () => {
    const { sockets, delays } = setup()
    await waitFor(() => expect(sockets).toHaveLength(1))
    act(() => sockets[0].onclose?.())
    await waitFor(() => expect(sockets).toHaveLength(2))
    act(() => sockets[1].onclose?.())
    await waitFor(() => expect(sockets).toHaveLength(3))
    expect(delays).toEqual([1000, 2000])
    expect(sockets.map((s) => s.url.split('ticket=')[1])).toEqual(['t1', 't2', 't3'])
  })

  it('invalidates cv queries on a message with cv_id and shows a toast', async () => {
    const { sockets, invalidate } = setup()
    await waitFor(() => expect(sockets).toHaveLength(1))
    act(() =>
      sockets[0].onmessage?.({
        data: JSON.stringify({
          type: 'notification.created',
          notification: { id: 'n1', type: 'cv_parsed', title: 'CV đã được phân tích', data: { cv_id: 'c1' } },
        }),
      }),
    )
    const keys = invalidate.mock.calls.map((c) => c[0]?.queryKey)
    expect(keys).toEqual(
      expect.arrayContaining([['notifications'], ['cvs'], ['cv', 'c1'], ['cv-recommended', 'c1']]),
    )
    expect(await screen.findByText('CV đã được phân tích')).toBeInTheDocument()
  })

  it('closes the socket when disabled (logout)', async () => {
    const { hook, sockets } = setup()
    await waitFor(() => expect(sockets).toHaveLength(1))
    hook.rerender({ enabled: false, userId: 'u1' })
    expect(sockets[0].closed).toBe(true)
    expect(hook.result.current.connected).toBe(false)
  })

  it.each([
    ['returns 500', () => HttpResponse.json({}, { status: 500 })],
    ['fails at the network level', () => HttpResponse.error()],
  ])('retries with backoff when the ticket request %s', async (_name, fail) => {
    const { sockets, delays, tickets } = setup(true, { ticket: (n) => (n === 1 ? fail() : undefined as never) })
    await waitFor(() => expect(sockets).toHaveLength(1))
    expect(delays).toEqual([1000])
    expect(tickets()).toBe(2)
    expect(sockets[0].url).toBe('ws://localhost:8080/v1/ws?ticket=t2')
  })

  it('cancels the pending reconnect on unmount', async () => {
    const { hook, sockets, cancel, pending } = setup(true, { manual: true })
    await waitFor(() => expect(sockets).toHaveLength(1))
    act(() => sockets[0].onclose?.())
    expect(pending).toHaveLength(1)
    hook.unmount()
    expect(cancel).toHaveBeenCalled()
    pending[0]()
    await new Promise((r) => setTimeout(r, 50))
    expect(sockets).toHaveLength(1)
  })
})
