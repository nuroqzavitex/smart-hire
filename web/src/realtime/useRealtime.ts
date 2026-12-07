import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { API_BASE_URL, authFetch } from '@/api/client'
import { useToast } from '@/components/Toast'

export interface WebSocketLike {
  onopen: (() => void) | null
  onmessage: ((ev: { data: string }) => void) | null
  onclose: (() => void) | null
  onerror: (() => void) | null
  close(): void
}

type Schedule = (fn: () => void, ms: number) => () => void

export const BACKOFF_MS = [1000, 2000, 4000, 8000, 16000, 30000]

const defaultSchedule: Schedule = (fn, ms) => {
  const id = setTimeout(fn, ms)
  return () => clearTimeout(id)
}

const defaultFactory = (url: string): WebSocketLike => new WebSocket(url) as unknown as WebSocketLike

export function wsUrl(ticket: string): string {
  return `${API_BASE_URL.replace(/^http/, 'ws')}/v1/ws?ticket=${encodeURIComponent(ticket)}`
}

type Frame = { notification?: { type?: string; title?: string; data?: Record<string, string> } }

export function useRealtime(opts: {
  enabled: boolean
  /** Reconnect when the signed-in user changes. */
  userId?: string
  socketFactory?: (url: string) => WebSocketLike
  schedule?: Schedule
}): { connected: boolean } {
  const { enabled, userId } = opts
  const queryClient = useQueryClient()
  const toast = useToast()
  const [connected, setConnected] = useState(false)
  // Latest callbacks/options without re-running the connection effect.
  const ref = useRef({ ...opts, queryClient, toast })
  useEffect(() => {
    ref.current = { ...opts, queryClient, toast }
  })

  useEffect(() => {
    if (!enabled) return
    let stopped = false
    let attempt = 0
    let socket: WebSocketLike | null = null
    let cancelTimer: (() => void) | null = null

    const retry = () => {
      if (stopped) return
      const delay = BACKOFF_MS[Math.min(attempt, BACKOFF_MS.length - 1)]
      attempt++
      cancelTimer = (ref.current.schedule ?? defaultSchedule)(() => void connect(), delay)
    }

    const handle = (raw: string) => {
      let frame: Frame
      try {
        frame = JSON.parse(raw) as Frame
      } catch {
        return
      }
      const n = frame.notification
      if (!n) return
      const { queryClient: qc, toast: t } = ref.current
      const data = n.data ?? {}
      void qc.invalidateQueries({ queryKey: ['notifications'] })
      if (data.cv_id) {
        void qc.invalidateQueries({ queryKey: ['cvs'] })
        void qc.invalidateQueries({ queryKey: ['cv', data.cv_id] })
        void qc.invalidateQueries({ queryKey: ['cv-recommended', data.cv_id] })
      }
      if (data.application_id) void qc.invalidateQueries({ queryKey: ['applications'] })
      if (data.job_id && n.type?.includes('match')) {
        void qc.invalidateQueries({ queryKey: ['job-candidates', data.job_id] })
      }
      if (n.title) t.show(n.title)
    }

    const connect = async () => {
      let ticket: string
      try {
        const res = await authFetch(`${API_BASE_URL}/v1/ws/ticket`, { method: 'POST' })
        if (!res.ok) throw new Error('ticket')
        ticket = ((await res.json()) as { ticket: string }).ticket
      } catch {
        retry()
        return
      }
      if (stopped) return
      const s = (ref.current.socketFactory ?? defaultFactory)(wsUrl(ticket))
      socket = s
      s.onopen = () => {
        attempt = 0
        setConnected(true)
      }
      s.onmessage = (ev) => handle(ev.data)
      s.onclose = () => {
        setConnected(false)
        retry()
      }
    }

    void connect()
    return () => {
      stopped = true
      cancelTimer?.()
      if (socket) {
        socket.onclose = null
        socket.close()
      }
      setConnected(false)
    }
  }, [enabled, userId])

  return { connected }
}
