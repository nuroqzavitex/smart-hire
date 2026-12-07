import { API_BASE_URL } from '@/api/config'

export type SessionUser = { id: string; role: 'candidate' | 'recruiter' | 'admin' }

// The access token lives in memory only (never storage, cookies or URLs).
let accessToken: string | null = null
let inflight: Promise<string | null> | null = null
const listeners = new Set<() => void>()

function notify() {
  listeners.forEach((cb) => cb())
}

export function getAccessToken(): string | null {
  return accessToken
}

export function setAccessToken(t: string | null): void {
  accessToken = t
  notify()
}

export function onSessionChange(cb: () => void): () => void {
  listeners.add(cb)
  return () => {
    listeners.delete(cb)
  }
}

export function currentUser(): SessionUser | null {
  if (!accessToken) return null
  try {
    const payload = accessToken.split('.')[1]
    const b64 = payload.replace(/-/g, '+').replace(/_/g, '/')
    const bytes = Uint8Array.from(atob(b64), (c) => c.charCodeAt(0))
    const claims = JSON.parse(new TextDecoder().decode(bytes)) as { sub?: string; role?: string }
    if (!claims.sub || !['candidate', 'recruiter', 'admin'].includes(claims.role ?? '')) return null
    return { id: claims.sub, role: claims.role as SessionUser['role'] }
  } catch {
    return null
  }
}

async function doRefresh(): Promise<string | null> {
  try {
    const res = await fetch(`${API_BASE_URL}/v1/auth/refresh`, { method: 'POST', credentials: 'include' })
    if (!res.ok) {
      setAccessToken(null)
      return null
    }
    const body = (await res.json()) as { access_token?: string }
    if (!body.access_token) {
      setAccessToken(null)
      return null
    }
    setAccessToken(body.access_token)
    return body.access_token
  } catch {
    // Network failure: keep the current token, report no new one.
    return null
  }
}

/** Single-flight: concurrent callers share one POST /v1/auth/refresh. */
export function refreshAccessToken(): Promise<string | null> {
  inflight ??= doRefresh().finally(() => {
    inflight = null
  })
  return inflight
}
