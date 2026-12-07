import createClient from 'openapi-fetch'
import type { paths } from './schema'
import { API_BASE_URL } from './config'
import { getAccessToken, refreshAccessToken } from '@/auth/session'

export { API_BASE_URL }

let onAuthLost: () => void = () => {}

export function setOnAuthLost(fn: () => void): void {
  onAuthLost = fn
}

function isAuthEndpoint(url: string): boolean {
  try {
    return new URL(url).pathname.startsWith('/v1/auth/')
  } catch {
    return false
  }
}

function withToken(req: Request, token: string | null): Request {
  const r = req.clone()
  if (token) r.headers.set('Authorization', `Bearer ${token}`)
  return r
}

export async function authFetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const base = new Request(input, { ...init, credentials: 'include' })
  // Login/refresh/logout carry their own credentials; never refresh-retry them.
  if (isAuthEndpoint(base.url)) return fetch(base)

  const sentToken = getAccessToken()
  const retryable = base.clone()
  const res = await fetch(withToken(base, sentToken))
  if (res.status !== 401) return res

  // Another caller may already have refreshed while this request was in flight.
  let token = getAccessToken()
  if (token === null || token === sentToken) token = await refreshAccessToken()
  if (token === null) {
    onAuthLost()
    return res
  }
  return fetch(withToken(retryable, token))
}

export const api = createClient<paths>({ baseUrl: API_BASE_URL, fetch: authFetch })
