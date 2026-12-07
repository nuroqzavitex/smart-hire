import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { setAccessToken } from '@/auth/session'
import { authFetch, setOnAuthLost } from './client'

const REFRESH = 'http://localhost:8080/v1/auth/refresh'
const PROTECTED = 'http://localhost:8080/v1/protected'

describe('authFetch', () => {
  it('authFetch shares one refresh across concurrent 401s', async () => {
    let refreshCalls = 0
    let protectedCalls = 0
    setAccessToken('old')
    server.use(
      http.post(REFRESH, async () => {
        refreshCalls++
        await new Promise((r) => setTimeout(r, 20))
        return HttpResponse.json({ access_token: 'new', expires_in: 900 })
      }),
      http.get(PROTECTED, ({ request }) => {
        protectedCalls++
        return request.headers.get('authorization') === 'Bearer new'
          ? HttpResponse.json({ ok: true })
          : HttpResponse.json({ error: { code: 'UNAUTHENTICATED' } }, { status: 401 })
      }),
    )
    const responses = await Promise.all([authFetch(PROTECTED), authFetch(PROTECTED), authFetch(PROTECTED)])
    expect(responses.map((r) => r.status)).toEqual([200, 200, 200])
    expect(refreshCalls).toBe(1)
    expect(protectedCalls).toBe(6)
  })

  it('authFetch calls onAuthLost when refresh fails', async () => {
    setAccessToken('old')
    const lost = vi.fn()
    setOnAuthLost(lost)
    server.use(
      http.post(REFRESH, () => HttpResponse.json({ error: { code: 'UNAUTHENTICATED' } }, { status: 401 })),
      http.get(PROTECTED, () => HttpResponse.json({ error: { code: 'UNAUTHENTICATED' } }, { status: 401 })),
    )
    const res = await authFetch(PROTECTED)
    expect(res.status).toBe(401)
    expect(lost).toHaveBeenCalledTimes(1)
  })

  it('authFetch does not try to refresh on a failed login', async () => {
    let refreshCalls = 0
    server.use(
      http.post(REFRESH, () => {
        refreshCalls++
        return HttpResponse.json({}, { status: 401 })
      }),
      http.post('http://localhost:8080/v1/auth/login', () =>
        HttpResponse.json({ error: { code: 'UNAUTHENTICATED' } }, { status: 401 }),
      ),
    )
    const res = await authFetch('http://localhost:8080/v1/auth/login', { method: 'POST', body: '{}' })
    expect(res.status).toBe(401)
    expect(refreshCalls).toBe(0)
  })
})
