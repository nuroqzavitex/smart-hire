import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { makeJwt } from '@/test/jwt'
import { currentUser, getAccessToken, refreshAccessToken, setAccessToken } from './session'

const REFRESH = 'http://localhost:8080/v1/auth/refresh'

describe('session', () => {
  it('currentUser decodes sub and role from the access token', () => {
    setAccessToken(makeJwt({ sub: 'u-1', role: 'recruiter' }))
    expect(currentUser()).toEqual({ id: 'u-1', role: 'recruiter' })
    setAccessToken(null)
    expect(currentUser()).toBeNull()
  })

  it('currentUser returns null for a malformed token', () => {
    setAccessToken('not-a-jwt')
    expect(currentUser()).toBeNull()
  })

  it('refreshAccessToken shares one request between concurrent callers', async () => {
    let calls = 0
    const token = makeJwt({ sub: 'u-1', role: 'candidate' })
    server.use(
      http.post(REFRESH, async () => {
        calls++
        await new Promise((r) => setTimeout(r, 20))
        return HttpResponse.json({ access_token: token, expires_in: 900 })
      }),
    )
    const results = await Promise.all([refreshAccessToken(), refreshAccessToken(), refreshAccessToken()])
    expect(calls).toBe(1)
    expect(results).toEqual([token, token, token])
    expect(getAccessToken()).toBe(token)
  })

  it('refreshAccessToken returns null and clears the token on 401', async () => {
    setAccessToken(makeJwt({ sub: 'u-1', role: 'candidate' }))
    server.use(http.post(REFRESH, () => HttpResponse.json({ error: { code: 'UNAUTHENTICATED' } }, { status: 401 })))
    expect(await refreshAccessToken()).toBeNull()
    expect(getAccessToken()).toBeNull()
  })
})
