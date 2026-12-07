import { waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'

function signedIn(role: 'candidate' | 'recruiter') {
  server.use(
    http.post('http://localhost:8080/v1/auth/refresh', () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role }), expires_in: 900 }),
    ),
  )
}

describe('RedirectIfAuthenticated', () => {
  it('sends a signed-in candidate from /login to /me/cvs', async () => {
    signedIn('candidate')
    const { router } = renderApp(['/login'])
    await waitFor(() => expect(router.state.location.pathname).toBe('/me/cvs'))
  })

  it('sends a signed-in recruiter from /register to /recruiter/jobs', async () => {
    signedIn('recruiter')
    const { router } = renderApp(['/register'])
    await waitFor(() => expect(router.state.location.pathname).toBe('/recruiter/jobs'))
  })
})
