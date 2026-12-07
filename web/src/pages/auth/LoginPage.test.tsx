import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'

const API = 'http://localhost:8080/v1/auth'

function guestAndLogin(role: 'candidate' | 'recruiter') {
  server.use(
    http.post(`${API}/refresh`, () => HttpResponse.json({}, { status: 401 })),
    http.post(`${API}/login`, () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role }), expires_in: 900 }),
    ),
  )
}

async function submit() {
  await userEvent.type(await screen.findByLabelText('Email'), 'a@b.vn')
  await userEvent.type(screen.getByLabelText('Mật khẩu'), 'password1')
  await userEvent.click(screen.getByRole('button', { name: 'Đăng nhập' }))
}

describe('LoginPage', () => {
  it('LoginPage navigates to next', async () => {
    guestAndLogin('candidate')
    const { router } = renderApp(['/login?next=/me/cvs'])
    await submit()
    await waitFor(() => expect(router.state.location.pathname).toBe('/me/cvs'))
  })

  it('sends a candidate to /me/cvs and a recruiter to /recruiter/jobs by default', async () => {
    guestAndLogin('candidate')
    const a = renderApp(['/login'])
    await submit()
    await waitFor(() => expect(a.router.state.location.pathname).toBe('/me/cvs'))
    a.unmount()

    guestAndLogin('recruiter')
    const b = renderApp(['/login'])
    await submit()
    await waitFor(() => expect(b.router.state.location.pathname).toBe('/recruiter/jobs'))
  })

  it('shows the api error message on 401', async () => {
    server.use(
      http.post(`${API}/refresh`, () => HttpResponse.json({}, { status: 401 })),
      http.post(`${API}/login`, () =>
        HttpResponse.json(
          { error: { code: 'UNAUTHENTICATED', message: 'invalid email or password', request_id: 'req-42' } },
          { status: 401 },
        ),
      ),
    )
    const { router } = renderApp(['/login'])
    await submit()
    expect(await screen.findByRole('alert')).toHaveTextContent('Email hoặc mật khẩu không đúng')
    expect(screen.getByRole('alert')).toHaveTextContent('Mã yêu cầu: req-42')
    expect(router.state.location.pathname).toBe('/login')
  })

  it('ignores an absolute next url', async () => {
    guestAndLogin('candidate')
    const { router } = renderApp(['/login?next=https://evil.example'])
    await submit()
    await waitFor(() => expect(router.state.location.pathname).toBe('/me/cvs'))
  })

  it('ignores a protocol-relative next url', async () => {
    guestAndLogin('candidate')
    const { router } = renderApp(['/login?next=//evil.example'])
    await submit()
    await waitFor(() => expect(router.state.location.pathname).toBe('/me/cvs'))
  })
})
