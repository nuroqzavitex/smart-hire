import { screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'
import { routes } from '@/router'
import { RequireRole } from './RequireRole'

const REFRESH = 'http://localhost:8080/v1/auth/refresh'

// Later tasks add real protected routes; here we register a temporary one.
function withProtectedRoute(roles: Array<'candidate' | 'recruiter' | 'admin'>) {
  routes[0].children!.unshift({
    path: 'me/cvs',
    element: (
      <RequireRole roles={roles}>
        <p>bí mật</p>
      </RequireRole>
    ),
  })
}
afterEach(() => routes[0].children!.shift())

describe('RequireRole', () => {
  it('RequireRole redirects guests with next', async () => {
    withProtectedRoute(['candidate'])
    server.use(http.post(REFRESH, () => HttpResponse.json({}, { status: 401 })))
    const { router } = renderApp(['/me/cvs?x=1'])
    expect(await screen.findByRole('button', { name: 'Đăng nhập' })).toBeInTheDocument()
    expect(router.state.location.pathname + router.state.location.search).toBe('/login?next=%2Fme%2Fcvs%3Fx%3D1')
  })

  it('shows forbidden for the wrong role', async () => {
    withProtectedRoute(['recruiter'])
    server.use(
      http.post(REFRESH, () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
      ),
    )
    renderApp(['/me/cvs'])
    expect(await screen.findByText('Bạn không có quyền truy cập trang này')).toBeInTheDocument()
    expect(screen.queryByText('bí mật')).not.toBeInTheDocument()
  })

  it('renders children for an allowed role', async () => {
    withProtectedRoute(['candidate'])
    server.use(
      http.post(REFRESH, () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
      ),
    )
    renderApp(['/me/cvs'])
    expect(await screen.findByText('bí mật')).toBeInTheDocument()
  })
})
