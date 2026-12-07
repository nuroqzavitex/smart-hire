import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'

const API = 'http://localhost:8080/v1/auth'

describe('RegisterPage', () => {
  it('validates email and password length (≥8) in Vietnamese', async () => {
    server.use(http.post(`${API}/refresh`, () => HttpResponse.json({}, { status: 401 })))
    renderApp(['/register'])
    await userEvent.type(await screen.findByLabelText('Email'), 'khong-hop-le')
    await userEvent.type(screen.getByLabelText('Mật khẩu'), 'short')
    await userEvent.click(screen.getByRole('button', { name: 'Đăng ký' }))
    expect(await screen.findByText('Email không hợp lệ')).toBeInTheDocument()
    expect(screen.getByText('Mật khẩu phải có ít nhất 8 ký tự')).toBeInTheDocument()
  })

  it('registers then logs in', async () => {
    let registerBody: unknown
    server.use(
      http.post(`${API}/refresh`, () => HttpResponse.json({}, { status: 401 })),
      http.post(`${API}/register`, async ({ request }) => {
        registerBody = await request.json()
        return HttpResponse.json({ user_id: 'u1' })
      }),
      http.post(`${API}/login`, () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'recruiter' }), expires_in: 900 }),
      ),
    )
    const { router } = renderApp(['/register'])
    await userEvent.type(await screen.findByLabelText('Email'), 'hr@cong-ty.vn')
    await userEvent.type(screen.getByLabelText('Mật khẩu'), 'password1')
    await userEvent.click(screen.getByLabelText('Nhà tuyển dụng'))
    await userEvent.click(screen.getByRole('button', { name: 'Đăng ký' }))
    await waitFor(() => expect(router.state.location.pathname).toBe('/recruiter/jobs'))
    expect(registerBody).toEqual({ email: 'hr@cong-ty.vn', password: 'password1', role: 'ROLE_RECRUITER' })
  })
})
