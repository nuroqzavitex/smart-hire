import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { getAccessToken } from '@/auth/session'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const API = 'http://localhost:8080/v1'

function login(role: 'candidate' | 'recruiter' = 'candidate') {
  server.use(
    http.post(`${API}/auth/refresh`, () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role }), expires_in: 900 }),
    ),
  )
}

describe('SettingsPage', () => {
  it('candidate edits profile via PUT /v1/me/profile', async () => {
    login()
    server.use(
      http.get(`${API}/me/profile`, () =>
        HttpResponse.json({ error: { code: 'NOT_FOUND', message: 'nf' } }, { status: 404 }),
      ),
    )
    let body: Record<string, unknown> = {}
    server.use(
      http.put(`${API}/me/profile`, async ({ request }) => {
        body = (await request.json()) as Record<string, unknown>
        return HttpResponse.json(body)
      }),
    )
    const user = userEvent.setup()
    renderApp(['/settings'])
    await user.type(await screen.findByLabelText('Họ và tên'), 'Nguyễn Văn A')
    await user.type(screen.getByLabelText('Số điện thoại'), '0901234567')
    await user.type(screen.getByLabelText('Địa điểm'), 'Hà Nội')
    await user.click(screen.getByRole('button', { name: 'Lưu hồ sơ' }))
    expect(await screen.findByText('Đã lưu hồ sơ')).toBeInTheDocument()
    expect(body).toEqual({ full_name: 'Nguyễn Văn A', phone: '0901234567', location: 'Hà Nội' })
  })

  it('recruiter sees no profile form but can delete the account', async () => {
    login('recruiter')
    renderApp(['/settings'])
    expect(await screen.findByRole('heading', { name: 'Xoá tài khoản' })).toBeInTheDocument()
    expect(screen.queryByLabelText('Họ và tên')).toBeNull()
  })

  it('delete account requires password and confirmation, sends DELETE /v1/me with the password, then logs out and shows "Tài khoản đang được xoá"', async () => {
    login()
    server.use(
      http.get(`${API}/me/profile`, () => HttpResponse.json({ full_name: 'A' })),
      http.get(`${API}/jobs`, () => HttpResponse.json({ jobs: [] })),
    )
    let body: unknown
    server.use(
      http.delete(`${API}/me`, async ({ request }) => {
        body = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({ deletion_request_id: 'd1', status: 'PENDING' }, { status: 202 })
      }),
      http.post(`${API}/auth/logout`, () => HttpResponse.json({})),
    )
    const user = userEvent.setup()
    renderApp(['/settings'])
    await user.click(await screen.findByRole('button', { name: 'Xoá tài khoản' }))
    const confirm = await screen.findByRole('button', { name: 'Xác nhận xoá' })
    expect(confirm).toBeDisabled()
    await user.type(screen.getByLabelText('Mật khẩu'), 'secret-pass-1')
    await user.click(confirm)
    expect(await screen.findByText('Tài khoản đang được xoá')).toBeInTheDocument()
    expect(body).toEqual({ password: 'secret-pass-1' })
    expect(getAccessToken()).toBeNull()
  })

  it('still shows the deletion message when logout fails', async () => {
    login()
    server.use(
      http.get(`${API}/me/profile`, () => HttpResponse.json({})),
      http.get(`${API}/jobs`, () => HttpResponse.json({ jobs: [] })),
      http.delete(`${API}/me`, () => HttpResponse.json({ status: 'PENDING' }, { status: 202 })),
      http.post(`${API}/auth/logout`, () => HttpResponse.json({}, { status: 401 })),
    )
    const user = userEvent.setup()
    renderApp(['/settings'])
    await user.click(await screen.findByRole('button', { name: 'Xoá tài khoản' }))
    await user.type(await screen.findByLabelText('Mật khẩu'), 'secret-pass-1')
    await user.click(screen.getByRole('button', { name: 'Xác nhận xoá' }))
    expect(await screen.findByText('Tài khoản đang được xoá')).toBeInTheDocument()
    expect(getAccessToken()).toBeNull()
  })

  it('wrong password shows the api error and stays logged in', async () => {
    login()
    let refreshes = 0
    server.use(
      http.post(`${API}/auth/refresh`, () => {
        refreshes++
        return HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 })
      }),
      http.get(`${API}/me/profile`, () => HttpResponse.json({})),
      http.delete(`${API}/me`, () =>
        HttpResponse.json({ error: { code: 'UNAUTHENTICATED', message: 'wrong password' } }, { status: 401 }),
      ),
    )
    const user = userEvent.setup()
    renderApp(['/settings'])
    await user.click(await screen.findByRole('button', { name: 'Xoá tài khoản' }))
    await user.type(await screen.findByLabelText('Mật khẩu'), 'nope-nope')
    await user.click(screen.getByRole('button', { name: 'Xác nhận xoá' }))
    expect(await screen.findByText('Mật khẩu không đúng')).toBeInTheDocument()
    await waitFor(() => expect(getAccessToken()).not.toBeNull())
    expect(screen.getByRole('heading', { name: 'Cài đặt' })).toBeInTheDocument()
    expect(refreshes).toBeGreaterThanOrEqual(1)
  })
})
