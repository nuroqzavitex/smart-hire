import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'

const API = 'http://localhost:8080/v1/auth'

function signedInAs(role: 'candidate' | 'recruiter') {
  server.use(
    http.post(`${API}/refresh`, () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role }), expires_in: 900 }),
    ),
  )
}

describe('NavBar', () => {
  it('shows role links and logout', async () => {
    signedInAs('candidate')
    renderApp(['/nowhere'])
    for (const name of ['Việc làm', 'CV của tôi', 'Đơn ứng tuyển', 'Cài đặt']) {
      expect(await screen.findByRole('link', { name })).toBeInTheDocument()
    }
    expect(screen.getByRole('button', { name: 'Đăng xuất' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Tin tuyển dụng' })).not.toBeInTheDocument()
  })

  it('shows recruiter links', async () => {
    signedInAs('recruiter')
    renderApp(['/nowhere'])
    expect(await screen.findByRole('link', { name: 'Tin tuyển dụng' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'CV của tôi' })).not.toBeInTheDocument()
  })

  it('shows guest links', async () => {
    server.use(http.post(`${API}/refresh`, () => HttpResponse.json({}, { status: 401 })))
    renderApp(['/nowhere'])
    expect(await screen.findByRole('link', { name: 'Đăng nhập' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Đăng ký' })).toBeInTheDocument()
    expect(screen.queryByText('Đăng xuất')).not.toBeInTheDocument()
  })

  it('logs out and returns to guest', async () => {
    signedInAs('candidate')
    server.use(http.post(`${API}/logout`, () => new HttpResponse(null, { status: 204 })))
    renderApp(['/nowhere'])
    await userEvent.click(await screen.findByRole('button', { name: 'Đăng xuất' }))
    await waitFor(() => expect(screen.getByRole('link', { name: 'Đăng nhập' })).toBeInTheDocument())
  })
})
