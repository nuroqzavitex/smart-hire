import { screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const API = 'http://localhost:8080/v1'

function login() {
  server.use(
    http.post(`${API}/auth/refresh`, () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
    ),
  )
}

describe('CvListPage', () => {
  it('lists cvs with status badges', async () => {
    login()
    server.use(
      http.get(`${API}/cvs`, () =>
        HttpResponse.json({
          cvs: [
            { id: 'a', file_name: 'one.pdf', status: 'CV_STATUS_PARSED', created_at: '2026-12-07T10:00:00Z' },
            { id: 'b', file_name: 'two.pdf', status: 'CV_STATUS_UPLOADED' },
          ],
        }),
      ),
    )
    renderApp(['/me/cvs'])
    expect(await screen.findByRole('link', { name: 'one.pdf' })).toHaveAttribute('href', '/me/cvs/a')
    expect(screen.getByText('Đã phân tích')).toBeInTheDocument()
    expect(screen.getByText('Đang phân tích…')).toBeInTheDocument()
    expect(screen.getByText('07/12/2026')).toBeInTheDocument()
  })

  it('empty state invites upload', async () => {
    login()
    server.use(http.get(`${API}/cvs`, () => HttpResponse.json({})))
    renderApp(['/me/cvs'])
    expect(await screen.findByText(/chưa có CV nào/)).toBeInTheDocument()
    expect(screen.getByLabelText(/Chọn file CV/)).toBeInTheDocument()
  })
})
