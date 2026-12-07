import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { setAccessToken } from '@/auth/session'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const B = 'http://localhost:8080'

describe('NotificationsPage', () => {
  it('marks a notification read via POST /v1/notifications/{id}:read and updates the list', async () => {
    setAccessToken(makeJwt({ sub: 'u1', role: 'candidate' }))
    let read = false
    server.use(
      http.post(`${B}/v1/auth/refresh`, () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
      ),
      http.post(`${B}/v1/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
      http.get(`${B}/v1/notifications`, () =>
        HttpResponse.json({
          notifications: [
            {
              id: 'n1',
              type: 'cv_parsed',
              title: 'CV đã được phân tích',
              body: 'Xem lại',
              data: { cv_id: 'c1' },
              read_at: read ? '2026-01-02T00:00:00Z' : null,
              created_at: '2026-01-01T00:00:00Z',
            },
          ],
        }),
      ),
      http.post(`${B}/v1/notifications/n1\\:read`, () => {
        read = true
        return HttpResponse.json({ id: 'n1', read_at: '2026-01-02T00:00:00Z' })
      }),
    )
    renderApp(['/notifications'])
    expect(await screen.findByText('CV đã được phân tích')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Xem' })).toHaveAttribute('href', '/me/cvs/c1')
    await userEvent.click(screen.getByRole('button', { name: 'Đánh dấu đã đọc' }))
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Đánh dấu đã đọc' })).not.toBeInTheDocument())
    expect(read).toBe(true)
  })

  it('links recruiter notifications to the recruiter job page', async () => {
    const token = makeJwt({ sub: 'r1', role: 'recruiter' })
    setAccessToken(token)
    server.use(
      http.post(`${B}/v1/auth/refresh`, () => HttpResponse.json({ access_token: token, expires_in: 900 })),
      http.post(`${B}/v1/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
      http.get(`${B}/v1/notifications`, () =>
        HttpResponse.json({
          notifications: [
            { id: 'n2', type: 'application_received', title: 'Đơn mới', data: { application_id: 'a1', job_id: 'j7' }, read_at: '2026-01-02T00:00:00Z' },
          ],
        }),
      ),
    )
    renderApp(['/notifications'])
    expect(await screen.findByText('Đơn mới')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Xem' })).toHaveAttribute('href', '/recruiter/jobs/j7')
  })
})
