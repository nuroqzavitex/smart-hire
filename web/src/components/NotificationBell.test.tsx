import { screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

describe('NotificationBell', () => {
  it('shows the unread count and links to /notifications', async () => {
    server.use(
      http.post('http://localhost:8080/v1/auth/refresh', () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
      ),
      http.post('http://localhost:8080/v1/ws/ticket', () => HttpResponse.json({}, { status: 500 })),
      http.get('http://localhost:8080/v1/notifications', () =>
        HttpResponse.json({
          notifications: [
            { id: 'a', title: 'A', read_at: null },
            { id: 'b', title: 'B', read_at: '2026-01-01T00:00:00Z' },
            { id: 'c', title: 'C' },
          ],
        }),
      ),
    )
    renderApp(['/nowhere'])
    const link = await screen.findByRole('link', { name: /Thông báo.*2 chưa đọc/ })
    expect(link).toHaveAttribute('href', '/notifications')
    expect(link).toHaveTextContent('2')
  })
})
