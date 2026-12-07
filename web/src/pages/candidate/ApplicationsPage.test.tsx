import { act, screen, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const API = 'http://localhost:8080/v1'

function setup(applications: unknown[]) {
  server.use(
    http.post(`${API}/auth/refresh`, () =>
      HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
    ),
    http.post(`${API}/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
    http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: [] })),
    http.get(`${API}/applications`, () => HttpResponse.json({ applications })),
    http.get(`${API}/jobs/j1`, () => HttpResponse.json({ id: 'j1', title: 'Backend Go' })),
    http.get(`${API}/jobs/j2`, () =>
      HttpResponse.json({ error: { code: 'NOT_FOUND', message: 'nf' } }, { status: 404 }),
    ),
  )
}

describe('ApplicationsPage', () => {
  it('lists applications with job title, status badge and score', async () => {
    setup([
      { id: 'a1', job_id: 'j1', cv_id: 'c1', status: 'APPLICATION_STATUS_SCREENED', score: 82.4, created_at: '2026-12-07T10:00:00Z' },
      { id: 'a2', job_id: 'j2', cv_id: 'c1', status: 'APPLICATION_STATUS_PENDING' },
    ])
    renderApp(['/me/applications'])
    expect(await screen.findByRole('link', { name: 'Backend Go' })).toHaveAttribute('href', '/jobs/j1')
    expect(screen.getByText('Đã chấm điểm')).toBeInTheDocument()
    expect(screen.getByText('82')).toBeInTheDocument()
    expect(screen.getByText('07/12/2026')).toBeInTheDocument()
    expect(await screen.findByText('Tin đã bị gỡ')).toBeInTheDocument()
    expect(screen.getByText('Đang chấm điểm…')).toBeInTheDocument()
  })

  it('shows the manual review message for NEEDS_MANUAL_REVIEW', async () => {
    setup([{ id: 'a1', job_id: 'j1', status: 'APPLICATION_STATUS_NEEDS_MANUAL_REVIEW' }])
    renderApp(['/me/applications'])
    expect(await screen.findByText('Đơn đã được ghi nhận, nhà tuyển dụng sẽ xem trực tiếp')).toBeInTheDocument()
  })

  it('explains an exhausted daily quota', async () => {
    setup([{ id: 'a1', job_id: 'j1', status: 'APPLICATION_STATUS_CANCELLED', reason: 'quota_exceeded' }])
    renderApp(['/me/applications'])
    expect(await screen.findByText('Bạn đã hết lượt ứng tuyển hôm nay')).toBeInTheDocument()
  })

  it('shows an empty state', async () => {
    setup([])
    renderApp(['/me/applications'])
    expect(await screen.findByText(/chưa ứng tuyển/)).toBeInTheDocument()
  })

  describe('polling', () => {
    beforeEach(() => {
      vi.useFakeTimers({ shouldAdvanceTime: true, toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] })
    })
    afterEach(() => {
      vi.useRealTimers()
    })

    it('ApplicationsPage polls while an application is being scored', async () => {
      // Scoring is a system transition: no notification reaches the candidate.
      let gets = 0
      setup([])
      server.use(
        http.get(`${API}/applications`, () => {
          gets++
          const status = gets >= 2 ? 'APPLICATION_STATUS_SCREENED' : 'APPLICATION_STATUS_PENDING'
          return HttpResponse.json({ applications: [{ id: 'a1', job_id: 'j1', status }] })
        }),
      )
      renderApp(['/me/applications'])
      expect(await screen.findByText('Đang chấm điểm…')).toBeInTheDocument()
      expect(gets).toBe(1)
      await act(() => vi.advanceTimersByTimeAsync(5000))
      expect(await screen.findByText('Đã chấm điểm')).toBeInTheDocument()
      expect(gets).toBe(2)
      await act(() => vi.advanceTimersByTimeAsync(30000))
      expect(gets).toBe(2)
    })

    it('ApplicationsPage stops polling after 2 minutes', async () => {
      let gets = 0
      setup([])
      server.use(
        http.get(`${API}/applications`, () => {
          gets++
          return HttpResponse.json({ applications: [{ id: 'a1', job_id: 'j1', status: 'APPLICATION_STATUS_SCREENING' }] })
        }),
      )
      renderApp(['/me/applications'])
      await waitFor(() => expect(gets).toBe(1))
      await act(() => vi.advanceTimersByTimeAsync(125_000))
      const atStop = gets
      expect(atStop).toBeGreaterThan(20)
      expect(atStop).toBeLessThanOrEqual(26)
      await act(() => vi.advanceTimersByTimeAsync(60_000))
      expect(gets).toBe(atStop)
    })
  })
})
