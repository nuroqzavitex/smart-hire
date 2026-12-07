import { act, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { setAccessToken } from '@/auth/session'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const B = 'http://localhost:8080'

function setup(apps: unknown[] = []) {
  const token = makeJwt({ sub: 'r1', role: 'recruiter' })
  setAccessToken(token)
  server.use(
    http.post(`${B}/v1/auth/refresh`, () => HttpResponse.json({ access_token: token, expires_in: 900 })),
    http.post(`${B}/v1/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
    http.get(`${B}/v1/notifications`, () => HttpResponse.json({ notifications: [] })),
    http.get(`${B}/v1/jobs/j1`, () => HttpResponse.json({ id: 'j1', title: 'Backend Go', status: 'JOB_STATUS_OPEN' })),
    http.get(`${B}/v1/jobs/j1/candidates`, () =>
      HttpResponse.json({
        candidates: [
          {
            candidate_id: 'aaaaaaaa-1111-2222-3333-444444444444',
            cv_id: 'c1',
            score: 91.4,
            breakdown: { matched_skills: ['Go', 'Kafka'], missing_skills: ['Rust'] },
          },
          {
            candidate_id: 'bbbbbbbb-1111-2222-3333-444444444444',
            cv_id: 'c2',
            score: 55,
            breakdown: { matched_skills: ['Go'], missing_skills: [] },
          },
        ],
      }),
    ),
    http.get(`${B}/v1/applications`, ({ request }) => {
      expect(new URL(request.url).searchParams.get('job_id')).toBe('j1')
      return HttpResponse.json({ applications: apps })
    }),
  )
}

const app = (status: string) => ({
  id: 'a1',
  job_id: 'j1',
  candidate_id: 'cccccccc-1111-2222-3333-444444444444',
  status,
  score: 70,
  version: '1',
})

describe('RecruiterJobPage', () => {
  it('candidates tab ranks by score with matched and missing skills and shortened candidate id', async () => {
    setup()
    renderApp(['/recruiter/jobs/j1'])
    expect(await screen.findByRole('heading', { name: 'Backend Go' })).toBeInTheDocument()
    const rows = await screen.findAllByRole('listitem')
    expect(rows).toHaveLength(2)
    expect(within(rows[0]!).getByText('aaaaaaaa')).toBeInTheDocument()
    expect(within(rows[0]!).getByText('91')).toBeInTheDocument()
    expect(within(rows[0]!).getByText('Kafka')).toBeInTheDocument()
    expect(within(rows[0]!).getByText('Rust')).toBeInTheDocument()
    expect(within(rows[1]!).getByText('bbbbbbbb')).toBeInTheDocument()
  })

  it('applications tab lists applications for job_id', async () => {
    setup([app('APPLICATION_STATUS_SCREENED')])
    renderApp(['/recruiter/jobs/j1'])
    await userEvent.click(await screen.findByRole('tab', { name: 'Đơn ứng tuyển' }))
    expect(await screen.findByText('cccccccc')).toBeInTheDocument()
    expect(screen.getByText('Đã chấm điểm')).toBeInTheDocument()
  })

  it('status select offers only next statuses and PATCHes /v1/applications/{id}/status', async () => {
    setup([app('APPLICATION_STATUS_SCREENED')])
    let body: unknown
    server.use(
      http.patch(`${B}/v1/applications/a1/status`, async ({ request }) => {
        body = await request.json()
        return HttpResponse.json({ ...app('APPLICATION_STATUS_INTERVIEW') })
      }),
    )
    renderApp(['/recruiter/jobs/j1'])
    await userEvent.click(await screen.findByRole('tab', { name: 'Đơn ứng tuyển' }))
    const select = await screen.findByLabelText('Chuyển trạng thái đơn cccccccc')
    const options = within(select).getAllByRole('option').map((o) => o.textContent)
    expect(options).toEqual(['Chuyển trạng thái…', 'Phỏng vấn', 'Từ chối'])
    await userEvent.selectOptions(select, 'APPLICATION_STATUS_INTERVIEW')
    await waitFor(() => expect(body).toEqual({ status: 'APPLICATION_STATUS_INTERVIEW' }))
  })

  it('failed status change shows a toast and keeps the old status', async () => {
    setup([app('APPLICATION_STATUS_SCREENED')])
    server.use(
      http.patch(`${B}/v1/applications/a1/status`, () =>
        HttpResponse.json({ error: { code: 'FAILED_PRECONDITION', message: 'đơn đã thay đổi' } }, { status: 409 }),
      ),
    )
    renderApp(['/recruiter/jobs/j1'])
    await userEvent.click(await screen.findByRole('tab', { name: 'Đơn ứng tuyển' }))
    await userEvent.selectOptions(await screen.findByLabelText('Chuyển trạng thái đơn cccccccc'), 'APPLICATION_STATUS_REJECTED')
    expect(await screen.findByRole('status')).toHaveTextContent('đơn đã thay đổi')
    expect(screen.getByText('Đã chấm điểm')).toBeInTheDocument()
    expect(screen.queryByText('Từ chối', { selector: 'span' })).not.toBeInTheDocument()
  })

  describe('polling', () => {
    beforeEach(() => {
      vi.useFakeTimers({ shouldAdvanceTime: true, toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] })
    })
    afterEach(() => {
      vi.useRealTimers()
    })

    it('applications tab polls every 5s while one is PENDING, then stops', async () => {
      setup()
      let gets = 0
      server.use(
        http.get(`${B}/v1/applications`, () => {
          gets++
          const status = gets >= 2 ? 'APPLICATION_STATUS_SCREENED' : 'APPLICATION_STATUS_PENDING'
          return HttpResponse.json({ applications: [app(status)] })
        }),
      )
      renderApp(['/recruiter/jobs/j1'])
      await screen.findByRole('heading', { name: 'Backend Go' })
      await userEvent.click(screen.getByRole('tab', { name: 'Đơn ứng tuyển' }))
      await waitFor(() => expect(gets).toBe(1))
      await act(() => vi.advanceTimersByTimeAsync(5000))
      await waitFor(() => expect(gets).toBe(2))
      await act(() => vi.advanceTimersByTimeAsync(30000))
      expect(gets).toBe(2)
    })

    it('applications tab stops polling after 2 minutes', async () => {
      setup()
      let gets = 0
      server.use(
        http.get(`${B}/v1/applications`, () => {
          gets++
          return HttpResponse.json({ applications: [app('APPLICATION_STATUS_SCREENING')] })
        }),
      )
      renderApp(['/recruiter/jobs/j1'])
      await screen.findByRole('heading', { name: 'Backend Go' })
      await userEvent.click(screen.getByRole('tab', { name: 'Đơn ứng tuyển' }))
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
