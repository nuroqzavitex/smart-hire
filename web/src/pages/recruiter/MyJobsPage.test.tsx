import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { setAccessToken } from '@/auth/session'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const B = 'http://localhost:8080'

describe('MyJobsPage', () => {
  it('lists my jobs filtered by status', async () => {
    const token = makeJwt({ sub: 'r1', role: 'recruiter' })
    setAccessToken(token)
    const seen: (string | null)[] = []
    server.use(
      http.post(`${B}/v1/auth/refresh`, () => HttpResponse.json({ access_token: token, expires_in: 900 })),
      http.post(`${B}/v1/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
      http.get(`${B}/v1/notifications`, () => HttpResponse.json({ notifications: [] })),
      http.get(`${B}/v1/me/jobs`, ({ request }) => {
        const status = new URL(request.url).searchParams.get('status')
        seen.push(status)
        return HttpResponse.json({
          jobs:
            status === 'JOB_STATUS_DRAFT'
              ? [{ id: 'j2', title: 'Bản nháp Go', status: 'JOB_STATUS_DRAFT', location: 'Hà Nội' }]
              : [
                  { id: 'j1', title: 'Backend Go', status: 'JOB_STATUS_OPEN', location: 'HCM' },
                  { id: 'j2', title: 'Bản nháp Go', status: 'JOB_STATUS_DRAFT', location: 'Hà Nội' },
                ],
        })
      }),
    )
    renderApp(['/recruiter/jobs'])
    expect(await screen.findByRole('link', { name: 'Backend Go' })).toHaveAttribute('href', '/recruiter/jobs/j1')
    expect(screen.getByRole('link', { name: 'Tạo tin mới' })).toHaveAttribute('href', '/recruiter/jobs/new')
    await userEvent.selectOptions(screen.getByLabelText('Trạng thái'), 'JOB_STATUS_DRAFT')
    await screen.findByRole('link', { name: 'Bản nháp Go' })
    expect(screen.queryByRole('link', { name: 'Backend Go' })).not.toBeInTheDocument()
    expect(seen).toEqual([null, 'JOB_STATUS_DRAFT'])
  })
})
