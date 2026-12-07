import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { setAccessToken } from '@/auth/session'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const B = 'http://localhost:8080'

function login() {
  const token = makeJwt({ sub: 'r1', role: 'recruiter' })
  setAccessToken(token)
  server.use(
    http.post(`${B}/v1/auth/refresh`, () => HttpResponse.json({ access_token: token, expires_in: 900 })),
    http.post(`${B}/v1/ws/ticket`, () => HttpResponse.json({}, { status: 500 })),
    http.get(`${B}/v1/notifications`, () => HttpResponse.json({ notifications: [] })),
  )
}

describe('JobFormPage', () => {
  it('creates a draft with POST /v1/jobs', async () => {
    login()
    let body: Record<string, unknown> | undefined
    server.use(
      http.post(`${B}/v1/jobs`, async ({ request }) => {
        body = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({ id: 'j9', ...body, status: 'JOB_STATUS_DRAFT' })
      }),
      http.get(`${B}/v1/jobs/j9`, () => HttpResponse.json({ id: 'j9', title: 'Backend Go Engineer', status: 'JOB_STATUS_DRAFT' })),
      http.get(`${B}/v1/jobs/j9/candidates`, () => HttpResponse.json({ candidates: [] })),
      http.get(`${B}/v1/applications`, () => HttpResponse.json({ applications: [] })),
    )
    renderApp(['/recruiter/jobs/new'])
    await userEvent.type(await screen.findByLabelText('Tiêu đề'), 'Backend Go Engineer')
    await userEvent.type(screen.getByLabelText('Mô tả'), 'Xây dựng dịch vụ backend bằng Go và Kafka.')
    await userEvent.type(screen.getByLabelText('Địa điểm'), 'Hà Nội')
    await userEvent.selectOptions(screen.getByLabelText('Cấp bậc'), 'JOB_LEVEL_SENIOR')
    await userEvent.type(screen.getByLabelText('Lương tối thiểu (₫)'), '15000000')
    await userEvent.type(screen.getByLabelText('Kỹ năng bắt buộc'), 'Go{Enter}Kafka{Enter}')
    await userEvent.click(screen.getByRole('button', { name: 'Tạo tin' }))
    expect(await screen.findByRole('heading', { name: 'Backend Go Engineer' })).toBeInTheDocument()
    expect(body).toMatchObject({
      title: 'Backend Go Engineer',
      location: 'Hà Nội',
      level: 'JOB_LEVEL_SENIOR',
      salary_min: 15000000,
      required_skills: ['Go', 'Kafka'],
    })
  })

  it('validates required title and description in Vietnamese', async () => {
    login()
    renderApp(['/recruiter/jobs/new'])
    await userEvent.click(await screen.findByRole('button', { name: 'Tạo tin' }))
    expect(screen.getByText('Vui lòng nhập tiêu đề')).toBeInTheDocument()
    expect(screen.getByText('Vui lòng nhập mô tả')).toBeInTheDocument()
    expect(screen.getByText('Vui lòng nhập địa điểm')).toBeInTheDocument()
  })

  it('edit loads the job, PATCHes it, publishes via :publish and closes via :close', async () => {
    login()
    let patch: Record<string, unknown> | undefined
    let published = false
    let closed = false
    const job = {
      id: 'j1',
      title: 'Backend Go',
      description: 'Mô tả công việc đủ dài để hợp lệ.',
      location: 'HCM',
      level: 'JOB_LEVEL_MIDDLE',
      required_skills: ['Go'],
      status: 'JOB_STATUS_DRAFT',
    }
    server.use(
      http.get(`${B}/v1/jobs/j1`, () => HttpResponse.json(job)),
      http.patch(`${B}/v1/jobs/j1`, async ({ request }) => {
        patch = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({ ...job, ...patch, required_skills: ['Go', 'gRPC'] })
      }),
      http.post(`${B}/v1/jobs/j1\\:publish`, () => {
        published = true
        return HttpResponse.json({ ...job, status: 'JOB_STATUS_OPEN' })
      }),
      http.post(`${B}/v1/jobs/j1\\:close`, () => {
        closed = true
        return HttpResponse.json({ ...job, status: 'JOB_STATUS_CLOSED' })
      }),
    )
    renderApp(['/recruiter/jobs/j1/edit'])
    const title = await screen.findByLabelText('Tiêu đề')
    await waitFor(() => expect(title).toHaveValue('Backend Go'))
    await userEvent.clear(title)
    await userEvent.type(title, 'Backend Go Senior')
    await userEvent.type(screen.getByLabelText('Kỹ năng bắt buộc'), 'gRPC{Enter}')
    await userEvent.click(screen.getByRole('button', { name: 'Lưu thay đổi' }))
    await waitFor(() => expect(patch).toMatchObject({ title: 'Backend Go Senior', required_skills: { values: ['Go', 'gRPC'] } }))
    await userEvent.click(await screen.findByRole('button', { name: 'Đăng tin' }))
    expect(await screen.findByText('Đang mở')).toBeInTheDocument()
    expect(published).toBe(true)
    await userEvent.click(screen.getByRole('button', { name: 'Đóng tin' }))
    expect(await screen.findByText('Đã đóng')).toBeInTheDocument()
    expect(closed).toBe(true)
  })
})
