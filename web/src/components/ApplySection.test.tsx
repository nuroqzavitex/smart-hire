import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { makeJwt } from '@/test/jwt'
import { renderApp } from '@/test/render'
import { server } from '@/test/server'

const API = 'http://localhost:8080/v1'

function asRole(role: 'candidate' | 'recruiter' | null) {
  server.use(
    http.post(`${API}/auth/refresh`, () =>
      role
        ? HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role }), expires_in: 900 })
        : HttpResponse.json({}, { status: 401 }),
    ),
    http.get(`${API}/jobs/j1`, () =>
      HttpResponse.json({ id: 'j1', title: 'Backend Go', description: 'd', required_skills: ['go'] }),
    ),
  )
}

function cvs(list: unknown[]) {
  server.use(http.get(`${API}/cvs`, () => HttpResponse.json({ cvs: list })))
}

const parsed = { id: 'cv1', file_name: 'one.pdf', status: 'CV_STATUS_PARSED' }

describe('ApplySection', () => {
  it('guest sees a login link with next', async () => {
    asRole(null)
    renderApp(['/jobs/j1'])
    const link = await screen.findByRole('link', { name: /Đăng nhập để ứng tuyển/ })
    expect(link).toHaveAttribute('href', '/login?next=%2Fjobs%2Fj1')
  })

  it('recruiter sees nothing', async () => {
    asRole('recruiter')
    renderApp(['/jobs/j1'])
    await screen.findByRole('heading', { name: 'Backend Go' })
    await waitFor(() => expect(screen.queryByRole('link', { name: /Đăng nhập để ứng tuyển/ })).toBeNull())
    expect(screen.queryByRole('button', { name: 'Ứng tuyển' })).toBeNull()
  })

  it('candidate without parsed cv is told to upload one', async () => {
    asRole('candidate')
    cvs([{ id: 'cv2', file_name: 'x.pdf', status: 'CV_STATUS_UPLOADED' }])
    renderApp(['/jobs/j1'])
    expect(await screen.findByText(/Bạn cần tải lên và phân tích CV/)).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Tải CV lên' })).toHaveAttribute('href', '/me/cvs')
    expect(screen.queryByRole('button', { name: 'Ứng tuyển' })).toBeNull()
  })

  it('submits POST /v1/applications with the selected parsed cv and an Idempotency-Key header', async () => {
    asRole('candidate')
    cvs([parsed, { id: 'cv3', file_name: 'two.pdf', status: 'CV_STATUS_PARSED' }])
    let body: unknown
    let key: string | null = null
    server.use(
      http.post(`${API}/applications`, async ({ request }) => {
        body = await request.json()
        key = request.headers.get('Idempotency-Key')
        return HttpResponse.json({ id: 'a1', status: 'APPLICATION_STATUS_PENDING' }, { status: 202 })
      }),
    )
    const user = userEvent.setup()
    renderApp(['/jobs/j1'])
    await user.click(await screen.findByRole('button', { name: 'Ứng tuyển' }))
    await user.selectOptions(await screen.findByLabelText('Chọn CV'), 'cv3')
    await user.click(screen.getByRole('button', { name: 'Gửi đơn' }))
    expect(await screen.findByText(/Đã gửi đơn ứng tuyển/)).toBeInTheDocument()
    expect(body).toEqual({ job_id: 'j1', cv_id: 'cv3' })
    expect(key).toMatch(/^[0-9a-f-]{36}$/)
  })

  it('ApplyDialog reuses the idempotency key on retry', async () => {
    asRole('candidate')
    cvs([parsed])
    const keys: (string | null)[] = []
    server.use(
      http.post(`${API}/applications`, ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'))
        return keys.length === 1
          ? HttpResponse.json({ error: { code: 'UNAVAILABLE', message: 'x' } }, { status: 503 })
          : HttpResponse.json({ id: 'a1' }, { status: 202 })
      }),
    )
    const user = userEvent.setup()
    renderApp(['/jobs/j1'])
    await user.click(await screen.findByRole('button', { name: 'Ứng tuyển' }))
    await user.click(await screen.findByRole('button', { name: 'Gửi đơn' }))
    expect(await screen.findByText(/Hệ thống đang bận/)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Gửi đơn' }))
    expect(await screen.findByText(/Đã gửi đơn ứng tuyển/)).toBeInTheDocument()
    expect(keys).toHaveLength(2)
    expect(keys[0]).toBe(keys[1])
  })

  it('a reopened dialog creates a new idempotency key', async () => {
    asRole('candidate')
    cvs([parsed])
    const keys: (string | null)[] = []
    server.use(
      http.post(`${API}/applications`, ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'))
        return HttpResponse.json({ error: { code: 'UNAVAILABLE', message: 'x' } }, { status: 503 })
      }),
    )
    const user = userEvent.setup()
    renderApp(['/jobs/j1'])
    await user.click(await screen.findByRole('button', { name: 'Ứng tuyển' }))
    await user.click(await screen.findByRole('button', { name: 'Gửi đơn' }))
    await screen.findByText(/Hệ thống đang bận/)
    await user.click(screen.getByRole('button', { name: 'Đóng' }))
    await user.click(screen.getByRole('button', { name: 'Ứng tuyển' }))
    await user.click(await screen.findByRole('button', { name: 'Gửi đơn' }))
    await waitFor(() => expect(keys).toHaveLength(2))
    expect(keys[0]).not.toBe(keys[1])
  })

  it('uses a new idempotency key after selecting a different cv', async () => {
    asRole('candidate')
    cvs([parsed, { id: 'cv3', file_name: 'two.pdf', status: 'CV_STATUS_PARSED' }])
    const keys: (string | null)[] = []
    server.use(
      http.post(`${API}/applications`, ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'))
        return HttpResponse.json({ error: { code: 'UNAVAILABLE', message: 'x' } }, { status: 503 })
      }),
    )
    const user = userEvent.setup()
    renderApp(['/jobs/j1'])
    await user.click(await screen.findByRole('button', { name: 'Ứng tuyển' }))
    await user.click(await screen.findByRole('button', { name: 'Gửi đơn' }))
    await screen.findByText(/Hệ thống đang bận/)
    await user.selectOptions(screen.getByLabelText('Chọn CV'), 'cv3')
    await user.click(screen.getByRole('button', { name: 'Gửi đơn' }))
    await waitFor(() => expect(keys).toHaveLength(2))
    expect(keys[0]).not.toBe(keys[1])
  })

  it('shows "Bạn đã ứng tuyển công việc này" on 409', async () => {
    asRole('candidate')
    cvs([parsed])
    server.use(
      http.post(`${API}/applications`, () =>
        HttpResponse.json({ error: { code: 'ALREADY_EXISTS', message: 'already applied' } }, { status: 409 }),
      ),
    )
    const user = userEvent.setup()
    renderApp(['/jobs/j1'])
    await user.click(await screen.findByRole('button', { name: 'Ứng tuyển' }))
    await user.click(await screen.findByRole('button', { name: 'Gửi đơn' }))
    expect(await screen.findByText('Bạn đã ứng tuyển công việc này')).toBeInTheDocument()
  })
})
