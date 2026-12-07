import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'

const API = 'http://localhost:8080/v1'

function guest() {
  server.use(http.post(`${API}/auth/refresh`, () => HttpResponse.json({}, { status: 401 })))
}

const job = (id: string, title: string) => ({
  id,
  title,
  location: 'Hà Nội',
  level: 'JOB_LEVEL_SENIOR',
  salary_min: 15000000,
  salary_max: 25000000,
  required_skills: ['go'],
})

describe('JobsPage', () => {
  it('searches with q, location and level from the form and syncs them to the url', async () => {
    guest()
    const seen: URL[] = []
    server.use(
      http.get(`${API}/jobs`, ({ request }) => {
        seen.push(new URL(request.url))
        return HttpResponse.json({ jobs: [job('j1', 'Backend Go')] })
      }),
    )
    const { router } = renderApp(['/jobs'])
    await screen.findByText('Backend Go')
    await userEvent.type(screen.getByLabelText('Từ khoá'), 'golang')
    await userEvent.type(screen.getByLabelText('Địa điểm'), 'Hà Nội')
    await userEvent.selectOptions(screen.getByLabelText('Cấp bậc'), 'JOB_LEVEL_SENIOR')
    await userEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
    await waitFor(() => expect(router.state.location.search).toContain('q=golang'))
    expect(router.state.location.search).toContain('level=JOB_LEVEL_SENIOR')
    expect(router.state.location.search).toContain('location=')
    await waitFor(() => {
      const last = seen[seen.length - 1]
      expect(last.searchParams.get('q')).toBe('golang')
      expect(last.searchParams.get('location')).toBe('Hà Nội')
      expect(last.searchParams.get('level')).toBe('JOB_LEVEL_SENIOR')
    })
  })

  it('filters by skills, sends them repeated and syncs them to the url', async () => {
    guest()
    const seen: URL[] = []
    server.use(
      http.get(`${API}/jobs`, ({ request }) => {
        seen.push(new URL(request.url))
        return HttpResponse.json({ jobs: [job('j1', 'Backend Go')] })
      }),
    )
    const { router } = renderApp(['/jobs'])
    await screen.findByText('Backend Go')
    const input = screen.getByLabelText('Kỹ năng')
    await userEvent.type(input, 'go{Enter}')
    await userEvent.type(input, 'sql{Enter}')
    await userEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
    await waitFor(() => expect(router.state.location.search).toBe('?skills=go&skills=sql'))
    await waitFor(() => expect(seen[seen.length - 1].searchParams.getAll('skills')).toEqual(['go', 'sql']))
  })

  it('loads more with page_token', async () => {
    guest()
    server.use(
      http.get(`${API}/jobs`, ({ request }) => {
        const tok = new URL(request.url).searchParams.get('page_token')
        return tok
          ? HttpResponse.json({ jobs: [job('j2', 'Job Hai')] })
          : HttpResponse.json({ jobs: [job('j1', 'Job Một')], next_page_token: 'tok2' })
      }),
    )
    renderApp(['/jobs'])
    await screen.findByText('Job Một')
    await userEvent.click(screen.getByRole('button', { name: 'Xem thêm' }))
    await screen.findByText('Job Hai')
    expect(screen.getByText('Job Một')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Xem thêm' })).not.toBeInTheDocument()
  })

  it('shows the degraded notice when degraded is true', async () => {
    guest()
    server.use(http.get(`${API}/jobs`, () => HttpResponse.json({ jobs: [job('j1', 'A')], degraded: true })))
    renderApp(['/jobs'])
    expect(await screen.findByText(/Tìm kiếm đang chạy ở chế độ dự phòng/)).toBeInTheDocument()
  })

  it('shows empty state', async () => {
    guest()
    server.use(http.get(`${API}/jobs`, () => HttpResponse.json({ jobs: [] })))
    renderApp(['/jobs'])
    expect(await screen.findByText('Không tìm thấy việc làm phù hợp')).toBeInTheDocument()
  })

  it('shows error state with retry', async () => {
    guest()
    let n = 0
    server.use(
      http.get(`${API}/jobs`, () =>
        n++ === 0
          ? HttpResponse.json({ error: { code: 'INTERNAL', message: 'x', request_id: 'r1' } }, { status: 500 })
          : HttpResponse.json({ jobs: [job('j1', 'Sau retry')] }),
      ),
    )
    renderApp(['/jobs'])
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
    expect(await screen.findByText('Sau retry')).toBeInTheDocument()
  })
})
