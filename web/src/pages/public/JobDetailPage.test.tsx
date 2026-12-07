import { screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'

const API = 'http://localhost:8080/v1'

describe('JobDetailPage', () => {
  beforeEach(() => {
    server.use(http.post(`${API}/auth/refresh`, () => HttpResponse.json({}, { status: 401 })))
  })

  it('renders title, salary range, skills and location', async () => {
    server.use(
      http.get(`${API}/jobs/j1`, () =>
        HttpResponse.json({
          id: 'j1',
          title: 'Backend Go Engineer',
          description: 'Xây dựng dịch vụ',
          location: 'Hà Nội',
          level: 'JOB_LEVEL_SENIOR',
          salary_min: 15000000,
          salary_max: 25000000,
          required_skills: ['go', 'kafka'],
          nice_to_have_skills: ['k8s'],
          published_at: '2026-12-07T10:00:00Z',
        }),
      ),
    )
    renderApp(['/jobs/j1'])
    expect(await screen.findByRole('heading', { name: 'Backend Go Engineer' })).toBeInTheDocument()
    expect(screen.getByText('15–25 triệu')).toBeInTheDocument()
    expect(screen.getByText('Hà Nội')).toBeInTheDocument()
    expect(screen.getByText('kafka')).toBeInTheDocument()
    expect(screen.getByText('k8s')).toBeInTheDocument()
    expect(screen.getByText('07/12/2026')).toBeInTheDocument()
  })

  it('shows not found for 404', async () => {
    server.use(
      http.get(`${API}/jobs/zzz`, () =>
        HttpResponse.json({ error: { code: 'NOT_FOUND', message: 'nf', request_id: 'r' } }, { status: 404 }),
      ),
    )
    renderApp(['/jobs/zzz'])
    expect(await screen.findByText('Không tìm thấy việc làm')).toBeInTheDocument()
  })
})
