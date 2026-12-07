import { act, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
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

const parsedCv = (over: object = {}) => ({
  id: 'cv1',
  file_name: 'cv.pdf',
  status: 'CV_STATUS_PARSED',
  version: '2',
  parsed: {
    full_name: 'Nguyễn Văn A',
    email: 'a@example.vn',
    current_title: 'Backend',
    location: 'Hà Nội',
    years_of_experience: 3,
    skills: ['Go', 'Kafka'],
    languages: ['Tiếng Anh'],
    education: [{ school: 'ĐH Bách Khoa' }],
    experiences: [{ company: 'ACME', title: 'Dev', highlights: ['Xây dựng API'] }],
  },
  ...over,
})

describe('CvDetailPage', () => {
  it('renders parsed fields and saves edits with PATCH /v1/cvs/{id}/parsed', async () => {
    login()
    let patched: unknown
    server.use(
      http.get(`${API}/cvs/cv1`, () => HttpResponse.json(parsedCv())),
      http.get(`${API}/cvs/cv1/recommended-jobs`, () => HttpResponse.json({ jobs: [] })),
      http.patch(`${API}/cvs/cv1/parsed`, async ({ request }) => {
        patched = await request.json()
        return HttpResponse.json(parsedCv({ version: '3' }))
      }),
    )
    renderApp(['/me/cvs/cv1'])
    const name = await screen.findByLabelText('Họ và tên')
    expect(name).toHaveValue('Nguyễn Văn A')
    expect(screen.getByLabelText('Số năm kinh nghiệm')).toHaveValue(3)
    expect(screen.getByText('ĐH Bách Khoa')).toBeInTheDocument()
    await userEvent.clear(name)
    await userEvent.type(name, 'Trần B')
    await userEvent.type(screen.getByLabelText('Kỹ năng'), 'Docker{Enter}')
    await userEvent.click(screen.getByRole('button', { name: 'Xoá kỹ năng Kafka' }))
    await userEvent.click(screen.getByRole('button', { name: 'Lưu thay đổi' }))
    await waitFor(() => expect(patched).toBeDefined())
    expect(patched).toMatchObject({
      full_name: 'Trần B',
      skills: ['Go', 'Docker'],
      years_of_experience: 3,
      email: 'a@example.vn',
      education: [{ school: 'ĐH Bách Khoa' }],
    })
    expect(await screen.findByText('Đã lưu thông tin CV')).toBeInTheDocument()
  })

  describe('polling', () => {
    beforeEach(() => {
      vi.useFakeTimers({ shouldAdvanceTime: true, toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] })
    })
    afterEach(() => {
      vi.useRealTimers()
    })

    it('CvDetail polls while parsing', async () => {
      login()
      let gets = 0
      server.use(
        http.get(`${API}/cvs/cv1`, () => {
          gets++
          return HttpResponse.json(gets >= 2 ? parsedCv() : parsedCv({ status: 'CV_STATUS_UPLOADED', parsed: undefined }))
        }),
        http.get(`${API}/cvs/cv1/recommended-jobs`, () => HttpResponse.json({ jobs: [] })),
      )
      renderApp(['/me/cvs/cv1'])
      await waitFor(() => expect(gets).toBe(1))
      expect(await screen.findByText(/đang được phân tích/)).toBeInTheDocument()
      await act(() => vi.advanceTimersByTimeAsync(5000))
      expect(await screen.findByLabelText('Họ và tên')).toBeInTheDocument()
      expect(gets).toBe(2)
      await act(() => vi.advanceTimersByTimeAsync(30000))
      expect(gets).toBe(2)
    })

    it('RecommendedJobs polls while the list is empty, then stops', async () => {
      // Matching finishes after the CV turns PARSED and no realtime event reaches the candidate.
      login()
      let gets = 0
      server.use(
        http.get(`${API}/cvs/cv1`, () => HttpResponse.json(parsedCv())),
        http.get(`${API}/cvs/cv1/recommended-jobs`, () => {
          gets++
          return HttpResponse.json({ jobs: gets >= 2 ? [{ job_id: 'j1', title: 'Backend Go', score: 70 }] : [] })
        }),
      )
      renderApp(['/me/cvs/cv1'])
      expect(await screen.findByText('Chưa có việc làm phù hợp')).toBeInTheDocument()
      expect(gets).toBe(1)
      await act(() => vi.advanceTimersByTimeAsync(5000))
      expect(await screen.findByRole('link', { name: 'Backend Go' })).toBeInTheDocument()
      expect(gets).toBe(2)
      await act(() => vi.advanceTimersByTimeAsync(30000))
      expect(gets).toBe(2)
    })

    it('RecommendedJobs stops polling an empty list after 2 minutes', async () => {
      login()
      let gets = 0
      server.use(
        http.get(`${API}/cvs/cv1`, () => HttpResponse.json(parsedCv())),
        http.get(`${API}/cvs/cv1/recommended-jobs`, () => {
          gets++
          return HttpResponse.json({ jobs: [] })
        }),
      )
      renderApp(['/me/cvs/cv1'])
      await waitFor(() => expect(gets).toBe(1))
      await act(() => vi.advanceTimersByTimeAsync(125_000))
      const atStop = gets
      expect(atStop).toBeGreaterThan(20)
      expect(atStop).toBeLessThanOrEqual(26)
      await act(() => vi.advanceTimersByTimeAsync(60_000))
      expect(gets).toBe(atStop)
    })

    it('stops polling after 2 minutes', async () => {
      login()
      let gets = 0
      server.use(
        http.get(`${API}/cvs/cv1`, () => {
          gets++
          return HttpResponse.json(parsedCv({ status: 'CV_STATUS_UPLOADED', parsed: undefined }))
        }),
      )
      renderApp(['/me/cvs/cv1'])
      await waitFor(() => expect(gets).toBe(1))
      await act(() => vi.advanceTimersByTimeAsync(125_000))
      const atStop = gets
      expect(atStop).toBeGreaterThan(20)
      expect(atStop).toBeLessThanOrEqual(26)
      await act(() => vi.advanceTimersByTimeAsync(60_000))
      expect(gets).toBe(atStop)
    })
  })

  it('shows reparse button on FAILED and calls :reparse', async () => {
    login()
    let reparsed = false
    server.use(
      http.get(`${API}/cvs/cv1`, () =>
        HttpResponse.json(
          reparsed
            ? parsedCv({ status: 'CV_STATUS_UPLOADED', parsed: undefined })
            : parsedCv({ status: 'CV_STATUS_FAILED', parsed: undefined }),
        ),
      ),
      http.post(`${API}/cvs/cv1:reparse`, () => {
        reparsed = true
        return HttpResponse.json(parsedCv({ status: 'CV_STATUS_UPLOADED', parsed: undefined }))
      }),
    )
    renderApp(['/me/cvs/cv1'])
    await userEvent.click(await screen.findByRole('button', { name: 'Phân tích lại' }))
    await waitFor(() => expect(reparsed).toBe(true))
    expect(await screen.findByText(/đang được phân tích/)).toBeInTheDocument()
  })

  it('shows recommended jobs with score badges, matched and missing skills', async () => {
    login()
    server.use(
      http.get(`${API}/cvs/cv1`, () => HttpResponse.json(parsedCv())),
      http.get(`${API}/cvs/cv1/recommended-jobs`, () =>
        HttpResponse.json({
          jobs: [
            {
              job_id: 'j1',
              title: 'Backend Go',
              location: 'Hà Nội',
              salary_min: 15000000,
              salary_max: 25000000,
              score: 82.4,
              breakdown: { matched_skills: ['Go'], missing_skills: ['Rust'] },
            },
          ],
        }),
      ),
    )
    renderApp(['/me/cvs/cv1'])
    const link = await screen.findByRole('link', { name: 'Backend Go' })
    expect(link).toHaveAttribute('href', '/jobs/j1')
    expect(screen.getByText('82')).toBeInTheDocument()
    expect(screen.getByText('Kỹ năng khớp:')).toBeInTheDocument()
    expect(screen.getByText('Rust')).toBeInTheDocument()
  })
})
