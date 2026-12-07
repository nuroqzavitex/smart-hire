import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render } from '@testing-library/react'
import { ToastProvider } from '@/components/Toast'
import { server } from '@/test/server'
import { CvUpload } from './CvUpload'

const API = 'http://localhost:8080/v1'

function setup(put = vi.fn().mockResolvedValue(undefined)) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const spy = vi.spyOn(qc, 'invalidateQueries')
  render(
    <QueryClientProvider client={qc}>
      <ToastProvider>
        <CvUpload put={put} />
      </ToastProvider>
    </QueryClientProvider>,
  )
  return { put, spy }
}

const pdf = () => new File(['%PDF'], 'cv.pdf', { type: 'application/pdf' })

describe('CvUpload', () => {
  it('requests an upload url, puts the file, completes and invalidates cvs', async () => {
    const order: string[] = []
    let createBody: unknown
    server.use(
      http.post(`${API}/cvs/upload-url`, async ({ request }) => {
        createBody = await request.json()
        order.push('create')
        return HttpResponse.json({ cv_id: 'cv1', upload_url: 'http://minio/put' })
      }),
      http.post(`${API}/cvs/cv1:complete`, () => {
        order.push('complete')
        return HttpResponse.json({ id: 'cv1', status: 'CV_STATUS_UPLOADED' })
      }),
    )
    const put = vi.fn().mockImplementation(async () => {
      order.push('put')
    })
    const { spy } = setup(put)
    await userEvent.upload(screen.getByLabelText(/Chọn file CV/), pdf())
    await userEvent.click(screen.getByLabelText(/Tôi đồng ý/))
    await userEvent.click(screen.getByRole('button', { name: 'Tải lên' }))
    await waitFor(() => expect(spy).toHaveBeenCalledWith({ queryKey: ['cvs'] }))
    expect(order).toEqual(['create', 'put', 'complete'])
    expect(createBody).toEqual({ consent: true, file_name: 'cv.pdf' })
    expect(put).toHaveBeenCalledWith('http://minio/put', expect.any(File), expect.any(Function))
  })

  it('shows progress percent', async () => {
    server.use(
      http.post(`${API}/cvs/upload-url`, () => HttpResponse.json({ cv_id: 'cv1', upload_url: 'http://minio/put' })),
      http.post(`${API}/cvs/cv1:complete`, () => HttpResponse.json({ id: 'cv1' })),
    )
    let release!: () => void
    const put = vi.fn().mockImplementation(
      (_u: string, _f: File, onProgress: (p: number) => void) =>
        new Promise<void>((resolve) => {
          onProgress(42)
          release = resolve
        }),
    )
    setup(put)
    await userEvent.upload(screen.getByLabelText(/Chọn file CV/), pdf())
    await userEvent.click(screen.getByLabelText(/Tôi đồng ý/))
    await userEvent.click(screen.getByRole('button', { name: 'Tải lên' }))
    expect(await screen.findByText('Đang tải lên 42%')).toBeInTheDocument()
    release()
    await waitFor(() => expect(screen.queryByText(/Đang tải lên/)).not.toBeInTheDocument())
  })

  it('rejects non-pdf and >5MB files without calling the api', async () => {
    const { put } = setup()
    // any request would hit msw's unhandled handler and fail the test
    const input = screen.getByLabelText(/Chọn file CV/)
    await userEvent.upload(input, new File(['x'], 'cv.docx', { type: 'application/msword' }), { applyAccept: false })
    expect(screen.getByRole('alert')).toHaveTextContent('Chỉ chấp nhận file PDF')
    const big = new File(['x'], 'big.pdf', { type: 'application/pdf' })
    Object.defineProperty(big, 'size', { value: 5 * 1024 * 1024 + 1 })
    await userEvent.upload(input, big)
    expect(screen.getByRole('alert')).toHaveTextContent('File quá lớn, tối đa 5 MB')
    await userEvent.click(screen.getByLabelText(/Tôi đồng ý/))
    expect(screen.getByRole('button', { name: 'Tải lên' })).toBeDisabled()
    expect(put).not.toHaveBeenCalled()
  })
})
