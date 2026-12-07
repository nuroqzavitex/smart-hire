import { MAX_CV_BYTES, putWithProgress, validateCvFile } from './upload'

const file = (name: string, type: string, size = 10) => {
  const f = new File(['x'], name, { type })
  Object.defineProperty(f, 'size', { value: size })
  return f
}

describe('validateCvFile', () => {
  it('rejects non-pdf and >5MB files without calling the api', () => {
    expect(validateCvFile(file('cv.docx', 'application/msword'))).toBe('Chỉ chấp nhận file PDF')
    expect(validateCvFile(file('cv.pdf', 'application/pdf', MAX_CV_BYTES + 1))).toBe('File quá lớn, tối đa 5 MB')
  })
  it('accepts pdf by mime type or extension, up to 5MB', () => {
    expect(validateCvFile(file('cv.pdf', 'application/pdf', MAX_CV_BYTES))).toBeNull()
    expect(validateCvFile(file('CV.PDF', ''))).toBeNull()
  })
})

describe('putWithProgress', () => {
  it('PUTs with pdf content type, reports progress and resolves on 2xx', async () => {
    const calls: { method?: string; url?: string; headers: Record<string, string>; sent?: unknown } = { headers: {} }
    class FakeXhr {
      status = 200
      withCredentials = true
      upload: { onprogress?: (e: unknown) => void } = {}
      onload?: () => void
      onerror?: () => void
      open(m: string, u: string) {
        calls.method = m
        calls.url = u
      }
      setRequestHeader(k: string, v: string) {
        calls.headers[k] = v
      }
      send(b: unknown) {
        calls.sent = b
        this.upload.onprogress?.({ lengthComputable: true, loaded: 1, total: 4 })
        this.onload?.()
      }
    }
    vi.stubGlobal('XMLHttpRequest', FakeXhr)
    const seen: number[] = []
    await putWithProgress('http://minio/x', file('cv.pdf', 'application/pdf'), (p) => seen.push(p))
    vi.unstubAllGlobals()
    expect(calls.method).toBe('PUT')
    expect(calls.headers['Content-Type']).toBe('application/pdf')
    expect(seen).toEqual([25, 100])
  })

  it('rejects on non-2xx', async () => {
    class FakeXhr {
      status = 403
      upload = {}
      onload?: () => void
      onerror?: () => void
      open() {}
      setRequestHeader() {}
      send() {
        this.onload?.()
      }
    }
    vi.stubGlobal('XMLHttpRequest', FakeXhr)
    await expect(putWithProgress('u', file('a.pdf', 'application/pdf'), () => {})).rejects.toThrow('403')
    vi.unstubAllGlobals()
  })
})
