export class ApiError extends Error {
  status: number
  code: string
  requestId?: string

  constructor(status: number, code: string, message: string, requestId?: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
    this.requestId = requestId
  }
}

type Envelope = { error?: { code?: string; message?: string; request_id?: string } }

export function unwrap<T>(r: { data?: T; error?: unknown; response: Response }): T {
  if (r.error === undefined && r.response.ok) return r.data as T
  const env = (r.error as Envelope | null | undefined)?.error
  throw new ApiError(
    r.response.status,
    env?.code ?? 'UNKNOWN',
    env?.message ?? 'Đã có lỗi xảy ra',
    env?.request_id,
  )
}

const VI_MESSAGES: Record<string, string> = {
  UNAUTHENTICATED: 'Phiên đăng nhập đã hết hạn, vui lòng đăng nhập lại',
  PERMISSION_DENIED: 'Bạn không có quyền thực hiện thao tác này',
  RESOURCE_EXHAUSTED: 'Bạn thao tác quá nhanh, vui lòng thử lại sau',
  INVALID_ARGUMENT: 'Dữ liệu không hợp lệ',
  UNAVAILABLE: 'Hệ thống đang bận, vui lòng thử lại',
  DEADLINE_EXCEEDED: 'Hệ thống đang bận, vui lòng thử lại',
  INTERNAL: 'Hệ thống đang bận, vui lòng thử lại',
  NOT_FOUND: 'Không tìm thấy dữ liệu',
}

/** Vietnamese message for an error: overrides, then known gateway codes, then the server message. */
export function errorMessage(err: unknown, overrides: Partial<Record<string, string>> = {}): string {
  if (err instanceof ApiError) {
    return overrides[err.code] ?? VI_MESSAGES[err.code] ?? (err.message || 'Đã có lỗi xảy ra')
  }
  return 'Đã có lỗi xảy ra'
}
