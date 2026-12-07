import { ApiError, errorMessage, unwrap } from './errors'

describe('unwrap', () => {
  it('unwrap throws ApiError with code, message and request_id from the envelope', () => {
    const res = new Response(null, { status: 409 })
    const envelope = { error: { code: 'CONFLICT', message: 'Đã tồn tại', request_id: 'r-1' } }
    let caught: unknown
    try {
      unwrap({ error: envelope, response: res })
    } catch (e) {
      caught = e
    }
    expect(caught).toBeInstanceOf(ApiError)
    expect(caught).toMatchObject({ status: 409, code: 'CONFLICT', message: 'Đã tồn tại', requestId: 'r-1' })
  })

  it('falls back to UNKNOWN when there is no envelope', () => {
    expect(() => unwrap({ error: 'boom', response: new Response(null, { status: 500 }) })).toThrow('Đã có lỗi xảy ra')
  })

  it('returns data on success', () => {
    expect(unwrap({ data: { a: 1 }, response: new Response(null, { status: 200 }) })).toEqual({ a: 1 })
  })
})

describe('errorMessage', () => {
  const err = (code: string, message = 'english') => new ApiError(400, code, message)

  it('maps known gateway codes to Vietnamese', () => {
    expect(errorMessage(err('PERMISSION_DENIED'))).toBe('Bạn không có quyền thực hiện thao tác này')
    expect(errorMessage(err('RESOURCE_EXHAUSTED'))).toBe('Bạn thao tác quá nhanh, vui lòng thử lại sau')
    expect(errorMessage(err('INVALID_ARGUMENT'))).toBe('Dữ liệu không hợp lệ')
    expect(errorMessage(err('UNAVAILABLE'))).toBe('Hệ thống đang bận, vui lòng thử lại')
    expect(errorMessage(err('INTERNAL'))).toBe('Hệ thống đang bận, vui lòng thử lại')
    expect(errorMessage(err('NOT_FOUND'))).toBe('Không tìm thấy dữ liệu')
  })

  it('prefers overrides, then the server message, then a generic one', () => {
    expect(errorMessage(err('UNAUTHENTICATED'), { UNAUTHENTICATED: 'Sai' })).toBe('Sai')
    expect(errorMessage(err('SOMETHING_NEW', 'server says'))).toBe('server says')
    expect(errorMessage(err('SOMETHING_NEW', ''))).toBe('Đã có lỗi xảy ra')
    expect(errorMessage(new Error('x'))).toBe('Đã có lỗi xảy ra')
  })
})
