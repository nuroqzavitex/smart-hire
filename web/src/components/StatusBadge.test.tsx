import { render, screen } from '@testing-library/react'
import { StatusBadge } from './StatusBadge'

describe('StatusBadge', () => {
  it.each([
    ['CV_STATUS_UPLOADED', 'Đang phân tích…'],
    ['PARSED', 'Đã phân tích'],
    ['CV_STATUS_FAILED', 'Lỗi phân tích'],
    ['APPLICATION_STATUS_NEEDS_MANUAL_REVIEW', 'Chờ nhà tuyển dụng xem'],
    ['APPLICATION_STATUS_CANCELLED', 'Đã huỷ'],
  ])('%s -> %s', (status, label) => {
    render(<StatusBadge status={status} />)
    expect(screen.getByText(label)).toBeInTheDocument()
  })
})
