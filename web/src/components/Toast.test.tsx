import { act, render, screen } from '@testing-library/react'
import { ToastProvider, useToast } from './Toast'

function Trigger() {
  const toast = useToast()
  return <button onClick={() => toast.show('Đã lưu', 'success')}>go</button>
}

describe('Toast', () => {
  it('shows a message and dismisses it after a few seconds', () => {
    vi.useFakeTimers()
    try {
      render(
        <ToastProvider>
          <Trigger />
        </ToastProvider>,
      )
      act(() => screen.getByText('go').click())
      expect(screen.getByText('Đã lưu')).toBeInTheDocument()
      act(() => {
        vi.advanceTimersByTime(4100)
      })
      expect(screen.queryByText('Đã lưu')).not.toBeInTheDocument()
    } finally {
      vi.useRealTimers()
    }
  })
})
