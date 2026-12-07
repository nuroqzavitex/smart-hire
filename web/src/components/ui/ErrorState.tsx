import { Button } from './Button'

export function ErrorState({
  message = 'Đã có lỗi xảy ra',
  requestId,
  onRetry,
}: {
  message?: string
  requestId?: string
  onRetry?: () => void
}) {
  return (
    <div role="alert" className="space-y-3 rounded-lg border border-red-200 bg-red-50 p-6 text-sm text-red-800">
      <p>{message}</p>
      {requestId && <p className="text-xs text-slate-500">Mã yêu cầu: {requestId}</p>}
      {onRetry && (
        <Button variant="secondary" onClick={onRetry}>
          Thử lại
        </Button>
      )}
    </div>
  )
}
