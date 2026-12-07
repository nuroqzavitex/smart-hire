import { Badge } from '@/components/ui/Badge'

type Tone = 'neutral' | 'info' | 'success' | 'warning' | 'danger'

const STATUSES: Record<string, [string, Tone]> = {
  UPLOADING: ['Đang tải lên', 'info'],
  UPLOADED: ['Đang phân tích…', 'info'],
  PARSED: ['Đã phân tích', 'success'],
  FAILED: ['Lỗi phân tích', 'danger'],
  PENDING: ['Đang chấm điểm…', 'info'],
  SCREENING: ['Đang chấm điểm…', 'info'],
  SCREENED: ['Đã chấm điểm', 'success'],
  NEEDS_MANUAL_REVIEW: ['Chờ nhà tuyển dụng xem', 'warning'],
  INTERVIEW: ['Phỏng vấn', 'info'],
  OFFERED: ['Đề nghị', 'info'],
  HIRED: ['Đã tuyển', 'success'],
  REJECTED: ['Từ chối', 'danger'],
  CANCELLED: ['Đã huỷ', 'neutral'],
}

/** Accepts bare ("PARSED") or proto-prefixed ("CV_STATUS_PARSED") status names. */
export function normalizeStatus(status: string): string {
  return status.replace(/^(CV|APPLICATION)_STATUS_/, '')
}

export function StatusBadge({ status }: { status: string }) {
  const key = normalizeStatus(status)
  const [label, tone] = STATUSES[key] ?? [key, 'neutral' as Tone]
  return <Badge tone={tone}>{label}</Badge>
}
