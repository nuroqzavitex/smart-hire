import { Badge } from '@/components/ui/Badge'

const STATUSES: Record<string, [string, 'neutral' | 'success']> = {
  DRAFT: ['Nháp', 'neutral'],
  OPEN: ['Đang mở', 'success'],
  CLOSED: ['Đã đóng', 'neutral'],
}

export function JobStatusBadge({ status }: { status: string }) {
  const key = status.replace(/^JOB_STATUS_/, '')
  const [label, tone] = STATUSES[key] ?? [key, 'neutral' as const]
  return <Badge tone={tone}>{label}</Badge>
}
