import { Link } from 'react-router-dom'
import { EmptyState } from '@/components/ui/EmptyState'

export function NotFoundPage() {
  return <EmptyState message="Không tìm thấy trang" action={<Link className="text-indigo-700 underline" to="/jobs">Về trang việc làm</Link>} />
}
