import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api } from '@/api/client'
import { unwrap } from '@/api/errors'

export function useNotifications() {
  return useQuery({
    queryKey: ['notifications'],
    queryFn: async () => unwrap(await api.GET('/v1/notifications', {})),
  })
}

export function NotificationBell() {
  const { data } = useNotifications()
  const unread = (data?.notifications ?? []).filter((n) => n.read_at == null).length
  return (
    <Link
      to="/notifications"
      aria-label={unread > 0 ? `Thông báo, ${unread} chưa đọc` : 'Thông báo'}
      className="relative inline-flex items-center rounded-md px-2 py-1 text-slate-700 hover:bg-slate-100"
    >
      <span aria-hidden="true">🔔</span>
      {unread > 0 && (
        <span aria-hidden="true" className="ml-1 rounded-full bg-red-600 px-1.5 text-xs font-semibold text-white">
          {unread}
        </span>
      )}
    </Link>
  )
}
