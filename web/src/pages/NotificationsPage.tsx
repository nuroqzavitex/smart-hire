import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { useAuth } from '@/auth/AuthProvider'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { useNotifications } from '@/components/NotificationBell'
import { Button } from '@/components/ui/Button'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { useToast } from '@/components/Toast'
import { formatDate } from '@/lib/format'

function targetOf(data: Record<string, string> | undefined, role?: string): string | null {
  if (role === 'recruiter') return data?.job_id ? `/recruiter/jobs/${data.job_id}` : null
  if (data?.cv_id) return `/me/cvs/${data.cv_id}`
  if (data?.application_id) return '/me/applications'
  if (data?.job_id) return `/jobs/${data.job_id}`
  return null
}

export function NotificationsPage() {
  const { user } = useAuth()
  const query = useNotifications()
  const queryClient = useQueryClient()
  const toast = useToast()
  const markRead = useMutation({
    mutationFn: async (id: string) =>
      unwrap(await api.POST('/v1/notifications/{id}:read', { params: { path: { id } }, body: {} })),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['notifications'] }),
    onError: (err) => toast.show(errorMessage(err), 'error'),
  })

  return (
    <div className="space-y-6">
      <h1 className="text-2xl font-semibold">Thông báo</h1>
      {query.isPending ? (
        <Spinner />
      ) : query.isError ? (
        <ErrorState
          message={errorMessage(query.error)}
          requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
          onRetry={() => void query.refetch()}
        />
      ) : !query.data.notifications?.length ? (
        <EmptyState message="Bạn chưa có thông báo nào." />
      ) : (
        <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
          {query.data.notifications.map((n) => {
            const unread = n.read_at == null
            const to = targetOf(n.data, user?.role)
            return (
              <li key={n.id} className="flex items-start justify-between gap-3 p-4">
                <div className="space-y-1">
                  <p className={unread ? 'font-semibold' : 'text-slate-600'}>{n.title}</p>
                  {n.body && <p className="text-sm text-slate-600">{n.body}</p>}
                  {n.created_at && <p className="text-xs text-slate-500">{formatDate(n.created_at)}</p>}
                </div>
                <div className="flex shrink-0 items-center gap-3 text-sm">
                  {to && (
                    <Link className="text-indigo-700 underline" to={to}>
                      Xem
                    </Link>
                  )}
                  {unread && n.id && (
                    <Button variant="ghost" disabled={markRead.isPending} onClick={() => markRead.mutate(n.id!)}>
                      Đánh dấu đã đọc
                    </Button>
                  )}
                </div>
              </li>
            )
          })}
        </ul>
      )}
    </div>
  )
}
