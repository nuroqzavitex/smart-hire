import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { CvUpload } from '@/components/CvUpload'
import { StatusBadge } from '@/components/StatusBadge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { formatDate } from '@/lib/format'

export function CvListPage() {
  const query = useQuery({
    queryKey: ['cvs'],
    queryFn: async () => unwrap(await api.GET('/v1/cvs', {})),
  })

  return (
    <div className="space-y-6">
      <h1 className="text-2xl font-semibold">CV của tôi</h1>
      <CvUpload />
      {query.isPending ? (
        <Spinner />
      ) : query.isError ? (
        <ErrorState
          message={errorMessage(query.error)}
          requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
          onRetry={() => void query.refetch()}
        />
      ) : !query.data.cvs?.length ? (
        <EmptyState message="Bạn chưa có CV nào. Hãy tải lên CV đầu tiên của bạn." />
      ) : (
        <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
          {query.data.cvs.map((cv) => (
            <li key={cv.id} className="flex items-center justify-between gap-3 p-4">
              <div>
                <Link className="font-medium text-indigo-700 underline" to={`/me/cvs/${cv.id}`}>
                  {cv.file_name}
                </Link>
                {cv.created_at && <p className="text-xs text-slate-500">{formatDate(cv.created_at)}</p>}
              </div>
              {cv.status && <StatusBadge status={cv.status} />}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
