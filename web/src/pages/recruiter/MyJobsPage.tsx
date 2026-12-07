import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { JobStatusBadge } from '@/components/JobStatusBadge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'

type JobStatus = components['schemas']['v1JobStatus']

export function MyJobsPage() {
  const [status, setStatus] = useState('')
  const query = useQuery({
    queryKey: ['my-jobs', status],
    queryFn: async () =>
      unwrap(await api.GET('/v1/me/jobs', { params: { query: { status: (status || undefined) as JobStatus | undefined } } })),
  })
  const jobs = query.data?.jobs ?? []

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <h1 className="text-2xl font-semibold">Tin tuyển dụng</h1>
        <Link className="rounded-md bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-700" to="/recruiter/jobs/new">
          Tạo tin mới
        </Link>
      </div>
      <div className="max-w-xs space-y-1">
        <label htmlFor="status" className="block text-sm font-medium text-slate-700">
          Trạng thái
        </label>
        <select
          id="status"
          className="block w-full rounded-md border border-slate-300 px-3 py-2 text-sm"
          value={status}
          onChange={(e) => setStatus(e.target.value)}
        >
          <option value="">Tất cả</option>
          <option value="JOB_STATUS_DRAFT">Nháp</option>
          <option value="JOB_STATUS_OPEN">Đang mở</option>
          <option value="JOB_STATUS_CLOSED">Đã đóng</option>
        </select>
      </div>
      {query.isPending ? (
        <Spinner />
      ) : query.isError ? (
        <ErrorState
          message={errorMessage(query.error)}
          requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
          onRetry={() => void query.refetch()}
        />
      ) : jobs.length === 0 ? (
        <EmptyState message="Chưa có tin tuyển dụng nào." />
      ) : (
        <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
          {jobs.map((j) => (
            <li key={j.id} className="flex items-center justify-between gap-3 p-4">
              <div>
                <Link className="font-medium text-indigo-700 underline" to={`/recruiter/jobs/${j.id}`}>
                  {j.title}
                </Link>
                {j.location && <p className="text-sm text-slate-600">{j.location}</p>}
              </div>
              {j.status && <JobStatusBadge status={j.status} />}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
