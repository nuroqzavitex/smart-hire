import { useQueries, useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { ScoreBadge } from '@/components/ScoreBadge'
import { StatusBadge } from '@/components/StatusBadge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { formatDate } from '@/lib/format'
import { CV_POLL_MAX_MS, CV_POLL_MS } from './polling'

type Application = components['schemas']['v1Application']

const SCORING = new Set(['APPLICATION_STATUS_PENDING', 'APPLICATION_STATUS_SCREENING'])

function note(a: Application): string | null {
  if (a.status === 'APPLICATION_STATUS_NEEDS_MANUAL_REVIEW') {
    return 'Đơn đã được ghi nhận, nhà tuyển dụng sẽ xem trực tiếp'
  }
  if (a.reason === 'quota_exceeded') return 'Bạn đã hết lượt ứng tuyển hôm nay'
  if (a.reason === 'job_closed') return 'Tin tuyển dụng đã đóng'
  return null
}

export function ApplicationsPage() {
  const [startedAt] = useState(() => Date.now())
  const query = useQuery({
    queryKey: ['applications', {}],
    queryFn: async () => unwrap(await api.GET('/v1/applications', {})),
    // Scoring is a system transition that sends the candidate no notification: poll until it ends.
    refetchInterval: (q) => {
      const scoring = q.state.data?.applications?.some((a) => SCORING.has(a.status ?? ''))
      if (!scoring) return false
      return Date.now() - startedAt < CV_POLL_MAX_MS ? CV_POLL_MS : false
    },
  })
  const apps = query.data?.applications ?? []
  const jobIds = [...new Set(apps.map((a) => a.job_id ?? '').filter(Boolean))]
  const jobs = useQueries({
    queries: jobIds.map((id) => ({
      queryKey: ['job', id],
      queryFn: async () => unwrap(await api.GET('/v1/jobs/{id}', { params: { path: { id } } })),
    })),
  })
  const jobById = new Map(jobIds.map((id, i) => [id, jobs[i]]))

  return (
    <div className="space-y-6">
      <h1 className="text-2xl font-semibold">Đơn ứng tuyển</h1>
      {query.isPending ? (
        <Spinner />
      ) : query.isError ? (
        <ErrorState
          message={errorMessage(query.error)}
          requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
          onRetry={() => void query.refetch()}
        />
      ) : apps.length === 0 ? (
        <EmptyState message="Bạn chưa ứng tuyển công việc nào." />
      ) : (
        <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
          {apps.map((a) => {
            const job = jobById.get(a.job_id ?? '')
            const hint = note(a)
            return (
              <li key={a.id} className="flex items-start justify-between gap-3 p-4">
                <div className="space-y-1">
                  {job?.data ? (
                    <Link className="font-medium text-indigo-700 underline" to={`/jobs/${a.job_id}`}>
                      {job.data.title}
                    </Link>
                  ) : job?.isError ? (
                    <span className="font-medium text-slate-500">Tin đã bị gỡ</span>
                  ) : (
                    <span className="text-slate-400">…</span>
                  )}
                  {a.created_at && <p className="text-xs text-slate-500">{formatDate(a.created_at)}</p>}
                  {hint && <p className="text-sm text-slate-700">{hint}</p>}
                </div>
                <div className="flex items-center gap-2">
                  {a.score !== undefined && <ScoreBadge score={a.score} />}
                  {a.status && <StatusBadge status={a.status} />}
                </div>
              </li>
            )
          })}
        </ul>
      )}
    </div>
  )
}
