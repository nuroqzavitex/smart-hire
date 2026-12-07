import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { ScoreBadge } from '@/components/ScoreBadge'
import { Badge } from '@/components/ui/Badge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { formatSalaryRange } from '@/lib/format'
import { CV_POLL_MAX_MS, CV_POLL_MS } from './polling'

export function RecommendedJobs({ cvId }: { cvId: string }) {
  const [startedAt] = useState(() => Date.now())
  const query = useQuery({
    queryKey: ['cv-recommended', cvId],
    queryFn: async () => unwrap(await api.GET('/v1/cvs/{id}/recommended-jobs', { params: { path: { id: cvId } } })),
    // Matching finishes some time after the CV is parsed and no realtime event reaches the
    // candidate, so poll while the list is still empty (capped like the parse polling).
    refetchInterval: (q) => {
      if (!q.state.data || q.state.data.jobs?.length) return false
      return Date.now() - startedAt < CV_POLL_MAX_MS ? CV_POLL_MS : false
    },
  })
  if (query.isPending) return <Spinner />
  if (query.isError) {
    return (
      <ErrorState
        message={errorMessage(query.error)}
        requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
        onRetry={() => void query.refetch()}
      />
    )
  }
  const jobs = query.data.jobs ?? []
  if (!jobs.length) return <EmptyState message="Chưa có việc làm phù hợp" />
  return (
    <ul className="space-y-3">
      {jobs.map((j) => (
        <li key={j.job_id} className="space-y-2 rounded-lg border border-slate-200 bg-white p-4">
          <div className="flex items-start justify-between gap-3">
            <div>
              <Link className="font-medium text-indigo-700 underline" to={`/jobs/${j.job_id}`}>
                {j.title}
              </Link>
              <p className="text-xs text-slate-600">
                {j.location} · {formatSalaryRange(j.salary_min, j.salary_max)}
              </p>
            </div>
            {j.score != null && <ScoreBadge score={j.score} />}
          </div>
          {!!j.breakdown?.matched_skills?.length && (
            <div className="flex flex-wrap items-center gap-1 text-xs">
              <span className="text-slate-600">Kỹ năng khớp:</span>
              {j.breakdown.matched_skills.map((s) => (
                <Badge key={s} tone="success">
                  {s}
                </Badge>
              ))}
            </div>
          )}
          {!!j.breakdown?.missing_skills?.length && (
            <div className="flex flex-wrap items-center gap-1 text-xs">
              <span className="text-slate-600">Kỹ năng còn thiếu:</span>
              {j.breakdown.missing_skills.map((s) => (
                <Badge key={s} tone="warning">
                  {s}
                </Badge>
              ))}
            </div>
          )}
        </li>
      ))}
    </ul>
  )
}
