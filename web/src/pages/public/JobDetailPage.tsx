import { useQuery } from '@tanstack/react-query'
import { Link, useParams } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { ApplySection } from '@/components/ApplySection'
import { Badge } from '@/components/ui/Badge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { formatDate, formatSalaryRange, JOB_LEVELS } from '@/lib/format'

export function JobDetailPage() {
  const { id = '' } = useParams()
  const query = useQuery({
    queryKey: ['job', id],
    queryFn: async () => unwrap(await api.GET('/v1/jobs/{id}', { params: { path: { id } } })),
  })

  if (query.isPending) return <Spinner />
  if (query.isError) {
    const err = query.error
    if (err instanceof ApiError && err.status === 404) {
      return (
        <EmptyState
          message="Không tìm thấy việc làm"
          action={<Link className="text-indigo-700 underline" to="/jobs">Về trang việc làm</Link>}
        />
      )
    }
    return (
      <ErrorState
        message={errorMessage(err)}
        requestId={err instanceof ApiError ? err.requestId : undefined}
        onRetry={() => void query.refetch()}
      />
    )
  }
  const job = query.data
  const level = job.level ? JOB_LEVELS[job.level] : undefined
  return (
    <article className="space-y-4">
      <h1 className="text-2xl font-semibold">{job.title}</h1>
      <dl className="flex flex-wrap gap-x-6 gap-y-1 text-sm text-slate-700">
        <div>
          <dt className="sr-only">Địa điểm</dt>
          <dd>{job.location}</dd>
        </div>
        <div>
          <dt className="sr-only">Mức lương</dt>
          <dd>{formatSalaryRange(job.salary_min, job.salary_max)}</dd>
        </div>
        {level && (
          <div>
            <dt className="sr-only">Cấp bậc</dt>
            <dd>{level}</dd>
          </div>
        )}
        {job.published_at && (
          <div>
            <dt className="sr-only">Ngày đăng</dt>
            <dd>{formatDate(job.published_at)}</dd>
          </div>
        )}
      </dl>
      <section>
        <h2 className="mb-1 font-medium">Kỹ năng bắt buộc</h2>
        <div className="flex flex-wrap gap-1">{job.required_skills?.map((s) => <Badge key={s}>{s}</Badge>)}</div>
      </section>
      {!!job.nice_to_have_skills?.length && (
        <section>
          <h2 className="mb-1 font-medium">Kỹ năng nên có</h2>
          <div className="flex flex-wrap gap-1">
            {job.nice_to_have_skills.map((s) => <Badge key={s} tone="info">{s}</Badge>)}
          </div>
        </section>
      )}
      <section>
        <h2 className="mb-1 font-medium">Mô tả công việc</h2>
        <p className="whitespace-pre-wrap text-sm text-slate-800">{job.description}</p>
      </section>
      <ApplySection job={job} />
    </article>
  )
}
