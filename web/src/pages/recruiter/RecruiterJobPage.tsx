import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useParams } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { JobStatusBadge } from '@/components/JobStatusBadge'
import { ScoreBadge } from '@/components/ScoreBadge'
import { StatusBadge } from '@/components/StatusBadge'
import { useToast } from '@/components/Toast'
import { Badge } from '@/components/ui/Badge'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { nextStatuses } from '@/lib/transitions'
import { CV_POLL_MAX_MS, CV_POLL_MS } from '@/pages/candidate/polling'

type AppStatus = components['schemas']['v1ApplicationStatus']

const SCORING = new Set(['APPLICATION_STATUS_PENDING', 'APPLICATION_STATUS_SCREENING'])

const short = (id?: string) => (id ?? '').slice(0, 8)

function Candidates({ jobId }: { jobId: string }) {
  const query = useQuery({
    queryKey: ['job-candidates', jobId],
    queryFn: async () => unwrap(await api.GET('/v1/jobs/{id}/candidates', { params: { path: { id: jobId } } })),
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
  const list = [...(query.data.candidates ?? [])].sort((a, b) => (b.score ?? 0) - (a.score ?? 0))
  if (list.length === 0) return <EmptyState message="Chưa có ứng viên phù hợp." />
  return (
    <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
      {list.map((c, i) => (
        <li key={c.candidate_id ?? i} className="space-y-2 p-4">
          <div className="flex items-center gap-3">
            <span className="text-sm text-slate-500">#{i + 1}</span>
            <span className="font-mono text-sm">{short(c.candidate_id)}</span>
            {c.score !== undefined && <ScoreBadge score={c.score} />}
          </div>
          <div className="flex flex-wrap items-center gap-1 text-sm">
            {c.breakdown?.matched_skills?.map((s) => (
              <Badge key={`m-${s}`} tone="success">
                {s}
              </Badge>
            ))}
            {c.breakdown?.missing_skills?.map((s) => (
              <Badge key={`x-${s}`} tone="danger">
                {s}
              </Badge>
            ))}
          </div>
        </li>
      ))}
    </ul>
  )
}

function Applications({ jobId }: { jobId: string }) {
  const qc = useQueryClient()
  const toast = useToast()
  const key = ['applications', { jobId }]
  const [startedAt] = useState(() => Date.now())
  const query = useQuery({
    queryKey: key,
    queryFn: async () => unwrap(await api.GET('/v1/applications', { params: { query: { job_id: jobId } } })),
    // Scoring is a system transition with no realtime event for the recruiter: poll until it ends.
    refetchInterval: (q) => {
      const scoring = q.state.data?.applications?.some((a) => SCORING.has(a.status ?? ''))
      if (!scoring) return false
      return Date.now() - startedAt < CV_POLL_MAX_MS ? CV_POLL_MS : false
    },
  })
  const change = useMutation({
    mutationFn: async (v: { id: string; status: AppStatus }) =>
      unwrap(await api.PATCH('/v1/applications/{id}/status', { params: { path: { id: v.id } }, body: { status: v.status } })),
    onSuccess: () => toast.show('Đã cập nhật trạng thái', 'success'),
    onError: (err) => toast.show(errorMessage(err), 'error'),
    // Success or failure (e.g. a version conflict), reload the truth from the server.
    onSettled: () => qc.invalidateQueries({ queryKey: ['applications'] }),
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
  const apps = query.data.applications ?? []
  if (apps.length === 0) return <EmptyState message="Chưa có đơn ứng tuyển." />
  return (
    <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
      {apps.map((a) => {
        const next = a.status ? nextStatuses(a.status) : []
        const cid = short(a.candidate_id)
        return (
          <li key={a.id} className="flex flex-wrap items-center justify-between gap-3 p-4">
            <div className="flex items-center gap-3">
              <span className="font-mono text-sm">{cid}</span>
              {a.score !== undefined && <ScoreBadge score={a.score} />}
              {a.status && <StatusBadge status={a.status} />}
            </div>
            {next.length > 0 && a.id && (
              <select
                aria-label={`Chuyển trạng thái đơn ${cid}`}
                className="rounded-md border border-slate-300 px-3 py-2 text-sm"
                value=""
                disabled={change.isPending}
                onChange={(e) => change.mutate({ id: a.id!, status: e.target.value as AppStatus })}
              >
                <option value="">Chuyển trạng thái…</option>
                {next.map((s) => (
                  <option key={s} value={`APPLICATION_STATUS_${s}`}>
                    {statusLabel(s)}
                  </option>
                ))}
              </select>
            )}
          </li>
        )
      })}
    </ul>
  )
}

const LABELS: Record<string, string> = { INTERVIEW: 'Phỏng vấn', OFFERED: 'Đề nghị', HIRED: 'Đã tuyển', REJECTED: 'Từ chối' }
const statusLabel = (s: string) => LABELS[s] ?? s

export function RecruiterJobPage() {
  const { id = '' } = useParams()
  const [tab, setTab] = useState<'candidates' | 'applications'>('candidates')
  const job = useQuery({
    queryKey: ['job', id],
    queryFn: async () => unwrap(await api.GET('/v1/jobs/{id}', { params: { path: { id } } })),
  })

  if (job.isPending) return <Spinner />
  if (job.isError) {
    return (
      <ErrorState
        message={errorMessage(job.error)}
        requestId={job.error instanceof ApiError ? job.error.requestId : undefined}
        onRetry={() => void job.refetch()}
      />
    )
  }
  const tabs = [
    ['candidates', 'Ứng viên phù hợp'],
    ['applications', 'Đơn ứng tuyển'],
  ] as const

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <h1 className="text-2xl font-semibold">{job.data.title}</h1>
          {job.data.status && <JobStatusBadge status={job.data.status} />}
        </div>
        <Link className="text-sm text-indigo-700 underline" to={`/recruiter/jobs/${id}/edit`}>
          Sửa tin
        </Link>
      </div>
      <div role="tablist" className="flex gap-2 border-b border-slate-200">
        {tabs.map(([k, label]) => (
          <button
            key={k}
            role="tab"
            type="button"
            aria-selected={tab === k}
            className={`px-3 py-2 text-sm font-medium ${tab === k ? 'border-b-2 border-indigo-600 text-indigo-700' : 'text-slate-600'}`}
            onClick={() => setTab(k)}
          >
            {label}
          </button>
        ))}
      </div>
      <div role="tabpanel">{tab === 'candidates' ? <Candidates jobId={id} /> : <Applications jobId={id} />}</div>
    </div>
  )
}
