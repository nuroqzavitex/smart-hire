import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { normalizeStatus, StatusBadge } from '@/components/StatusBadge'
import { Button } from '@/components/ui/Button'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Spinner } from '@/components/ui/Spinner'
import { ParsedCvForm } from './ParsedCvForm'
import { ParsedCvReadonly } from './ParsedCvReadonly'
import { RecommendedJobs } from './RecommendedJobs'

export const CV_POLL_MS = 5000
export const CV_POLL_MAX_MS = 2 * 60 * 1000

export function CvDetailPage() {
  const { id = '' } = useParams()
  const qc = useQueryClient()
  const [startedAt, setStartedAt] = useState(() => Date.now())

  const query = useQuery({
    queryKey: ['cv', id],
    queryFn: async () => unwrap(await api.GET('/v1/cvs/{id}', { params: { path: { id } } })),
    // Poll while the CV is still being parsed; realtime (Task 5) only speeds this up.
    refetchInterval: (q) => {
      const status = q.state.data?.status
      if (!status) return false
      const s = normalizeStatus(status)
      if (s === 'PARSED' || s === 'FAILED') return false
      return Date.now() - startedAt < CV_POLL_MAX_MS ? CV_POLL_MS : false
    },
  })

  const reparse = useMutation({
    mutationFn: async () =>
      unwrap(await api.POST('/v1/cvs/{id}:reparse', { params: { path: { id } }, body: {} })),
    onSuccess: (cv) => {
      setStartedAt(Date.now())
      qc.setQueryData(['cv', id], cv)
      void qc.invalidateQueries({ queryKey: ['cvs'] })
    },
  })

  if (query.isPending) return <Spinner />
  if (query.isError) {
    const err = query.error
    if (err instanceof ApiError && err.status === 404) {
      return (
        <EmptyState
          message="Không tìm thấy CV"
          action={<Link className="text-indigo-700 underline" to="/me/cvs">Về danh sách CV</Link>}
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

  const cv = query.data
  const status = normalizeStatus(cv.status ?? '')
  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between gap-3">
        <h1 className="text-2xl font-semibold">{cv.file_name}</h1>
        {cv.status && <StatusBadge status={cv.status} />}
      </div>
      <Link className="text-sm text-indigo-700 underline" to="/me/cvs">
        ← Danh sách CV
      </Link>

      {(status === 'UPLOADING' || status === 'UPLOADED') && (
        <p className="text-sm text-slate-600" role="status">
          CV đang được phân tích, vui lòng chờ trong giây lát…
        </p>
      )}

      {status === 'FAILED' && (
        <div className="space-y-3 rounded-lg border border-red-200 bg-red-50 p-4 text-sm text-red-900">
          <p>Không thể phân tích CV này.</p>
          {reparse.isError && (
            <ErrorState
              message={errorMessage(reparse.error)}
              requestId={reparse.error instanceof ApiError ? reparse.error.requestId : undefined}
            />
          )}
          <Button onClick={() => reparse.mutate()} disabled={reparse.isPending}>
            Phân tích lại
          </Button>
        </div>
      )}

      {status === 'PARSED' && cv.parsed && (
        <>
          <section className="space-y-4">
            <h2 className="text-lg font-medium">Thông tin trích xuất</h2>
            <ParsedCvForm key={cv.version} cvId={id} parsed={cv.parsed} />
            <ParsedCvReadonly parsed={cv.parsed} />
          </section>
          <section className="space-y-3">
            <h2 className="text-lg font-medium">Việc làm phù hợp</h2>
            <RecommendedJobs cvId={id} />
          </section>
        </>
      )}
    </div>
  )
}
