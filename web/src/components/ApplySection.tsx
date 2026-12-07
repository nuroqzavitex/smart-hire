import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useRef, useState } from 'react'
import { Link, useLocation } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { useAuth } from '@/auth/AuthProvider'
import { Button } from '@/components/ui/Button'
import { ErrorState } from '@/components/ui/ErrorState'
import { Modal } from '@/components/ui/Modal'
import { newIdempotencyKey } from '@/lib/idempotency'

type Job = components['schemas']['v1Job']

export function ApplySection({ job }: { job: Job }) {
  const { user, status } = useAuth()
  const location = useLocation()
  if (status === 'loading') return null
  if (!user) {
    const next = encodeURIComponent(location.pathname + location.search)
    return (
      <Link className="inline-block text-indigo-700 underline" to={`/login?next=${next}`}>
        Đăng nhập để ứng tuyển
      </Link>
    )
  }
  if (user.role !== 'candidate') return null
  return <CandidateApply jobId={job.id ?? ''} />
}

function CandidateApply({ jobId }: { jobId: string }) {
  const [open, setOpen] = useState(false)
  const [done, setDone] = useState(false)
  const cvsQuery = useQuery({
    queryKey: ['cvs'],
    queryFn: async () => unwrap(await api.GET('/v1/cvs', {})),
  })
  if (done) return <p role="status" className="text-sm text-green-700">Đã gửi đơn ứng tuyển. Bạn có thể theo dõi tại <Link className="underline" to="/me/applications">Đơn ứng tuyển</Link>.</p>
  if (cvsQuery.isPending) return null
  if (cvsQuery.isError) return <ErrorState message={errorMessage(cvsQuery.error)} onRetry={() => void cvsQuery.refetch()} />
  const parsed = (cvsQuery.data.cvs ?? []).filter((c) => c.status === 'CV_STATUS_PARSED')
  if (parsed.length === 0) {
    return (
      <p className="text-sm text-slate-700">
        Bạn cần tải lên và phân tích CV trước khi ứng tuyển.{' '}
        <Link className="text-indigo-700 underline" to="/me/cvs">Tải CV lên</Link>
      </p>
    )
  }
  return (
    <>
      <Button onClick={() => setOpen(true)}>Ứng tuyển</Button>
      {open && (
        <ApplyDialog
          jobId={jobId}
          cvs={parsed}
          onClose={() => setOpen(false)}
          onDone={() => {
            setOpen(false)
            setDone(true)
          }}
        />
      )}
    </>
  )
}

function ApplyDialog({
  jobId,
  cvs,
  onClose,
  onDone,
}: {
  jobId: string
  cvs: components['schemas']['v1CV'][]
  onClose: () => void
  onDone: () => void
}) {
  const queryClient = useQueryClient()
  // One key per dialog session and CV: a retry after a network error cannot create a duplicate.
  const key = useRef(newIdempotencyKey())
  const [cvId, setCvId] = useState(cvs[0]?.id ?? '')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<unknown>(null)

  async function submit() {
    setBusy(true)
    setError(null)
    try {
      unwrap(
        await api.POST('/v1/applications', {
          body: { job_id: jobId, cv_id: cvId },
          headers: { 'Idempotency-Key': key.current },
        }),
      )
      await queryClient.invalidateQueries({ queryKey: ['applications'] })
      onDone()
    } catch (e) {
      setError(e)
      setBusy(false)
    }
  }

  return (
    <Modal title="Ứng tuyển" onClose={onClose}>
      <div className="space-y-4">
        <div className="space-y-1">
          <label htmlFor="apply-cv" className="block text-sm font-medium text-slate-700">Chọn CV</label>
          <select
            id="apply-cv"
            value={cvId}
            onChange={(e) => {
              // A different CV is a different request: it needs its own key.
              key.current = newIdempotencyKey()
              setCvId(e.target.value)
            }}
            className="block w-full rounded-md border border-slate-300 px-3 py-2 text-sm"
          >
            {cvs.map((c) => (
              <option key={c.id} value={c.id}>{c.file_name}</option>
            ))}
          </select>
        </div>
        {error !== null && (
          <ErrorState
            message={errorMessage(error, { ALREADY_EXISTS: 'Bạn đã ứng tuyển công việc này' })}
            requestId={error instanceof ApiError ? error.requestId : undefined}
          />
        )}
        <div className="flex justify-end gap-2">
          <Button variant="secondary" onClick={onClose}>Đóng</Button>
          <Button disabled={busy || !cvId} onClick={() => void submit()}>Gửi đơn</Button>
        </div>
      </div>
    </Modal>
  )
}
