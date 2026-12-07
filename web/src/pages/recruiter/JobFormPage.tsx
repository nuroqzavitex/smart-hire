import { useState, type FormEvent } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate, useParams } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { JobStatusBadge } from '@/components/JobStatusBadge'
import { TagInput } from '@/components/TagInput'
import { useToast } from '@/components/Toast'
import { Button } from '@/components/ui/Button'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'
import { Spinner } from '@/components/ui/Spinner'
import { JOB_LEVELS } from '@/lib/format'

type Job = components['schemas']['v1Job']
type Level = components['schemas']['v1JobLevel']
type Errors = Partial<Record<'title' | 'description' | 'location', string>>

function toNumber(s: string): number | undefined {
  return s.trim() === '' ? undefined : Number(s)
}

export function JobFormPage() {
  const { id } = useParams()
  const job = useQuery({
    queryKey: ['job', id],
    enabled: !!id,
    queryFn: async () => unwrap(await api.GET('/v1/jobs/{id}', { params: { path: { id: id! } } })),
  })
  if (id && job.isPending) return <Spinner />
  if (id && job.isError) {
    return (
      <ErrorState
        message={errorMessage(job.error)}
        requestId={job.error instanceof ApiError ? job.error.requestId : undefined}
        onRetry={() => void job.refetch()}
      />
    )
  }
  // The form seeds its state from the loaded job once; later cache updates only refresh the status.
  return <JobForm key={id ?? 'new'} id={id} job={job.data} />
}

function JobForm({ id, job }: { id?: string; job?: Job }) {
  const navigate = useNavigate()
  const qc = useQueryClient()
  const toast = useToast()
  const [title, setTitle] = useState(job?.title ?? '')
  const [description, setDescription] = useState(job?.description ?? '')
  const [location, setLocation] = useState(job?.location ?? '')
  const [level, setLevel] = useState<Level>(
    job?.level && job.level !== 'JOB_LEVEL_UNSPECIFIED' ? job.level : 'JOB_LEVEL_JUNIOR',
  )
  const [salaryMin, setSalaryMin] = useState(job?.salary_min != null ? String(job.salary_min) : '')
  const [salaryMax, setSalaryMax] = useState(job?.salary_max != null ? String(job.salary_max) : '')
  const [required, setRequired] = useState<string[]>(job?.required_skills ?? [])
  const [nice, setNice] = useState<string[]>(job?.nice_to_have_skills ?? [])
  const [errors, setErrors] = useState<Errors>({})

  function saved(j: Job) {
    qc.setQueryData(['job', j.id], j)
    void qc.invalidateQueries({ queryKey: ['my-jobs'] })
  }

  const save = useMutation({
    mutationFn: async () => {
      const common = {
        title: title.trim(),
        description: description.trim(),
        location: location.trim(),
        level,
        salary_min: toNumber(salaryMin),
        salary_max: toNumber(salaryMax),
      }
      if (id) {
        return unwrap(
          await api.PATCH('/v1/jobs/{id}', {
            params: { path: { id } },
            body: { ...common, required_skills: { values: required }, nice_to_have_skills: { values: nice } },
          }),
        )
      }
      return unwrap(await api.POST('/v1/jobs', { body: { ...common, required_skills: required, nice_to_have_skills: nice } }))
    },
    onSuccess: (j) => {
      saved(j)
      if (id) toast.show('Đã lưu tin tuyển dụng', 'success')
      else void navigate(`/recruiter/jobs/${j.id}`)
    },
  })

  const transition = useMutation({
    mutationFn: async (action: 'publish' | 'close') =>
      action === 'publish'
        ? unwrap(await api.POST('/v1/jobs/{id}:publish', { params: { path: { id: id! } }, body: {} }))
        : unwrap(await api.POST('/v1/jobs/{id}:close', { params: { path: { id: id! } }, body: {} })),
    onSuccess: (j, action) => {
      saved(j)
      toast.show(action === 'publish' ? 'Đã đăng tin' : 'Đã đóng tin', 'success')
    },
    onError: (err) => toast.show(errorMessage(err), 'error'),
  })

  function onSubmit(e: FormEvent) {
    e.preventDefault()
    const next: Errors = {}
    if (!title.trim()) next.title = 'Vui lòng nhập tiêu đề'
    else if (title.trim().length < 5) next.title = 'Tiêu đề cần ít nhất 5 ký tự'
    if (!description.trim()) next.description = 'Vui lòng nhập mô tả'
    else if (description.trim().length < 20) next.description = 'Mô tả cần ít nhất 20 ký tự'
    if (!location.trim()) next.location = 'Vui lòng nhập địa điểm'
    setErrors(next)
    if (Object.keys(next).length === 0) save.mutate()
  }

  const status = job?.status

  return (
    <div className="max-w-2xl space-y-4">
      <div className="flex items-center gap-3">
        <h1 className="text-2xl font-semibold">{id ? 'Sửa tin tuyển dụng' : 'Tạo tin tuyển dụng'}</h1>
        {status && <JobStatusBadge status={status} />}
      </div>
      <form className="space-y-4" onSubmit={onSubmit} noValidate>
        <Input label="Tiêu đề" value={title} error={errors.title} onChange={(e) => setTitle(e.target.value)} />
        <div className="space-y-1">
          <label htmlFor="description" className="block text-sm font-medium text-slate-700">
            Mô tả
          </label>
          <textarea
            id="description"
            rows={6}
            aria-invalid={errors.description ? true : undefined}
            className="block w-full rounded-md border border-slate-300 px-3 py-2 text-sm"
            value={description}
            onChange={(e) => setDescription(e.target.value)}
          />
          {errors.description && <p className="text-sm text-red-600">{errors.description}</p>}
        </div>
        <Input label="Địa điểm" value={location} error={errors.location} onChange={(e) => setLocation(e.target.value)} />
        <div className="space-y-1">
          <label htmlFor="level" className="block text-sm font-medium text-slate-700">
            Cấp bậc
          </label>
          <select
            id="level"
            className="block w-full rounded-md border border-slate-300 px-3 py-2 text-sm"
            value={level}
            onChange={(e) => setLevel(e.target.value as Level)}
          >
            {Object.entries(JOB_LEVELS).map(([v, label]) => (
              <option key={v} value={v}>
                {label}
              </option>
            ))}
          </select>
        </div>
        <div className="grid gap-3 sm:grid-cols-2">
          <Input label="Lương tối thiểu (₫)" type="number" min={0} value={salaryMin} onChange={(e) => setSalaryMin(e.target.value)} />
          <Input label="Lương tối đa (₫)" type="number" min={0} value={salaryMax} onChange={(e) => setSalaryMax(e.target.value)} />
        </div>
        <TagInput label="Kỹ năng bắt buộc" values={required} onChange={setRequired} />
        <TagInput label="Kỹ năng nên có" values={nice} onChange={setNice} />
        {save.isError && (
          <ErrorState
            message={errorMessage(save.error)}
            requestId={save.error instanceof ApiError ? save.error.requestId : undefined}
          />
        )}
        <div className="flex flex-wrap gap-2">
          <Button type="submit" disabled={save.isPending}>
            {id ? 'Lưu thay đổi' : 'Tạo tin'}
          </Button>
          {id && status === 'JOB_STATUS_DRAFT' && (
            <Button variant="secondary" disabled={transition.isPending} onClick={() => transition.mutate('publish')}>
              Đăng tin
            </Button>
          )}
          {id && status === 'JOB_STATUS_OPEN' && (
            <Button variant="danger" disabled={transition.isPending} onClick={() => transition.mutate('close')}>
              Đóng tin
            </Button>
          )}
        </div>
      </form>
    </div>
  )
}
