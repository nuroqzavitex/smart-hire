import { useState, type FormEvent } from 'react'
import { useInfiniteQuery } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, unwrap } from '@/api/errors'
import { TagInput } from '@/components/TagInput'
import { JobCard } from '@/components/JobCard'
import { Button } from '@/components/ui/Button'
import { EmptyState } from '@/components/ui/EmptyState'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'
import { Spinner } from '@/components/ui/Spinner'
import { errorMessage } from '@/api/errors'
import { JOB_LEVELS } from '@/lib/format'
import type { components } from '@/api/schema'

type Level = components['schemas']['v1JobLevel']

export function JobsPage() {
  const [params, setParams] = useSearchParams()
  const filters = {
    q: params.get('q') ?? '',
    location: params.get('location') ?? '',
    level: params.get('level') ?? '',
    skills: params.getAll('skills'),
  }
  const [draft, setDraft] = useState(filters)

  const query = useInfiniteQuery({
    queryKey: ['jobs', filters],
    initialPageParam: '',
    queryFn: async ({ pageParam }) =>
      unwrap(
        await api.GET('/v1/jobs', {
          params: {
            query: {
              q: filters.q || undefined,
              location: filters.location || undefined,
              level: (filters.level || undefined) as Level | undefined,
              skills: filters.skills.length > 0 ? filters.skills : undefined,
              page_token: pageParam || undefined,
            },
          },
        }),
      ),
    getNextPageParam: (last) => last.next_page_token || undefined,
  })

  const onSubmit = (e: FormEvent) => {
    e.preventDefault()
    const next = new URLSearchParams()
    if (draft.q) next.set('q', draft.q)
    if (draft.location) next.set('location', draft.location)
    if (draft.level) next.set('level', draft.level)
    for (const sk of draft.skills) next.append('skills', sk)
    setParams(next)
  }

  const jobs = query.data?.pages.flatMap((p) => p.jobs ?? []) ?? []
  const degraded = query.data?.pages.some((p) => p.degraded)

  return (
    <div className="space-y-4">
      <h1 className="text-2xl font-semibold">Việc làm</h1>
      <form onSubmit={onSubmit} className="grid gap-3 sm:grid-cols-4 sm:items-end">
        <Input label="Từ khoá" value={draft.q} onChange={(e) => setDraft({ ...draft, q: e.target.value })} />
        <Input label="Địa điểm" value={draft.location} onChange={(e) => setDraft({ ...draft, location: e.target.value })} />
        <div className="space-y-1">
          <label htmlFor="level" className="block text-sm font-medium text-slate-700">
            Cấp bậc
          </label>
          <select
            id="level"
            className="block w-full rounded-md border border-slate-300 px-3 py-2 text-sm"
            value={draft.level}
            onChange={(e) => setDraft({ ...draft, level: e.target.value })}
          >
            <option value="">Tất cả</option>
            {Object.entries(JOB_LEVELS).map(([v, label]) => (
              <option key={v} value={v}>
                {label}
              </option>
            ))}
          </select>
        </div>
        <div className="sm:col-span-3">
          <TagInput label="Kỹ năng" values={draft.skills} onChange={(skills) => setDraft({ ...draft, skills })} />
        </div>
        <Button type="submit">Tìm kiếm</Button>
      </form>
      {degraded && (
        <p role="status" className="rounded-md bg-amber-50 p-3 text-sm text-amber-800">
          Tìm kiếm đang chạy ở chế độ dự phòng, kết quả có thể kém chính xác hơn.
        </p>
      )}
      {query.isPending && <Spinner />}
      {query.isError && (
        <ErrorState
          message={errorMessage(query.error)}
          requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
          onRetry={() => void query.refetch()}
        />
      )}
      {query.isSuccess && jobs.length === 0 && <EmptyState message="Không tìm thấy việc làm phù hợp" />}
      <div className="space-y-3">
        {jobs.map((j) => (
          <JobCard key={j.id} job={j} />
        ))}
      </div>
      {query.hasNextPage && (
        <Button variant="secondary" disabled={query.isFetchingNextPage} onClick={() => void query.fetchNextPage()}>
          Xem thêm
        </Button>
      )}
    </div>
  )
}
