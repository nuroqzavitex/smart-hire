import { Link } from 'react-router-dom'
import type { components } from '@/api/schema'
import { Badge } from '@/components/ui/Badge'
import { Card } from '@/components/ui/Card'
import { formatSalaryRange, JOB_LEVELS } from '@/lib/format'

type Job = components['schemas']['v1Job']

export function JobCard({ job }: { job: Job }) {
  const level = job.level ? JOB_LEVELS[job.level] : undefined
  return (
    <Card>
      <h2 className="text-lg font-semibold">
        <Link className="text-indigo-700 hover:underline" to={`/jobs/${job.id}`}>
          {job.title}
        </Link>
      </h2>
      <p className="mt-1 text-sm text-slate-600">
        {job.location} · {formatSalaryRange(job.salary_min, job.salary_max)}
        {level && ` · ${level}`}
      </p>
      <div className="mt-2 flex flex-wrap gap-1">
        {job.required_skills?.map((s) => <Badge key={s}>{s}</Badge>)}
      </div>
    </Card>
  )
}
