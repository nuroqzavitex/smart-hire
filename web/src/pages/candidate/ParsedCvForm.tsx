import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState, type KeyboardEvent } from 'react'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import type { components } from '@/api/schema'
import { useToast } from '@/components/Toast'
import { Badge } from '@/components/ui/Badge'
import { Button } from '@/components/ui/Button'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'

type Parsed = components['schemas']['v1ParsedCV']

/** Edits full name, title, location, years of experience and skills; other fields pass through unchanged. */
export function ParsedCvForm({ cvId, parsed }: { cvId: string; parsed: Parsed }) {
  const qc = useQueryClient()
  const toast = useToast()
  const [fullName, setFullName] = useState(parsed.full_name ?? '')
  const [title, setTitle] = useState(parsed.current_title ?? '')
  const [location, setLocation] = useState(parsed.location ?? '')
  const [years, setYears] = useState(parsed.years_of_experience != null ? String(parsed.years_of_experience) : '')
  const [skills, setSkills] = useState<string[]>(parsed.skills ?? [])
  const [draft, setDraft] = useState('')

  const save = useMutation({
    mutationFn: async () => {
      const body: Parsed = {
        ...parsed,
        full_name: fullName,
        current_title: title,
        location,
        skills,
        years_of_experience: years === '' ? undefined : Number(years),
      }
      return unwrap(await api.PATCH('/v1/cvs/{id}/parsed', { params: { path: { id: cvId } }, body }))
    },
    onSuccess: async (cv) => {
      qc.setQueryData(['cv', cvId], cv)
      await qc.invalidateQueries({ queryKey: ['cvs'] })
      toast.show('Đã lưu thông tin CV', 'success')
    },
  })

  function addSkill() {
    const s = draft.trim()
    if (s && !skills.includes(s)) setSkills([...skills, s])
    setDraft('')
  }
  function onSkillKey(e: KeyboardEvent<HTMLInputElement>) {
    if (e.key === 'Enter') {
      e.preventDefault()
      addSkill()
    }
  }

  return (
    <form
      className="space-y-4"
      onSubmit={(e) => {
        e.preventDefault()
        save.mutate()
      }}
    >
      <Input label="Họ và tên" value={fullName} onChange={(e) => setFullName(e.target.value)} />
      <Input label="Chức danh hiện tại" value={title} onChange={(e) => setTitle(e.target.value)} />
      <Input label="Địa điểm" value={location} onChange={(e) => setLocation(e.target.value)} />
      <Input
        label="Số năm kinh nghiệm"
        type="number"
        min={0}
        step="0.5"
        value={years}
        onChange={(e) => setYears(e.target.value)}
      />
      <div className="space-y-2">
        <Input
          label="Kỹ năng"
          value={draft}
          placeholder="Nhập kỹ năng rồi nhấn Enter"
          onChange={(e) => setDraft(e.target.value)}
          onKeyDown={onSkillKey}
        />
        <div className="flex flex-wrap gap-1">
          {skills.map((s) => (
            <span key={s} className="inline-flex items-center gap-1">
              <Badge tone="info">{s}</Badge>
              <button
                type="button"
                aria-label={`Xoá kỹ năng ${s}`}
                className="text-xs text-slate-500 hover:text-red-700"
                onClick={() => setSkills(skills.filter((x) => x !== s))}
              >
                ×
              </button>
            </span>
          ))}
        </div>
      </div>
      {save.isError && (
        <ErrorState
          message={errorMessage(save.error)}
          requestId={save.error instanceof ApiError ? save.error.requestId : undefined}
        />
      )}
      <Button type="submit" disabled={save.isPending}>
        Lưu thay đổi
      </Button>
    </form>
  )
}
