import { useState, type KeyboardEvent } from 'react'
import { Badge } from '@/components/ui/Badge'
import { Input } from '@/components/ui/Input'

/** Free-text tag editor: Enter adds a tag, the × button removes it. */
export function TagInput({ label, values, onChange }: { label: string; values: string[]; onChange: (v: string[]) => void }) {
  const [draft, setDraft] = useState('')

  function add() {
    const s = draft.trim()
    if (s && !values.includes(s)) onChange([...values, s])
    setDraft('')
  }
  function onKey(e: KeyboardEvent<HTMLInputElement>) {
    if (e.key === 'Enter') {
      e.preventDefault()
      add()
    }
  }

  return (
    <div className="space-y-2">
      <Input
        label={label}
        value={draft}
        placeholder="Nhập rồi nhấn Enter"
        onChange={(e) => setDraft(e.target.value)}
        onKeyDown={onKey}
      />
      <div className="flex flex-wrap gap-1">
        {values.map((s) => (
          <span key={s} className="inline-flex items-center gap-1">
            <Badge tone="info">{s}</Badge>
            <button
              type="button"
              aria-label={`Xoá ${s}`}
              className="text-xs text-slate-500 hover:text-red-700"
              onClick={() => onChange(values.filter((x) => x !== s))}
            >
              ×
            </button>
          </span>
        ))}
      </div>
    </div>
  )
}
