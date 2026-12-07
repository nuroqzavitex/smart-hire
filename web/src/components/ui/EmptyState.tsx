import type { ReactNode } from 'react'

export function EmptyState({ message, action }: { message: string; action?: ReactNode }) {
  return (
    <div className="space-y-3 rounded-lg border border-dashed border-slate-300 p-8 text-center text-sm text-slate-600">
      <p>{message}</p>
      {action}
    </div>
  )
}
