import { createContext, useCallback, useContext, useMemo, useRef, useState, type ReactNode } from 'react'

type Kind = 'info' | 'success' | 'error'
type ToastItem = { id: number; msg: string; kind: Kind }
type ToastApi = { show(msg: string, kind?: Kind): void }

const ToastContext = createContext<ToastApi | null>(null)

const kindStyle: Record<Kind, string> = {
  info: 'bg-slate-800 text-white',
  success: 'bg-green-700 text-white',
  error: 'bg-red-700 text-white',
}

export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastItem[]>([])
  const nextId = useRef(1)

  const show = useCallback((msg: string, kind: Kind = 'info') => {
    const id = nextId.current++
    setItems((l) => [...l, { id, msg, kind }])
    setTimeout(() => setItems((l) => l.filter((t) => t.id !== id)), 4000)
  }, [])
  const api = useMemo(() => ({ show }), [show])

  return (
    <ToastContext.Provider value={api}>
      {children}
      <div className="fixed right-4 bottom-4 z-50 flex flex-col gap-2" aria-live="polite">
        {items.map((t) => (
          <div key={t.id} role="status" className={`rounded-md px-4 py-2 text-sm shadow ${kindStyle[t.kind]}`}>
            {t.msg}
          </div>
        ))}
      </div>
    </ToastContext.Provider>
  )
}

export function useToast(): ToastApi {
  const ctx = useContext(ToastContext)
  if (!ctx) throw new Error('useToast must be used inside ToastProvider')
  return ctx
}
