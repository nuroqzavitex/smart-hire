import type { ReactNode } from 'react'
import { Navigate, useLocation } from 'react-router-dom'
import { Spinner } from '@/components/ui/Spinner'
import { useAuth } from './AuthProvider'
import type { SessionUser } from './session'

export function RequireRole({ roles, children }: { roles: SessionUser['role'][]; children: ReactNode }) {
  const { user, status } = useAuth()
  const loc = useLocation()
  if (status === 'loading') return <Spinner />
  if (!user) return <Navigate to={`/login?next=${encodeURIComponent(loc.pathname + loc.search)}`} replace />
  if (!roles.includes(user.role)) {
    return (
      <p role="alert" className="rounded-lg border border-amber-200 bg-amber-50 p-6 text-sm text-amber-900">
        Bạn không có quyền truy cập trang này
      </p>
    )
  }
  return <>{children}</>
}
