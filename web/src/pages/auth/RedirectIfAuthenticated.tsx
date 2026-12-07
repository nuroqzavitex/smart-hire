import type { ReactNode } from 'react'
import { Navigate, useSearchParams } from 'react-router-dom'
import { useAuth } from '@/auth/AuthProvider'
import { defaultLanding, safeNext } from './redirect'

/** Sends an already signed-in user away from /login and /register. */
export function RedirectIfAuthenticated({ children }: { children: ReactNode }) {
  const { user, status } = useAuth()
  const [params] = useSearchParams()
  if (status === 'authenticated') {
    return <Navigate to={safeNext(params.get('next')) ?? defaultLanding(user)} replace />
  }
  return <>{children}</>
}
