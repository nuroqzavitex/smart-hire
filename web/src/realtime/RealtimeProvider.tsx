import type { ReactNode } from 'react'
import { useAuth } from '@/auth/AuthProvider'
import { useRealtime } from './useRealtime'

/** Keeps the notification socket open while a user is signed in. */
export function RealtimeProvider({ children }: { children: ReactNode }) {
  const { status, user } = useAuth()
  useRealtime({ enabled: status === 'authenticated', userId: user?.id })
  return <>{children}</>
}
