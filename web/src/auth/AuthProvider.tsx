import { useQueryClient } from '@tanstack/react-query'
import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { api, setOnAuthLost } from '@/api/client'
import { unwrap } from '@/api/errors'
import { currentUser, onSessionChange, refreshAccessToken, setAccessToken, type SessionUser } from './session'

type Status = 'loading' | 'guest' | 'authenticated'

type AuthContextValue = {
  user: SessionUser | null
  status: Status
  login(email: string, password: string): Promise<void>
  register(email: string, password: string, role: 'candidate' | 'recruiter'): Promise<void>
  logout(): Promise<void>
}

const AuthContext = createContext<AuthContextValue | null>(null)

export function AuthProvider({ children }: { children: ReactNode }) {
  const [user, setUser] = useState<SessionUser | null>(null)
  const [status, setStatus] = useState<Status>('loading')
  const queryClient = useQueryClient()

  useEffect(() => {
    let lastId: string | null = null
    const sync = () => {
      const u = currentUser()
      setUser(u)
      // Never leave a previous user's cached data visible to the next session.
      // Only when a session was lost or the user changed (A to B): the first guest sync at startup
      // must not wipe public queries that are already in flight.
      if (lastId !== null && u?.id !== lastId) queryClient.clear()
      lastId = u?.id ?? null
      setStatus(u ? 'authenticated' : 'guest')
    }
    const off = onSessionChange(sync)
    setOnAuthLost(sync)
    void refreshAccessToken().then(sync)
    return () => {
      off()
      setOnAuthLost(() => {})
    }
  }, [queryClient])

  const login = useCallback(async (email: string, password: string) => {
    const res = unwrap(await api.POST('/v1/auth/login', { body: { email, password } }))
    setAccessToken(res.access_token)
  }, [])

  const register = useCallback(
    async (email: string, password: string, role: 'candidate' | 'recruiter') => {
      unwrap(
        await api.POST('/v1/auth/register', {
          body: { email, password, role: role === 'candidate' ? 'ROLE_CANDIDATE' : 'ROLE_RECRUITER' },
        }),
      )
      await login(email, password)
    },
    [login],
  )

  const logout = useCallback(async () => {
    try {
      await api.POST('/v1/auth/logout')
    } finally {
      setAccessToken(null)
    }
  }, [])

  const value = useMemo(
    () => ({ user, status, login, register, logout }),
    [user, status, login, register, logout],
  )
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext)
  if (!ctx) throw new Error('useAuth must be used inside AuthProvider')
  return ctx
}
