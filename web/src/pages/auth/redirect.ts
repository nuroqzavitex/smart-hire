import type { SessionUser } from '@/auth/session'

/** Only same-origin absolute paths ("/x"); rejects "//host", "/\host" and full URLs (open redirect). */
export function safeNext(next: string | null): string | null {
  if (!next || !next.startsWith('/') || next.startsWith('//') || next.startsWith('/\\')) return null
  return next
}

export function defaultLanding(user: SessionUser | null): string {
  return user?.role === 'recruiter' ? '/recruiter/jobs' : '/me/cvs'
}
