import { useState, type FormEvent } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { ApiError, errorMessage } from '@/api/errors'
import { useAuth } from '@/auth/AuthProvider'
import { currentUser } from '@/auth/session'
import { Button } from '@/components/ui/Button'
import { Card } from '@/components/ui/Card'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'
import { defaultLanding, safeNext } from './redirect'

export function LoginPage() {
  const { login } = useAuth()
  const navigate = useNavigate()
  const [params] = useSearchParams()
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [error, setError] = useState<unknown>(null)
  const [busy, setBusy] = useState(false)

  async function onSubmit(e: FormEvent) {
    e.preventDefault()
    setError(null)
    setBusy(true)
    try {
      await login(email, password)
      navigate(safeNext(params.get('next')) ?? defaultLanding(currentUser()), { replace: true })
    } catch (err) {
      setError(err)
    } finally {
      setBusy(false)
    }
  }

  return (
    <Card className="mx-auto max-w-md">
      <h1 className="mb-4 text-xl font-semibold">Đăng nhập</h1>
      <form onSubmit={onSubmit} className="space-y-4" noValidate>
        <Input label="Email" type="email" autoComplete="email" value={email} onChange={(e) => setEmail(e.target.value)} />
        <Input
          label="Mật khẩu"
          type="password"
          autoComplete="current-password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
        />
        {error !== null && (
          <ErrorState
            message={errorMessage(error, { UNAUTHENTICATED: 'Email hoặc mật khẩu không đúng' })}
            requestId={error instanceof ApiError ? error.requestId : undefined}
          />
        )}
        <Button type="submit" disabled={busy} className="w-full">
          Đăng nhập
        </Button>
      </form>
      <p className="mt-4 text-sm text-slate-600">
        Chưa có tài khoản?{' '}
        <Link to="/register" className="text-indigo-700 underline">
          Đăng ký
        </Link>
      </p>
    </Card>
  )
}
