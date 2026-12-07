import { useState, type FormEvent } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { ApiError, errorMessage } from '@/api/errors'
import { useAuth } from '@/auth/AuthProvider'
import { currentUser } from '@/auth/session'
import { Button } from '@/components/ui/Button'
import { Card } from '@/components/ui/Card'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'
import { defaultLanding } from './redirect'

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/

export function RegisterPage() {
  const { register } = useAuth()
  const navigate = useNavigate()
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [role, setRole] = useState<'candidate' | 'recruiter'>('candidate')
  const [errors, setErrors] = useState<{ email?: string; password?: string }>({})
  const [apiError, setApiError] = useState<unknown>(null)
  const [busy, setBusy] = useState(false)

  async function onSubmit(e: FormEvent) {
    e.preventDefault()
    setApiError(null)
    const next: typeof errors = {}
    if (!EMAIL_RE.test(email)) next.email = 'Email không hợp lệ'
    if (password.length < 8) next.password = 'Mật khẩu phải có ít nhất 8 ký tự'
    else if (password.length > 128) next.password = 'Mật khẩu tối đa 128 ký tự'
    setErrors(next)
    if (next.email || next.password) return

    setBusy(true)
    try {
      await register(email, password, role)
      navigate(defaultLanding(currentUser()), { replace: true })
    } catch (err) {
      setApiError(err)
    } finally {
      setBusy(false)
    }
  }

  return (
    <Card className="mx-auto max-w-md">
      <h1 className="mb-4 text-xl font-semibold">Đăng ký</h1>
      <form onSubmit={onSubmit} className="space-y-4" noValidate>
        <Input
          label="Email"
          type="email"
          autoComplete="email"
          value={email}
          error={errors.email}
          onChange={(e) => setEmail(e.target.value)}
        />
        <Input
          label="Mật khẩu"
          type="password"
          autoComplete="new-password"
          value={password}
          error={errors.password}
          onChange={(e) => setPassword(e.target.value)}
        />
        <fieldset className="space-y-1">
          <legend className="text-sm font-medium text-slate-700">Bạn là</legend>
          <label className="mr-4 inline-flex items-center gap-2 text-sm">
            <input type="radio" name="role" checked={role === 'candidate'} onChange={() => setRole('candidate')} />
            Ứng viên
          </label>
          <label className="inline-flex items-center gap-2 text-sm">
            <input type="radio" name="role" checked={role === 'recruiter'} onChange={() => setRole('recruiter')} />
            Nhà tuyển dụng
          </label>
        </fieldset>
        {apiError !== null && (
          <ErrorState
            message={errorMessage(apiError, {
              ALREADY_EXISTS: 'Email đã được sử dụng',
              CONFLICT: 'Email đã được sử dụng',
            })}
            requestId={apiError instanceof ApiError ? apiError.requestId : undefined}
          />
        )}
        <Button type="submit" disabled={busy} className="w-full">
          Đăng ký
        </Button>
      </form>
      <p className="mt-4 text-sm text-slate-600">
        Đã có tài khoản?{' '}
        <Link to="/login" className="text-indigo-700 underline">
          Đăng nhập
        </Link>
      </p>
    </Card>
  )
}
