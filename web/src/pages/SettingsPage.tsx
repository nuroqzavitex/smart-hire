import { useMutation, useQuery } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { useAuth } from '@/auth/AuthProvider'
import { useToast } from '@/components/Toast'
import { Button } from '@/components/ui/Button'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/Input'
import { Modal } from '@/components/ui/Modal'
import { Spinner } from '@/components/ui/Spinner'

export function SettingsPage() {
  const { user } = useAuth()
  return (
    <div className="space-y-8">
      <h1 className="text-2xl font-semibold">Cài đặt</h1>
      {user?.role === 'candidate' && <ProfileSection />}
      <DeleteAccountSection />
    </div>
  )
}

function ProfileSection() {
  const query = useQuery({
    queryKey: ['profile'],
    queryFn: async () => {
      try {
        return unwrap(await api.GET('/v1/me/profile', {}))
      } catch (e) {
        // No profile saved yet: start from an empty form.
        if (e instanceof ApiError && e.status === 404) return {}
        throw e
      }
    },
  })
  if (query.isPending) return <Spinner />
  if (query.isError) {
    return (
      <ErrorState
        message={errorMessage(query.error)}
        requestId={query.error instanceof ApiError ? query.error.requestId : undefined}
        onRetry={() => void query.refetch()}
      />
    )
  }
  return <ProfileForm initial={query.data} />
}

function ProfileForm({ initial }: { initial: { full_name?: string; phone?: string; location?: string } }) {
  const [fullName, setFullName] = useState(initial.full_name ?? '')
  const [phone, setPhone] = useState(initial.phone ?? '')
  const [location, setLocation] = useState(initial.location ?? '')
  const toast = useToast()
  const save = useMutation({
    mutationFn: async () =>
      unwrap(await api.PUT('/v1/me/profile', { body: { full_name: fullName, phone, location } })),
    onSuccess: () => toast.show('Đã lưu hồ sơ', 'success'),
  })

  function onSubmit(e: FormEvent) {
    e.preventDefault()
    save.mutate()
  }

  return (
    <form onSubmit={onSubmit} className="max-w-md space-y-3">
      <h2 className="text-lg font-medium">Hồ sơ</h2>
      <Input label="Họ và tên" value={fullName} onChange={(e) => setFullName(e.target.value)} />
      <Input label="Số điện thoại" value={phone} onChange={(e) => setPhone(e.target.value)} />
      <Input label="Địa điểm" value={location} onChange={(e) => setLocation(e.target.value)} />
      {save.isError && (
        <ErrorState
          message={errorMessage(save.error)}
          requestId={save.error instanceof ApiError ? save.error.requestId : undefined}
        />
      )}
      <Button type="submit" disabled={save.isPending}>Lưu hồ sơ</Button>
    </form>
  )
}

function DeleteAccountSection() {
  const [open, setOpen] = useState(false)
  return (
    <section className="max-w-md space-y-3">
      <h2 className="text-lg font-medium">Xoá tài khoản</h2>
      <p className="text-sm text-slate-700">
        Toàn bộ dữ liệu của bạn (hồ sơ, CV, đơn ứng tuyển) sẽ bị xoá vĩnh viễn và không thể khôi phục.
      </p>
      <Button variant="danger" onClick={() => setOpen(true)}>Xoá tài khoản</Button>
      {open && <DeleteDialog onClose={() => setOpen(false)} />}
    </section>
  )
}

function DeleteDialog({ onClose }: { onClose: () => void }) {
  const [password, setPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<unknown>(null)
  const { logout } = useAuth()
  const navigate = useNavigate()
  const toast = useToast()

  async function confirm() {
    setBusy(true)
    setError(null)
    try {
      unwrap(await api.DELETE('/v1/me', { body: { password } }))
    } catch (e) {
      setError(e)
      setBusy(false)
      return
    }
    // Leave the protected page before the session goes away, so no login redirect fires.
    toast.show('Tài khoản đang được xoá', 'info')
    navigate('/jobs', { replace: true })
    try {
      await logout()
    } catch {
      // Refresh tokens are already revoked server-side; the local token is cleared regardless.
    }
  }

  return (
    <Modal title="Xác nhận xoá tài khoản" onClose={onClose}>
      <div className="space-y-4">
        <p className="text-sm text-slate-700">Nhập mật khẩu để xác nhận. Hành động này không thể hoàn tác.</p>
        <Input
          label="Mật khẩu"
          type="password"
          autoComplete="current-password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
        />
        {error !== null && (
          <ErrorState
            message={errorMessage(error, { UNAUTHENTICATED: 'Mật khẩu không đúng' })}
            requestId={error instanceof ApiError ? error.requestId : undefined}
          />
        )}
        <div className="flex justify-end gap-2">
          <Button variant="secondary" onClick={onClose}>Huỷ</Button>
          <Button variant="danger" disabled={busy || password === ''} onClick={() => void confirm()}>
            Xác nhận xoá
          </Button>
        </div>
      </div>
    </Modal>
  )
}
