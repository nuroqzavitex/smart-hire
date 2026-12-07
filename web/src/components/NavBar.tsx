import { Link, NavLink } from 'react-router-dom'
import { useAuth } from '@/auth/AuthProvider'
import { NotificationBell } from '@/components/NotificationBell'
import { Button } from '@/components/ui/Button'

type Item = { to: string; label: string }

const jobs: Item = { to: '/jobs', label: 'Việc làm' }
const byRole: Record<'guest' | 'candidate' | 'recruiter' | 'admin', Item[]> = {
  guest: [jobs, { to: '/login', label: 'Đăng nhập' }, { to: '/register', label: 'Đăng ký' }],
  candidate: [
    jobs,
    { to: '/me/cvs', label: 'CV của tôi' },
    { to: '/me/applications', label: 'Đơn ứng tuyển' },
    { to: '/settings', label: 'Cài đặt' },
  ],
  recruiter: [jobs, { to: '/recruiter/jobs', label: 'Tin tuyển dụng' }, { to: '/settings', label: 'Cài đặt' }],
  admin: [jobs, { to: '/settings', label: 'Cài đặt' }],
}

export function NavBar() {
  const { user, logout } = useAuth()
  const items = byRole[user?.role ?? 'guest']
  return (
    <header className="border-b border-slate-200 bg-white">
      <nav aria-label="Điều hướng chính" className="mx-auto flex max-w-5xl flex-wrap items-center gap-x-4 gap-y-2 px-4 sm:px-6 py-3 text-sm">
        <Link to="/" className="mr-2 text-lg font-semibold text-indigo-700">
          SmartHire
        </Link>
        {items.map((i) => (
          <NavLink
            key={i.to}
            to={i.to}
            className={({ isActive }) => (isActive ? 'font-semibold text-indigo-700' : 'text-slate-700 hover:underline')}
          >
            {i.label}
          </NavLink>
        ))}
        <div className="ml-auto flex items-center gap-3">
          {user && <NotificationBell />}
          {user && (
            <Button variant="ghost" onClick={() => void logout()}>
              Đăng xuất
            </Button>
          )}
        </div>
      </nav>
    </header>
  )
}
