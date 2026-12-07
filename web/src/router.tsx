import { Navigate, type RouteObject } from 'react-router-dom'
import { Layout } from '@/components/Layout'
import { LoginPage } from '@/pages/auth/LoginPage'
import { RequireRole } from '@/auth/RequireRole'
import { CvDetailPage } from '@/pages/candidate/CvDetailPage'
import { CvListPage } from '@/pages/candidate/CvListPage'
import { RegisterPage } from '@/pages/auth/RegisterPage'
import { JobDetailPage } from '@/pages/public/JobDetailPage'
import { JobsPage } from '@/pages/public/JobsPage'
import { NotificationsPage } from '@/pages/NotificationsPage'
import { NotFoundPage } from '@/pages/NotFoundPage'

// Later tasks add routes to Layout's children (before the "*" catch-all).
export const routes: RouteObject[] = [
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <Navigate to="/jobs" replace /> },
      { path: 'login', element: <LoginPage /> },
      { path: 'register', element: <RegisterPage /> },
      { path: 'jobs', element: <JobsPage /> },
      { path: 'jobs/:id', element: <JobDetailPage /> },
      {
        path: 'me/cvs',
        element: (
          <RequireRole roles={['candidate']}>
            <CvListPage />
          </RequireRole>
        ),
      },
      {
        path: 'me/cvs/:id',
        element: (
          <RequireRole roles={['candidate']}>
            <CvDetailPage />
          </RequireRole>
        ),
      },
      {
        path: 'notifications',
        element: (
          <RequireRole roles={['candidate', 'recruiter', 'admin']}>
            <NotificationsPage />
          </RequireRole>
        ),
      },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
]
