import { Navigate, type RouteObject } from 'react-router-dom'
import { Layout } from '@/components/Layout'
import { LoginPage } from '@/pages/auth/LoginPage'
import { RequireRole } from '@/auth/RequireRole'
import { CvDetailPage } from '@/pages/candidate/CvDetailPage'
import { ApplicationsPage } from '@/pages/candidate/ApplicationsPage'
import { CvListPage } from '@/pages/candidate/CvListPage'
import { RedirectIfAuthenticated } from '@/pages/auth/RedirectIfAuthenticated'
import { RegisterPage } from '@/pages/auth/RegisterPage'
import { JobDetailPage } from '@/pages/public/JobDetailPage'
import { JobsPage } from '@/pages/public/JobsPage'
import { JobFormPage } from '@/pages/recruiter/JobFormPage'
import { MyJobsPage } from '@/pages/recruiter/MyJobsPage'
import { RecruiterJobPage } from '@/pages/recruiter/RecruiterJobPage'
import { NotificationsPage } from '@/pages/NotificationsPage'
import { SettingsPage } from '@/pages/SettingsPage'
import { NotFoundPage } from '@/pages/NotFoundPage'

// Later tasks add routes to Layout's children (before the "*" catch-all).
export const routes: RouteObject[] = [
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <Navigate to="/jobs" replace /> },
      { path: 'login', element: (
          <RedirectIfAuthenticated>
            <LoginPage />
          </RedirectIfAuthenticated>
        ),
      },
      { path: 'register', element: (
          <RedirectIfAuthenticated>
            <RegisterPage />
          </RedirectIfAuthenticated>
        ),
      },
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
        path: 'me/applications',
        element: (
          <RequireRole roles={['candidate']}>
            <ApplicationsPage />
          </RequireRole>
        ),
      },
      {
        path: 'recruiter/jobs',
        element: (
          <RequireRole roles={['recruiter']}>
            <MyJobsPage />
          </RequireRole>
        ),
      },
      {
        path: 'recruiter/jobs/new',
        element: (
          <RequireRole roles={['recruiter']}>
            <JobFormPage />
          </RequireRole>
        ),
      },
      {
        path: 'recruiter/jobs/:id/edit',
        element: (
          <RequireRole roles={['recruiter']}>
            <JobFormPage />
          </RequireRole>
        ),
      },
      {
        path: 'recruiter/jobs/:id',
        element: (
          <RequireRole roles={['recruiter']}>
            <RecruiterJobPage />
          </RequireRole>
        ),
      },
      {
        path: 'settings',
        element: (
          <RequireRole roles={['candidate', 'recruiter']}>
            <SettingsPage />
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
