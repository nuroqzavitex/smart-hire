import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import { renderApp } from '@/test/render'
import { makeJwt } from '@/test/jwt'

const API = 'http://localhost:8080/v1/auth'

describe('AuthProvider', () => {
  it('clears the query cache on logout', async () => {
    server.use(
      http.post(`${API}/refresh`, () =>
        HttpResponse.json({ access_token: makeJwt({ sub: 'u1', role: 'candidate' }), expires_in: 900 }),
      ),
      http.post(`${API}/logout`, () => new HttpResponse(null, { status: 204 })),
    )
    const { queryClient } = renderApp(['/nowhere'])
    const logoutBtn = await screen.findByRole('button', { name: 'Đăng xuất' })
    queryClient.setQueryData(['secret'], 'user-1-data')
    expect(queryClient.getQueryData(['secret'])).toBe('user-1-data')
    await userEvent.click(logoutBtn)
    await waitFor(() => expect(screen.getByRole('link', { name: 'Đăng nhập' })).toBeInTheDocument())
    expect(queryClient.getQueryData(['secret'])).toBeUndefined()
  })
})
