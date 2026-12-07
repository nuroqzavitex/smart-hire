import { render, screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '@/test/server'
import App from '@/App'

describe('App', () => {
  it('renders the app shell with brand name', async () => {
    server.use(http.post('http://localhost:8080/v1/auth/refresh', () => HttpResponse.json({}, { status: 401 })))
    render(<App />)
    expect(await screen.findByRole('link', { name: 'SmartHire' })).toBeInTheDocument()
    expect(await screen.findByRole('link', { name: 'Đăng nhập' })).toBeInTheDocument()
  })
})
