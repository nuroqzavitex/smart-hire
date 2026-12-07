import { Route, Routes } from 'react-router-dom'

export default function App() {
  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <header className="border-b border-slate-200 bg-white px-6 py-3">
        <span className="text-lg font-semibold">SmartHire</span>
      </header>
      <main className="p-6">
        <Routes>
          <Route path="*" element={<p>Đang xây dựng…</p>} />
        </Routes>
      </main>
    </div>
  )
}
