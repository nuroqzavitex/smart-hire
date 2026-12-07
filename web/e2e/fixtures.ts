import { expect, type Page } from '@playwright/test'

export const PASSWORD = 'E2e-password-123'

/** A fresh, unique address per call so tests never depend on seed data or each other. */
export function uniqueEmail(prefix: string): string {
  const rand = Math.random().toString(36).slice(2, 8)
  return `${prefix}-${Date.now().toString(36)}${rand}@e2e.smarthire.local`
}

/** A short unique tag for titles that must be found again through search. */
export function uniqueTag(): string {
  return `e2e${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`
}

export type Role = 'candidate' | 'recruiter'

/**
 * Registers through the UI. Registration signs the user in (no extra login, which matters for the
 * gateway's 10/min login limit) and lands on the role's home page.
 */
export async function registerVia(
  page: Page,
  role: Role,
): Promise<{ email: string; password: string }> {
  const email = uniqueEmail(role)
  await page.goto('/register')
  await page.getByLabel('Email').fill(email)
  await page.getByLabel('Mật khẩu').fill(PASSWORD)
  await page
    .getByRole('radio', { name: role === 'recruiter' ? 'Nhà tuyển dụng' : 'Ứng viên' })
    .check()
  await page.getByRole('button', { name: 'Đăng ký' }).click()
  await expect(page).toHaveURL(role === 'recruiter' ? /\/recruiter\/jobs$/ : /\/me\/cvs$/)
  return { email, password: PASSWORD }
}

/**
 * The CV the fake LLM parser understands: first line is the name, and the known skills
 * (Go, Kafka, PostgreSQL) are picked out of the text. Same shape as tools/cmd/smoke.
 */
export function samplePdf(name = 'E2E Candidate'): Buffer {
  return minimalPdf([
    name,
    'Backend engineer building payment services in Golang.',
    'Skills: Golang, Kafka, PostgreSQL',
  ])
}

/**
 * Port of tools/cmd/smoke/pdf.go minimalPDF: a one-page Helvetica PDF, one line per element,
 * with computed xref offsets so PyMuPDF opens it without repair. ASCII text only.
 */
export function minimalPdf(lines: string[]): Buffer {
  const esc = (s: string) => s.replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)')
  let content = 'BT /F1 12 Tf 72 760 Td 16 TL\n'
  for (const l of lines) content += `(${esc(l)}) Tj T*\n`
  content += 'ET\n'
  const objs = [
    '<< /Type /Catalog /Pages 2 0 R >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>',
    `<< /Length ${Buffer.byteLength(content, 'latin1')} >>\nstream\n${content}endstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
  ]
  let out = '%PDF-1.4\n'
  const offs: number[] = []
  objs.forEach((o, i) => {
    offs.push(Buffer.byteLength(out, 'latin1'))
    out += `${i + 1} 0 obj\n${o}\nendobj\n`
  })
  const xref = Buffer.byteLength(out, 'latin1')
  out += `xref\n0 ${objs.length + 1}\n0000000000 65535 f \n`
  for (const o of offs) out += `${String(o).padStart(10, '0')} 00000 n \n`
  out += `trailer\n<< /Size ${objs.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`
  return Buffer.from(out, 'latin1')
}
