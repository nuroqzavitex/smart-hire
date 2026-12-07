import { expect, test, type BrowserContext, type Locator, type Page } from '@playwright/test'
import { PASSWORD, registerVia, samplePdf, uniqueTag } from './fixtures'

// Spec §5 scenarios 1–5 as one serial flow: each step builds on the previous one, and one
// browser context per role keeps the in-memory session, so nobody logs in more than needed.
test.describe.configure({ mode: 'serial', timeout: 120_000 })

test.describe('recruiter and candidate', () => {
  let recruiterCtx: BrowserContext
  let candidateCtx: BrowserContext
  let recruiter: Page
  let candidate: Page
  let candidateEmail = ''
  let jobId = ''
  const tag = uniqueTag()
  const jobTitle = `Golang backend engineer ${tag}`
  const cvFile = `cv-${tag}.pdf`

  test.beforeAll(async ({ browser }) => {
    recruiterCtx = await browser.newContext()
    candidateCtx = await browser.newContext()
    recruiter = await recruiterCtx.newPage()
    candidate = await candidateCtx.newPage()
  })

  test.afterAll(async () => {
    await recruiterCtx?.close()
    await candidateCtx?.close()
  })

  /** Unread count shown by the bell (0 when the badge is absent). */
  async function unreadCount(page: Page): Promise<number> {
    const label = (await bell(page).getAttribute('aria-label')) ?? ''
    const m = /(\d+) chưa đọc/.exec(label)
    return m ? Number(m[1]) : 0
  }
  const bell = (page: Page): Locator => page.getByRole('link', { name: /^Thông báo/ })

  test('1. recruiter creates and publishes a job that shows up in search', async () => {
    await registerVia(recruiter, 'recruiter')
    await recruiter.getByRole('link', { name: 'Tạo tin mới' }).click()
    await recruiter.getByLabel('Tiêu đề').fill(jobTitle)
    await recruiter
      .getByLabel('Mô tả', { exact: true })
      .fill('Build payment services in Golang with Kafka and PostgreSQL.')
    await recruiter.getByLabel('Địa điểm').fill('Hà Nội')
    const required = recruiter.getByLabel('Kỹ năng bắt buộc')
    for (const s of ['go', 'kafka', 'postgresql']) {
      await required.fill(s)
      await required.press('Enter')
    }
    await recruiter.getByRole('button', { name: 'Tạo tin' }).click()
    await expect(recruiter).toHaveURL(/\/recruiter\/jobs\/[0-9a-f-]{36}$/)
    jobId = recruiter.url().split('/').pop()!
    await expect(recruiter.getByRole('heading', { name: jobTitle })).toBeVisible()

    await recruiter.getByRole('link', { name: 'Sửa tin' }).click()
    await recruiter.getByRole('button', { name: 'Đăng tin' }).click()
    await expect(recruiter.getByRole('status').filter({ hasText: 'Đã đăng tin' })).toBeVisible()
    await expect(recruiter.getByText('Đang mở')).toBeVisible()

    // The projector fills the OpenSearch read model asynchronously; search until it shows up.
    await expect(async () => {
      await recruiter.goto(`/jobs?q=${tag}`)
      await expect(recruiter.getByRole('link', { name: jobTitle })).toBeVisible({ timeout: 2_000 })
    }).toPass({ timeout: 30_000 })
  })

  test('2. candidate uploads a CV that turns parsed live, edits it and sees recommendations', async () => {
    candidateEmail = (await registerVia(candidate, 'candidate')).email
    await candidate.getByLabel('Chọn file CV (PDF, tối đa 5 MB)').setInputFiles({
      name: cvFile,
      mimeType: 'application/pdf',
      buffer: samplePdf(`E2E Candidate ${tag}`),
    })
    await candidate.getByLabel('Tôi đồng ý cho SmartHire xử lý CV của tôi').check()
    await candidate.getByRole('button', { name: 'Tải lên' }).click()
    await expect(
      candidate.getByRole('status').filter({ hasText: 'Đã tải CV lên, đang phân tích' }),
    ).toBeVisible()

    // No reload: the card flips through the notification WebSocket.
    const card = candidate
      .getByRole('listitem')
      .filter({ has: candidate.getByRole('link', { name: cvFile }) })
    await expect(card.getByText('Đã phân tích')).toBeVisible({ timeout: 60_000 })

    await card.getByRole('link', { name: cvFile }).click()
    await expect(candidate.getByRole('heading', { name: 'Thông tin trích xuất' })).toBeVisible()
    const skill = candidate.getByLabel('Kỹ năng', { exact: true })
    await skill.fill('Docker')
    await skill.press('Enter')
    await expect(candidate.getByRole('button', { name: 'Xoá kỹ năng Docker' })).toBeVisible()
    await candidate.getByRole('button', { name: 'Lưu thay đổi' }).click()
    await expect(
      candidate.getByRole('status').filter({ hasText: 'Đã lưu thông tin CV' }),
    ).toBeVisible()

    // At least one recommended job with a score badge (matching runs asynchronously).
    const recommended = candidate
      .locator('section')
      .filter({ has: candidate.getByRole('heading', { name: 'Việc làm phù hợp' }) })
      .getByRole('listitem')
    await expect(recommended.first()).toBeVisible({ timeout: 60_000 })
    await expect(recommended.first().locator('span', { hasText: /^\d{1,3}$/ })).toBeVisible()
  })

  test('3. candidate applies and the application leaves scoring', async () => {
    await candidate.goto(`/jobs/${jobId}`)
    await expect(candidate.getByRole('heading', { name: jobTitle })).toBeVisible()
    await candidate.getByRole('button', { name: 'Ứng tuyển' }).click()
    const dialog = candidate.getByRole('dialog', { name: 'Ứng tuyển' })
    await expect(dialog.getByLabel('Chọn CV')).toHaveValue(/.+/)
    await dialog.getByRole('button', { name: 'Gửi đơn' }).click()
    await expect(candidate.getByText('Đã gửi đơn ứng tuyển.', { exact: false })).toBeVisible()

    await candidate.getByRole('link', { name: 'Đơn ứng tuyển', exact: true }).first().click()
    const row = candidate
      .getByRole('listitem')
      .filter({ has: candidate.getByRole('link', { name: jobTitle }) })
    await expect(row).toBeVisible()
    await expect(row.getByText(/^(Đã chấm điểm|Chờ nhà tuyển dụng xem)$/)).toBeVisible({
      timeout: 60_000,
    })
  })

  test('4. recruiter sees the candidate, moves the application to interview, candidate is notified', async () => {
    await recruiter.goto(`/recruiter/jobs/${jobId}`)
    await expect(recruiter.getByRole('heading', { name: jobTitle })).toBeVisible()
    await expect(recruiter.getByRole('tab', { name: 'Ứng viên phù hợp' })).toHaveAttribute(
      'aria-selected',
      'true',
    )
    await expect(recruiter.getByRole('tabpanel').getByRole('listitem').first()).toBeVisible({
      timeout: 30_000,
    })

    const before = await unreadCount(candidate)

    await recruiter.getByRole('tab', { name: 'Đơn ứng tuyển' }).click()
    const move = recruiter.getByRole('combobox', { name: /^Chuyển trạng thái đơn/ })
    await expect(move).toHaveCount(1)
    await move.selectOption({ label: 'Phỏng vấn' })
    await expect(
      recruiter.getByRole('status').filter({ hasText: 'Đã cập nhật trạng thái' }),
    ).toBeVisible()
    await expect(recruiter.getByRole('tabpanel').getByText('Phỏng vấn')).toBeVisible()

    // The candidate's bell and list update through the WebSocket, without a reload.
    await expect.poll(() => unreadCount(candidate), { timeout: 30_000 }).toBeGreaterThan(before)
    const row = candidate
      .getByRole('listitem')
      .filter({ has: candidate.getByRole('link', { name: jobTitle }) })
    await expect(row.getByText('Phỏng vấn')).toBeVisible({ timeout: 30_000 })
  })

  test('5. candidate deletes the account, is logged out and cannot log in again', async () => {
    await candidate.getByRole('link', { name: 'Cài đặt' }).click()
    await candidate.getByRole('button', { name: 'Xoá tài khoản' }).click()
    const dialog = candidate.getByRole('dialog', { name: 'Xác nhận xoá tài khoản' })
    await dialog.getByLabel('Mật khẩu').fill(PASSWORD)
    await dialog.getByRole('button', { name: 'Xác nhận xoá' }).click()

    await expect(candidate).toHaveURL(/\/jobs$/)
    await expect(candidate.getByRole('link', { name: 'Đăng nhập' })).toBeVisible()
    await expect(bell(candidate)).toHaveCount(0)

    await candidate.getByRole('link', { name: 'Đăng nhập' }).click()
    await candidate.getByLabel('Email').fill(candidateEmail)
    await candidate.getByLabel('Mật khẩu').fill(PASSWORD)
    await candidate.getByRole('button', { name: 'Đăng nhập' }).click()
    await expect(candidate.getByRole('alert')).toBeVisible()
    await expect(candidate).toHaveURL(/\/login$/)
  })
})
