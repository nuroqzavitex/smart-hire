import AxeBuilder from '@axe-core/playwright'
import { expect, test, type Page } from '@playwright/test'
import { registerVia } from './fixtures'

/** Fails on axe violations of impact serious or critical; lists them so a failure is readable. */
async function expectNoSeriousViolations(page: Page) {
  const { violations } = await new AxeBuilder({ page }).analyze()
  const serious = violations
    .filter((v) => v.impact === 'serious' || v.impact === 'critical')
    .map(
      (v) =>
        `${v.impact} ${v.id}: ${v.help} (${v.nodes.map((n) => n.target.join(' ')).join(', ')})`,
    )
  expect(serious, serious.join('\n')).toEqual([])
}

test.describe('accessibility (axe)', () => {
  test('/jobs', async ({ page }) => {
    await page.goto('/jobs')
    await expect(page.getByRole('heading', { name: 'Việc làm' })).toBeVisible()
    // Audit the loaded list (job cards or the empty state), not the spinner.
    await expect(
      page
        .getByRole('heading', { level: 2 })
        .first()
        .or(page.getByText('Không tìm thấy việc làm phù hợp')),
    ).toBeVisible()
    await expectNoSeriousViolations(page)
  })

  test('/login', async ({ page }) => {
    await page.goto('/login')
    await expect(page.getByRole('heading', { name: 'Đăng nhập' })).toBeVisible()
    await expectNoSeriousViolations(page)
  })

  test('/me/cvs as a candidate', async ({ page }) => {
    await registerVia(page, 'candidate')
    await expect(page.getByRole('heading', { name: 'CV của tôi' })).toBeVisible()
    await expect(page.getByText('Bạn chưa có CV nào', { exact: false })).toBeVisible()
    await expectNoSeriousViolations(page)
  })

  test('/recruiter/jobs as a recruiter', async ({ page }) => {
    await registerVia(page, 'recruiter')
    await expect(page.getByRole('heading', { name: 'Tin tuyển dụng' })).toBeVisible()
    await expect(page.getByText('Chưa có tin tuyển dụng nào.')).toBeVisible()
    await expectNoSeriousViolations(page)
  })
})
