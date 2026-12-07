import { expect, test } from '@playwright/test'

test('guest visiting /me/cvs is sent to /login with next', async ({ page }) => {
  await page.goto('/me/cvs')
  await expect(page).toHaveURL(/\/login\?next=%2Fme%2Fcvs$/)
  await expect(page.getByRole('heading', { name: 'Đăng nhập' })).toBeVisible()
})
