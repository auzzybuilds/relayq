import { expect, test } from '@playwright/test'

// Runs against the full stack (web -> API -> Postgres -> worker).
// RELAYQ_WEB_URL selects the dashboard URL (http://localhost:3000 in compose,
// http://127.0.0.1:5173 with `npm run dev`).
test('operator flow: enqueue in UI, retry a dead-letter job, cancel a running job', async ({ page, request }) => {
  // Overview loads live stats from the API.
  await page.goto('/')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await expect(page.getByText('Active workers')).toBeVisible()

  // 1. Enqueue a job from the dashboard form and watch it complete.
  await page.getByRole('link', { name: 'Enqueue', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Enqueue job' })).toBeVisible()
  const queueSelect = page.getByLabel('Queue')
  await expect(queueSelect).not.toHaveValue('')
  await page.getByLabel('Kind').fill('sleep')
  await page.getByLabel('Payload (JSON)').fill('{"ms": 400}')
  await page.getByLabel('Max attempts').fill('1')
  await page.getByRole('button', { name: 'Enqueue job' }).click()

  const viewLink = page.getByRole('link', { name: /View job/ })
  await expect(viewLink).toBeVisible()
  const jobHref = await viewLink.getAttribute('href')
  expect(jobHref).toMatch(/^\/jobs\/[0-9a-f-]{36}$/)
  await viewLink.click()
  await expect(page.getByRole('heading', { name: /^Job [0-9a-f]{8}/ })).toBeVisible()
  await expect(page.getByTestId('state-completed')).toBeVisible({ timeout: 25_000 })

  // 2. Force a failure through the API: a flaky job with max_attempts=1 goes
  // straight to the dead-letter state.
  const created = await request.post('/api/v1/jobs', {
    data: {
      queue: 'default',
      kind: 'flaky',
      payload: { fail_until_attempt: 1 },
      max_attempts: 1,
    },
  })
  expect(created.status()).toBe(201)
  const { job } = (await created.json()) as { job: { id: string } }

  // Find it through the jobs list search, then open its detail page.
  await page.goto('/jobs')
  await page.getByLabel('Search').fill(job.id)
  await page.getByRole('button', { name: 'Search' }).click()
  const row = page.locator('tbody tr').filter({ hasText: job.id.slice(0, 8) })
  await expect(row).toBeVisible()
  await row.getByRole('link').click()
  await expect(page.getByTestId('state-dead')).toBeVisible({ timeout: 25_000 })
  await expect(page.getByRole('heading', { name: 'Last error' })).toBeVisible()
  await expect(page.getByText(/simulated failure on attempt 1/).first()).toBeVisible()

  // 3. Requeue from dead-letter in the UI; the worker succeeds on attempt 2.
  await page.getByRole('button', { name: 'Requeue from dead-letter' }).click()
  await expect(page.getByRole('status')).toContainText('Job requeued')
  await expect(page.getByTestId('state-completed')).toBeVisible({ timeout: 25_000 })
  await expect(page.getByText('Succeeded').first()).toBeVisible()
  await expect(page.getByText('2 recorded')).toBeVisible()

  // 4. Cancel a long-running job from its detail page.
  const longRes = await request.post('/api/v1/jobs', {
    data: { queue: 'default', kind: 'sleep', payload: { ms: 5000 }, timeout_ms: 15000 },
  })
  expect(longRes.status()).toBe(201)
  const longJob = ((await longRes.json()) as { job: { id: string } }).job
  await page.goto(`/jobs/${longJob.id}`)
  await expect(page.getByTestId('state-running')).toBeVisible({ timeout: 25_000 })
  await page.getByRole('button', { name: 'Cancel running job' }).click()
  await expect(page.getByRole('status')).toContainText('Cancellation requested')
  await expect(page.getByTestId('state-cancelled')).toBeVisible({ timeout: 25_000 })
})
