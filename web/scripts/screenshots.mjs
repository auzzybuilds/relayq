// Captures dashboard screenshots from a running stack into docs/screenshots/.
// Usage: node scripts/screenshots.mjs  (RELAYQ_WEB_URL defaults to http://127.0.0.1:5173)
import { chromium } from '@playwright/test'
import { mkdirSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const outDir = resolve(here, '../../docs/screenshots')
mkdirSync(outDir, { recursive: true })
const base = process.env.RELAYQ_WEB_URL ?? 'http://127.0.0.1:5173'

async function api(method, path, body) {
  const res = await fetch(`${base}${path}`, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  })
  const text = await res.text()
  return { status: res.status, body: text ? JSON.parse(text) : null }
}

// --- Seed realistic operational data ---
for (const q of [
  { name: 'emails', description: 'Outbound transactional email', default_max_attempts: 5 },
  { name: 'reports', description: 'Scheduled report generation', default_max_attempts: 3 },
]) {
  const r = await api('POST', '/api/v1/queues', q)
  if (r.status !== 201 && r.status !== 409) throw new Error(`create queue ${q.name}: ${r.status}`)
}

const ids = { completed: [], dead: null, running: null, scheduled: null }
for (let i = 0; i < 12; i++) {
  const res = await api('POST', '/api/v1/jobs', {
    queue: i % 2 === 0 ? 'default' : 'emails',
    kind: 'echo',
    payload: { order_id: 1000 + i, template: 'welcome' },
    priority: i % 3,
  })
  ids.completed.push(res.body.job.id)
}
for (let i = 0; i < 8; i++) {
  const res = await api('POST', '/api/v1/jobs', {
    queue: 'emails',
    kind: 'sleep',
    payload: { ms: 150 },
    idempotency_key: `welcome-${i}`,
  })
  ids.completed.push(res.body.job.id)
}
const dead = await api('POST', '/api/v1/jobs', {
  queue: 'reports',
  kind: 'flaky',
  payload: { fail_until_attempt: 5, report: 'daily-rollup' },
  max_attempts: 2,
  unique_key: 'daily-rollup:2026-12-18',
})
ids.dead = dead.body.job.id
const running = await api('POST', '/api/v1/jobs', {
  queue: 'reports',
  kind: 'sleep',
  payload: { ms: 9000, report: 'weekly-export' },
  timeout_ms: 20000,
  priority: 5,
})
ids.running = running.body.job.id
const scheduled = await api('POST', '/api/v1/jobs', {
  queue: 'emails',
  kind: 'echo',
  payload: { digest: true },
  delay_ms: 3600000,
  priority: 2,
})
ids.scheduled = scheduled.body.job.id
const blocked = await api('POST', '/api/v1/jobs', {
  queue: 'reports',
  kind: 'echo',
  payload: { step: 'notify' },
  depends_on: [scheduled.body.job.id],
})
ids.blocked = blocked.body.job.id
// A dependent job of a failed job would be cancelled; add a queued job with high priority for variety.
await api('POST', '/api/v1/jobs', { queue: 'default', kind: 'echo', payload: { webhook: 'invoice.paid' }, priority: 8 })

// Wait until the dead job is in the dead-letter state and completed jobs are done.
const deadline = Date.now() + 20000
while (Date.now() < deadline) {
  const deadJob = await api('GET', `/api/v1/jobs/${ids.dead}`)
  const stats = await api('GET', '/api/v1/stats')
  if (deadJob.body.job.state === 'dead' && (stats.body.totals.completed ?? 0) >= 20) break
  await new Promise((r) => setTimeout(r, 250))
}

// --- Capture ---
const browser = await chromium.launch()
async function shoot(theme) {
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1000 },
    deviceScaleFactor: 1,
    colorScheme: theme,
    reducedMotion: 'reduce',
  })
  await context.addInitScript((t) => window.localStorage.setItem('relayq-theme', t), theme)
  const page = await context.newPage()

  await page.goto(`${base}/`)
  await page.getByRole('heading', { name: 'Overview' }).waitFor()
  await page.getByRole('img').waitFor()
  await page.waitForTimeout(1200)
  await page.screenshot({ path: resolve(outDir, `overview-${theme}.png`) })

  if (theme === 'light') {
    await page.goto(`${base}/jobs`)
    await page.getByRole('heading', { name: 'Results' }).waitFor()
    await page.locator('tbody tr').first().waitFor()
    await page.waitForTimeout(500)
    await page.screenshot({ path: resolve(outDir, 'jobs.png') })

    await page.goto(`${base}/jobs/${ids.dead}`)
    await page.getByTestId('state-dead').waitFor()
    await page.getByRole('heading', { name: 'Attempts' }).waitFor()
    await page.waitForTimeout(500)
    await page.screenshot({ path: resolve(outDir, 'job-dead.png') })

    await page.goto(`${base}/queues`)
    await page.getByRole('heading', { name: 'All queues' }).waitFor()
    await page.locator('tbody tr').first().waitFor()
    await page.waitForTimeout(500)
    await page.screenshot({ path: resolve(outDir, 'queues.png') })

    await page.goto(`${base}/enqueue`)
    await page.getByRole('heading', { name: 'Enqueue job' }).waitFor()
    await page.getByLabel('Kind').fill('echo')
    await page.getByLabel('Payload (JSON)').fill('{\n  "to": "customer@example.com",\n  "template": "welcome"\n}')
    await page.getByLabel('Priority').fill('5')
    await page.getByLabel('Max attempts').fill('5')
    await page.waitForTimeout(400)
    await page.screenshot({ path: resolve(outDir, 'enqueue.png') })
  }
  await context.close()
}
await shoot('light')
await shoot('dark')
await browser.close()

// Clean up the long-running demo job so the queue is idle.
await api('POST', `/api/v1/jobs/${ids.running}/cancel`)
await api('POST', `/api/v1/jobs/${ids.blocked}/cancel`)
console.log('screenshots written to', outDir)
