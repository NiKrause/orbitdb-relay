import assert from 'node:assert/strict'
import http from 'node:http'

import { createPinningHttpRequestHandler } from '../dist/http/pinning-http.js'
import { OperatorJobError, normalizeDatabaseAddress } from '../dist/services/operator-jobs.js'

/**
 * The `/admin/*` routes of S7 and the refusals of S5, over a real socket.
 * The jobs behind them are faked; `mocha/operator-jobs.mjs` runs the real ones.
 */

const ADDRESS = '/orbitdb/zdpuAqtridizEJnSHCu7MMHoY3FsnpuDWLB5734dVsZxLMSRm'
const JOB_ID = '6f1c0a52-3c6e-4c39-9f5c-7c3f1b2a9d10'

function fakeJobs() {
  const calls = []
  const job = (kind, target, dryRun, caller) => ({ id: JOB_ID, kind, target, dryRun, status: 'queued', caller })
  return {
    calls,
    unpinDatabase(address, { dryRun, caller }) {
      const normalized = normalizeDatabaseAddress(address)
      if (normalized == null) throw new OperatorJobError('invalid_address', `Not an OrbitDB address: ${address}`)
      calls.push(['unpin', normalized, dryRun, caller])
      return job('unpin-database', normalized, dryRun, caller)
    },
    readmitDatabase(address, { caller }) {
      calls.push(['readmit', normalizeDatabaseAddress(address), caller])
      return job('readmit-database', address, false, caller)
    },
    gc({ dryRun, caller }) {
      calls.push(['gc', dryRun, caller])
      return job('gc', null, dryRun, caller)
    },
    job: (id) => (id === JOB_ID ? { id, status: 'done', result: { freedBytes: 42 } } : null),
    recentJobs: () => [{ id: JOB_ID }],
  }
}

function pinningWith(overrides = {}) {
  return {
    getStats: () => ({}),
    getDatabases: () => ({ databases: [], total: 0 }),
    syncDatabase: async () => ({ ok: true }),
    ...overrides,
  }
}

async function serve(handler, fn) {
  const server = http.createServer(handler)
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const base = `http://127.0.0.1:${server.address().port}`
  try {
    await fn(base)
  } finally {
    await new Promise((resolve) => server.close(resolve))
  }
}

const post = (url, body, headers = {}) =>
  fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  })

describe('operator admin routes (S7) and storage refusals (S5) over HTTP', () => {
  it('runs unpin as a dry run unless the body says otherwise', async () => {
    const jobs = fakeJobs()
    const handler = createPinningHttpRequestHandler({
      pinning: pinningWith({ operatorJobs: () => jobs }),
      operatorAuth: { token: null, trustLoopback: true },
    })
    await serve(handler, async (base) => {
      const encoded = encodeURIComponent(ADDRESS)
      const dry = await post(`${base}/admin/databases/${encoded}/unpin`)
      assert.equal(dry.status, 202)
      const body = await dry.json()
      assert.equal(body.ok, true)
      assert.equal(body.job.dryRun, true)

      const real = await post(`${base}/admin/databases/${encoded}/unpin`, { dryRun: false })
      assert.equal((await real.json()).job.dryRun, false)

      // The bare hash names the same database.
      await post(`${base}/admin/databases/${ADDRESS.slice('/orbitdb/'.length)}/unpin`)
      assert.equal(jobs.calls[2][1], ADDRESS)

      assert.deepEqual(jobs.calls[0][3], { via: 'loopback', remoteAddress: '127.0.0.1', forwardedFor: null })

      const gc = await post(`${base}/admin/gc`, {})
      assert.equal((await gc.json()).job.dryRun, true)
      const gcReal = await post(`${base}/admin/gc?dryRun=false`)
      assert.equal((await gcReal.json()).job.dryRun, false)

      const readmit = await post(`${base}/admin/databases/${encoded}/readmit`)
      assert.equal(readmit.status, 202)

      const job = await fetch(`${base}/admin/jobs/${JOB_ID}`)
      assert.equal(job.status, 200)
      assert.equal((await job.json()).job.result.freedBytes, 42)

      const missing = await fetch(`${base}/admin/jobs/00000000-0000-0000-0000-000000000000`)
      assert.equal(missing.status, 404)
      assert.equal((await missing.json()).code, 'job_not_found')

      const list = await fetch(`${base}/admin/jobs`)
      assert.equal((await list.json()).jobs.length, 1)

      const bad = await post(`${base}/admin/databases/not-an-address/unpin`)
      assert.equal(bad.status, 400)
      assert.equal((await bad.json()).code, 'invalid_address')
    })
  })

  it('is operator-write: a token from elsewhere, never anonymous', async () => {
    const jobs = fakeJobs()
    const handler = createPinningHttpRequestHandler({
      pinning: pinningWith({ operatorJobs: () => jobs }),
      operatorAuth: { token: 'shibboleth', trustLoopback: false },
    })
    await serve(handler, async (base) => {
      const none = await post(`${base}/admin/gc`)
      assert.equal(none.status, 401)
      const wrong = await post(`${base}/admin/gc`, {}, { Authorization: 'Bearer wrong' })
      assert.equal(wrong.status, 403)
      assert.equal(jobs.calls.length, 0, 'nothing ran')

      const good = await post(`${base}/admin/gc`, {}, { Authorization: 'Bearer shibboleth' })
      assert.equal(good.status, 202)
      const caller = jobs.calls[0][2]
      assert.equal(caller.via, 'token')
      assert.ok(!JSON.stringify(caller).includes('shibboleth'), 'the token is not recorded')
    })

    // Without a token only this machine, and not through a proxy.
    const localOnly = createPinningHttpRequestHandler({
      pinning: pinningWith({ operatorJobs: () => jobs }),
      operatorAuth: { token: null, trustLoopback: true },
    })
    await serve(localOnly, async (base) => {
      const proxied = await post(`${base}/admin/gc`, {}, { 'X-Forwarded-For': '203.0.113.9' })
      assert.equal(proxied.status, 403)
    })
  })

  it('answers 501 without operator jobs and 503 while they are not running', async () => {
    await serve(
      createPinningHttpRequestHandler({ pinning: pinningWith(), operatorAuth: { token: null, trustLoopback: true } }),
      async (base) => {
        assert.equal((await post(`${base}/admin/gc`)).status, 501)
      },
    )
    await serve(
      createPinningHttpRequestHandler({
        pinning: pinningWith({ operatorJobs: () => null }),
        operatorAuth: { token: null, trustLoopback: true },
      }),
      async (base) => {
        const res = await post(`${base}/admin/gc`)
        assert.equal(res.status, 503)
        assert.equal((await res.json()).code, 'operator_jobs_unavailable')
      },
    )
  })

  it('answers a refused sync 507 when the storage is full and 410 for a removed database', async () => {
    let refused = 'storage-full'
    const handler = createPinningHttpRequestHandler({
      pinning: pinningWith({ syncDatabase: async () => ({ ok: false, refused, error: 'refused' }) }),
      operatorAuth: { token: null, trustLoopback: true },
    })
    await serve(handler, async (base) => {
      const full = await post(`${base}/pinning/sync`, { dbAddress: ADDRESS })
      assert.equal(full.status, 507)
      assert.equal(full.headers.get('retry-after'), '600')
      assert.equal((await full.json()).code, 'storage_full')

      refused = 'database-removed'
      const removed = await post(`${base}/pinning/sync`, { dbAddress: ADDRESS })
      assert.equal(removed.status, 410)
      assert.equal((await removed.json()).code, 'database_removed')
    })
  })
})
