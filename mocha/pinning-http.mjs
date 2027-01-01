import assert from 'node:assert/strict'
import http from 'node:http'

import { createHelia } from 'helia'
import { MemoryBlockstore } from 'blockstore-core'
import { MemoryDatastore } from 'datastore-core'
import { unixfs } from '@helia/unixfs'
import { fakeAddress } from './lib/fake-address.mjs'

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => resolve(server.address()))
  })
}

function close(server) {
  return new Promise((resolve) => {
    server.close(() => resolve())
  })
}

describe('PinningHttp request handler', function () {
  this.timeout(60000)

  let exports

  before(async () => {
    exports = await import('../dist/index.js')
  })

  it('returns JSON error contract for pinning route validation failures', async () => {
    const handler = exports.createPinningHttpRequestHandler({
      pinning: {
        getStats: () => ({ ok: true }),
        getDatabases: () => ({ databases: [], total: 0 }),
        syncDatabase: async () => ({ ok: true, extractedMediaCids: [], entryCount: 1, snapshotSource: 'db.all()', lastRecord: { key: 'todo_1' } }),
      },
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`

    try {
      const dbRes = await fetch(`${base}/pinning/databases?address=%2Forbitdb%2Fmissing`)
      assert.equal(dbRes.status, 404)
      assert.deepEqual(await dbRes.json(), {
        ok: false,
        code: 'database_not_found',
        error: 'Database address not found in relay sync history',
      })

      const syncRes = await fetch(`${base}/pinning/sync`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: '{}',
      })
      assert.equal(syncRes.status, 400)
      assert.deepEqual(await syncRes.json(), {
        ok: false,
        code: 'missing_db_address',
        error: 'Missing or invalid dbAddress',
      })
    } finally {
      await close(server)
    }
  })

  it('reports the relay version on GET /health and /multiaddrs', async () => {
    const { RELAY_VERSION } = await import('../dist/version.js')
    const handler = exports.createPinningHttpRequestHandler({
      getLibp2p: () => null,
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`

    try {
      const healthRes = await fetch(`${base}/health`)
      assert.equal(healthRes.status, 200)
      const health = await healthRes.json()
      assert.equal(health.status, 'ok')
      assert.equal(health.version, RELAY_VERSION)
      assert.ok(/^\d+\.\d+\.\d+/.test(health.version), 'version looks like semver')

      const maRes = await fetch(`${base}/multiaddrs`)
      assert.equal(maRes.status, 200)
      const ma = await maRes.json()
      assert.equal(ma.version, RELAY_VERSION)
    } finally {
      await close(server)
    }
  })

  // The relay answers one `/orbitdb/heads/<address>` protocol per database and
  // keeps them all out of identify (`withoutOrbitdbHeadsAnnouncements`).
  it('sizes identify on GET /health without the heads protocols the relay does not announce', async () => {
    const { estimateIdentifyPayloadBytes } = await import('../dist/services/identify-payload.js')
    const announced = ['/ipfs/id/1.0.0', '/libp2p/circuit/relay/0.2.0/hop', '/meshsub/1.2.0']
    const heads = Array.from({ length: 200 }, (_, i) => `/orbitdb/heads/orbitdb/zdpu${String(i).padStart(45, 'a')}`)
    const handler = exports.createPinningHttpRequestHandler({
      getLibp2p: () => ({
        getProtocols: () => [...announced, ...heads],
        getMultiaddrs: () => [{ bytes: new Uint8Array(20), toString: () => '/ip4/1.2.3.4/tcp/1' }],
      }),
    })
    const server = http.createServer(handler)
    const addr = await listen(server)

    try {
      const res = await fetch(`http://127.0.0.1:${addr.port}/health`)
      assert.equal(res.status, 200)
      const { identify } = await res.json()
      assert.equal(identify.protocolCount, announced.length)
      assert.equal(identify.estimatedBytes, estimateIdentifyPayloadBytes(announced, [20]))
      assert.equal(identify.overLimit, false, '200 databases do not bring identify near the limit')
      assert.equal(identify.orbitdbHeadsProtocolCount, heads.length, 'the answered heads protocols are still reported')
    } finally {
      await close(server)
    }
  })

  it('falls back to Helia content when pinning returns not found', async () => {
    const helia = await createHelia({
      datastore: new MemoryDatastore(),
      blockstore: new MemoryBlockstore(),
    })
    const fsApi = unixfs(helia)
    const bytes = new TextEncoder().encode('pinning-http-fallback-ok')
    const cid = await fsApi.addBytes(bytes)

    const handler = exports.createPinningHttpRequestHandler({
      pinning: {
        getStats: () => ({}),
        getDatabases: () => ({ databases: [], total: 0 }),
        syncDatabase: async () => ({ ok: true, extractedMediaCids: [] }),
        streamPinnedCid: async () => ({ ok: false, status: 404, error: 'CID is not pinned locally' }),
      },
      getHelia: () => helia,
      ipfsGateway: {
        enabled: true,
        fallbackMode: 'pinned-first-network-fallback',
        catTimeoutMs: 10000,
      },
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`

    try {
      const response = await fetch(`${base}/ipfs/${encodeURIComponent(cid.toString())}`)
      assert.equal(response.status, 200)
      assert.equal(await response.text(), 'pinning-http-fallback-ok')
    } finally {
      await close(server)
      await helia.stop()
    }
  })
  it('answers entry membership over /pinning/has-entry, keeping "unknown" distinct from "no"', async () => {
    const calls = []
    const handler = exports.createPinningHttpRequestHandler({
      pinning: {
        getStats: () => ({ ok: true }),
        getDatabases: () => ({ databases: [], total: 0 }),
        syncDatabase: async () => ({ ok: true, extractedMediaCids: [] }),
        hasEntry: async (dbAddress, entryHash) => {
          calls.push({ dbAddress, entryHash })
          if (entryHash === 'zdpuKnown') return { ok: true, hasEntry: true, entryCount: 3, source: 'db.all()' }
          if (entryHash === 'zdpuMissing') return { ok: true, hasEntry: false, entryCount: 3, source: 'db.all()' }
          return { ok: true, hasEntry: null, entryCount: null, source: 'database-not-open' }
        },
      },
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`
    const ask = (body) =>
      fetch(`${base}/pinning/has-entry`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body),
      })

    try {
      const found = await ask({ dbAddress: fakeAddress('x'), entryHash: 'zdpuKnown' })
      assert.equal(found.status, 200)
      assert.deepEqual(await found.json(), {
        ok: true,
        dbAddress: fakeAddress('x'),
        entryHash: 'zdpuKnown',
        hasEntry: true,
        entryCount: 3,
        source: 'db.all()',
      })

      // A scanned miss is a real "no" and must not be confused with the
      // unscannable case below — the client retries on one and gives up on
      // neither, but it may only ever show a red state for this one.
      const missing = await ask({ dbAddress: fakeAddress('x'), entryHash: 'zdpuMissing' })
      assert.equal((await missing.json()).hasEntry, false)

      const unknown = await ask({ dbAddress: fakeAddress('x'), entryHash: 'zdpuOther' })
      const unknownBody = await unknown.json()
      assert.equal(unknownBody.hasEntry, null)
      assert.equal(unknownBody.source, 'database-not-open')

      assert.equal(calls.length, 3)

      const noHash = await ask({ dbAddress: fakeAddress('x') })
      assert.equal(noHash.status, 400)
      assert.equal((await noHash.json()).code, 'missing_entry_hash')

      const noAddress = await ask({ entryHash: 'zdpuKnown' })
      assert.equal(noAddress.status, 400)
      assert.equal((await noAddress.json()).code, 'missing_db_address')
    } finally {
      await close(server)
    }
  })

  it('refuses what is no address, no entry hash or no CID before the relay acts on it', async () => {
    // Each is chosen by whoever sends the request, and each would be parsed,
    // or opened by OrbitDB as the name of a new database.
    const calls = []
    const handler = exports.createPinningHttpRequestHandler({
      pinning: {
        getStats: () => ({ ok: true }),
        getDatabases: () => ({ databases: [], total: 0 }),
        syncDatabase: async (dbAddress) => {
          calls.push(['sync', dbAddress])
          return { ok: true, extractedMediaCids: [] }
        },
        hasEntry: async (dbAddress, entryHash) => {
          calls.push(['has-entry', dbAddress, entryHash])
          return { ok: true, hasEntry: true }
        },
        streamPinnedCid: async (cid) => {
          calls.push(['ipfs', cid])
          return { ok: false, status: 404, error: 'not pinned' }
        },
      },
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`
    const post = (path, body) =>
      fetch(`${base}${path}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body),
      })
    const refused = async (response, code) => {
      assert.equal(response.status, 400)
      assert.equal((await response.json()).code, code)
    }
    const address = fakeAddress('a book')

    try {
      const notAddresses = ['/orbitdb/some-name', `${address}/name`, 'some-name', `/orbitdb/z${'A'.repeat(8000)}`]
      for (const dbAddress of notAddresses) {
        await refused(await post('/pinning/sync', { dbAddress }), 'invalid_address')
        await refused(await post('/pinning/has-entry', { dbAddress, entryHash: 'zdpuKnown' }), 'invalid_address')
      }
      await refused(await post('/pinning/sync?dbAddress=%2Forbitdb%2Fsome-name', {}), 'invalid_address')
      await refused(
        await post('/pinning/has-entry', { dbAddress: address, entryHash: `z${'A'.repeat(8000)}` }),
        'invalid_entry_hash',
      )
      await refused(await fetch(`${base}/ipfs/z${'A'.repeat(8000)}`), 'invalid_cid')
      assert.deepEqual(calls, [])

      assert.equal((await post('/pinning/sync', { dbAddress: address })).status, 200)
      assert.deepEqual(calls, [['sync', address]])
    } finally {
      await close(server)
    }
  })

  it('reports 501 rather than 404 when the relay predates entry membership', async () => {
    const handler = exports.createPinningHttpRequestHandler({
      pinning: {
        getStats: () => ({ ok: true }),
        getDatabases: () => ({ databases: [], total: 0 }),
        syncDatabase: async () => ({ ok: true, extractedMediaCids: [] }),
        // hasEntry deliberately absent: the handler type keeps it optional so an
        // older embedder still compiles, and the client needs to tell "this
        // relay cannot answer" apart from "wrong URL" to pick its fallback.
      },
    })
    const server = http.createServer(handler)
    const addr = await listen(server)
    const base = `http://127.0.0.1:${addr.port}`

    try {
      const res = await fetch(`${base}/pinning/has-entry`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ dbAddress: fakeAddress('x'), entryHash: 'zdpuKnown' }),
      })
      assert.equal(res.status, 501)
      assert.equal((await res.json()).code, 'not_implemented')
    } finally {
      await close(server)
    }
  })
  describe('inventory listings (S3)', () => {
    const makeHandler = (overrides = {}) =>
      exports.createPinningHttpRequestHandler({
        pinning: {
          getStats: () => ({ ok: true }),
          getDatabases: () => ({ databases: [], total: 0 }),
          syncDatabase: async () => ({ ok: true, extractedMediaCids: [], entryCount: 0 }),
          ...overrides,
        },
      })

    const withServer = async (handler, run) => {
      const server = http.createServer(handler)
      const addr = await listen(server)
      try {
        await run(`http://127.0.0.1:${addr.port}`)
      } finally {
        await close(server)
      }
    }

    it('serves a page and passes cursor and limit through', async () => {
      let seen = null
      const handler = makeHandler({
        getInventoryDatabases: (opts) => {
          seen = opts
          return { records: [{ address: fakeAddress('a') }], total: 9, nextCursor: 'next-one' }
        },
      })
      await withServer(handler, async (base) => {
        const res = await fetch(`${base}/pinning/inventory/databases?cursor=abc&limit=2`)
        assert.equal(res.status, 200)
        assert.deepEqual(await res.json(), {
          records: [{ address: fakeAddress('a') }],
          total: 9,
          nextCursor: 'next-one',
        })
        assert.deepEqual(seen, { cursor: 'abc', limit: 2 })
      })
    })

    it('ignores a nonsense limit instead of refusing the request', async () => {
      let seen = 'unset'
      const handler = makeHandler({
        getInventoryMedia: (opts) => {
          seen = opts
          return { records: [], total: 0, nextCursor: null }
        },
      })
      await withServer(handler, async (base) => {
        const res = await fetch(`${base}/pinning/inventory/media?limit=lots&cursor=`)
        assert.equal(res.status, 200)
        assert.deepEqual(seen, {}, 'no cursor, no limit, not an error')
      })
    })

    it('answers 503 when the relay has no inventory, not an empty one', async () => {
      // "We hold nothing" and "we cannot say what we hold" must not look the
      // same to anything that might act on the answer.
      const handler = makeHandler({ getInventoryDatabases: () => null })
      await withServer(handler, async (base) => {
        const res = await fetch(`${base}/pinning/inventory/databases`)
        assert.equal(res.status, 503)
        assert.deepEqual(await res.json(), {
          ok: false,
          code: 'inventory_unavailable',
          error: 'This relay has no persistent storage inventory',
        })
      })
    })

    it('answers 404 for an inventory listing that does not exist', async () => {
      await withServer(makeHandler(), async (base) => {
        const res = await fetch(`${base}/pinning/inventory/elephants`)
        assert.equal(res.status, 404)
        const body = await res.json()
        assert.equal(body.code, 'unknown_inventory')
      })
    })

    it('reports 501, not 404, on a relay whose handlers predate the inventory', async () => {
      await withServer(makeHandler(), async (base) => {
        const res = await fetch(`${base}/pinning/inventory/media`)
        assert.equal(res.status, 501)
        const body = await res.json()
        assert.equal(body.code, 'not_implemented')
      })
    })

    it('counts the inventory paths as managed, and as doing no work on request', async () => {
      const mod = await import('../dist/http/pinning-http.js')
      assert.equal(exports.isManagedPinningHttpPath('/pinning/inventory/databases'), true)
      assert.equal(exports.isManagedPinningHttpPath('/pinning/inventory/media'), true)
      // Reading the inventory is a cache read, so it is not rate-limited as
      // work the way /pinning/sync is.
      assert.equal(mod.doesWorkOnRequest('/pinning/inventory/databases'), false)
    })
  })

  describe('route switches and listen address', () => {
    const ENV = ['RELAY_PINNING_LIST_ALL', 'RELAY_PINNING_SYNC', 'RELAY_PINNING_HAS_ENTRY', 'RELAY_IPFS_GATEWAY', 'METRICS_HOST']
    let saved
    beforeEach(() => {
      saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]))
      for (const k of ENV) delete process.env[k]
    })
    afterEach(() => {
      for (const [k, v] of Object.entries(saved)) {
        if (v === undefined) delete process.env[k]
        else process.env[k] = v
      }
    })

    function recordingPinning() {
      const calls = { getDatabases: [], syncDatabase: [], hasEntry: [], streamPinnedCid: [] }
      return {
        calls,
        pinning: {
          getStats: () => ({ ok: true }),
          getDatabases: (filter) => {
            calls.getDatabases.push(filter)
            const all = [{ address: fakeAddress('zdpuA') }, { address: fakeAddress('zdpuB') }]
            const databases = filter ? all.filter((d) => d.address === filter.address) : all
            return { databases, total: databases.length }
          },
          syncDatabase: async (a) => {
            calls.syncDatabase.push(a)
            return { ok: true, extractedMediaCids: [], entryCount: 0, snapshotSource: 'db.all()', lastRecord: null }
          },
          hasEntry: async (a, h) => {
            calls.hasEntry.push([a, h])
            return { ok: true, hasEntry: true, entryCount: 1, source: 'log' }
          },
          streamPinnedCid: async (c) => {
            calls.streamPinnedCid.push(c)
            return { ok: false, status: 404, error: 'not pinned' }
          },
        },
      }
    }

    async function withHandler(options, fn) {
      const server = http.createServer(exports.createPinningHttpRequestHandler(options))
      const addr = await listen(server)
      try {
        return await fn(`http://127.0.0.1:${addr.port}`)
      } finally {
        await close(server)
      }
    }

    const post = (url, body) =>
      fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })

    it('does not serve the full database listing by default, in any spelling of "no filter"', async () => {
      const { pinning, calls } = recordingPinning()
      await withHandler({ pinning }, async (base) => {
        for (const query of ['', '?address=', '?address=%20%20', '?address=%C2%A0', '?dbAddress=&address=', '?other=1']) {
          const res = await fetch(`${base}/pinning/databases${query}`)
          assert.equal(res.status, 404, `query ${JSON.stringify(query)}`)
          assert.equal((await res.json()).code, 'route_disabled')
        }
        assert.equal(calls.getDatabases.length, 0, 'the listing must not even be computed')

        const one = await fetch(`${base}/pinning/databases?address=${encodeURIComponent(fakeAddress('zdpuA'))}`)
        assert.equal(one.status, 200)
        assert.deepEqual((await one.json()).databases.map((d) => d.address), [fakeAddress('zdpuA')])
        const viaDbAddress = await fetch(`${base}/pinning/databases?dbAddress=${encodeURIComponent(fakeAddress('zdpuB'))}`)
        assert.equal(viaDbAddress.status, 200)
      })
    })

    it('serves the full listing when RELAY_PINNING_LIST_ALL or the routes option turns it on', async () => {
      process.env.RELAY_PINNING_LIST_ALL = '1'
      await withHandler({ pinning: recordingPinning().pinning }, async (base) => {
        const res = await fetch(`${base}/pinning/databases`)
        assert.equal(res.status, 200)
        assert.equal((await res.json()).total, 2)
      })
      delete process.env.RELAY_PINNING_LIST_ALL
      await withHandler({ pinning: recordingPinning().pinning, routes: { fullDatabaseListing: true } }, async (base) => {
        assert.equal((await fetch(`${base}/pinning/databases`)).status, 200)
      })
    })

    it('keeps sync, has-entry and /ipfs/ on by default and turns each off by environment', async () => {
      const { pinning, calls } = recordingPinning()
      await withHandler({ pinning }, async (base) => {
        assert.equal((await post(`${base}/pinning/sync`, { dbAddress: fakeAddress('zdpuA') })).status, 200)
        assert.equal((await post(`${base}/pinning/has-entry`, { dbAddress: fakeAddress('zdpuA'), entryHash: 'zdpuE' })).status, 200)
        await fetch(`${base}/ipfs/bafkqaaa`)
      })
      assert.equal(calls.syncDatabase.length, 1)
      assert.equal(calls.hasEntry.length, 1)
      assert.equal(calls.streamPinnedCid.length, 1)

      process.env.RELAY_PINNING_SYNC = 'off'
      process.env.RELAY_PINNING_HAS_ENTRY = 'false'
      process.env.RELAY_IPFS_GATEWAY = '0'
      const off = recordingPinning()
      await withHandler({ pinning: off.pinning }, async (base) => {
        for (const res of [
          await post(`${base}/pinning/sync`, { dbAddress: fakeAddress('zdpuA') }),
          await post(`${base}/pinning/has-entry`, { dbAddress: fakeAddress('zdpuA'), entryHash: 'zdpuE' }),
          await fetch(`${base}/ipfs/bafkqaaa`),
        ]) {
          assert.equal(res.status, 404)
          assert.equal((await res.json()).code, 'route_disabled')
        }
        assert.equal((await fetch(`${base}/health`)).status, 200, 'health stays up')
      })
      assert.equal(off.calls.syncDatabase.length + off.calls.hasEntry.length + off.calls.streamPinnedCid.length, 0)
    })

    it('lets the routes option override the environment', async () => {
      process.env.RELAY_PINNING_SYNC = 'off'
      const { pinning, calls } = recordingPinning()
      await withHandler({ pinning, routes: { sync: true, ipfsGateway: false } }, async (base) => {
        assert.equal((await post(`${base}/pinning/sync`, { dbAddress: fakeAddress('zdpuA') })).status, 200)
        assert.equal((await fetch(`${base}/ipfs/bafkqaaa`)).status, 404)
      })
      assert.equal(calls.syncDatabase.length, 1)
      assert.equal(calls.streamPinnedCid.length, 0)
    })

    it('listens on loopback by default, and where METRICS_HOST says', async () => {
      const server = new exports.PinningHttpServer({ port: 0 })
      const srv = await server.start()
      try {
        assert.equal(srv.address().address, '127.0.0.1')
      } finally {
        await server.stop()
      }
      assert.equal(exports.httpListenHostFromEnv(), '127.0.0.1')
      process.env.METRICS_HOST = '0.0.0.0'
      assert.equal(exports.httpListenHostFromEnv(), '0.0.0.0')
    })
  })
})
