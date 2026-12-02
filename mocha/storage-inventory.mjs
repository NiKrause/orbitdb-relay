import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { MemoryDatastore } from 'datastore-core'
import { LevelDatastore } from 'datastore-level'

describe('Storage inventory', function () {
  this.timeout(60000)

  let StorageInventory
  let inventoryKeys

  before(async () => {
    const mod = await import('../dist/services/storage-inventory.js')
    StorageInventory = mod.StorageInventory
    inventoryKeys = mod.inventoryKeys
  })

  /** Flush synchronously so assertions do not race the interval. */
  const make = (datastore, now) => new StorageInventory({ datastore, flushIntervalMs: 0, now })

  describe('recording', () => {
    it('keeps first-seen and moves last-access', async () => {
      let t = 0
      const clock = () => new Date(Date.UTC(2026, 0, 1, 0, 0, t))
      const inv = make(new MemoryDatastore(), clock)
      await inv.load()

      t = 1
      const first = inv.recordDatabase('/orbitdb/zdpuA', { origin: 'pubsub' })
      t = 30
      const later = inv.recordDatabase('/orbitdb/zdpuA')

      assert.equal(later.firstSeenAt, first.firstSeenAt, 'first-seen is not moved')
      assert.notEqual(later.lastAccessAt, first.lastAccessAt)
      assert.equal(later.lastAccessAt, '2026-01-01T00:00:30.000Z')
      await inv.stop()
    })

    it('keeps the origin it was first recorded with', async () => {
      const inv = make(new MemoryDatastore())
      await inv.load()
      inv.recordDatabase('/orbitdb/a', { origin: 'pinning-sync' })
      // A later pubsub-driven sync of the same database must not relabel it.
      const after = inv.recordDatabase('/orbitdb/a', { origin: 'pubsub' })
      assert.equal(after.origin, 'pinning-sync')
      await inv.stop()
    })

    it('defaults the origin to unknown rather than guessing', async () => {
      const inv = make(new MemoryDatastore())
      await inv.load()
      assert.equal(inv.recordDatabase('/orbitdb/a').origin, 'unknown')
      await inv.stop()
    })

    it('does not let an empty scan erase a positive entry count', async () => {
      const inv = make(new MemoryDatastore())
      await inv.load()
      inv.recordDatabase('/orbitdb/a', { entryCount: 7 })
      assert.equal(inv.recordDatabase('/orbitdb/a', { entryCount: 0 }).entryCount, 7)
      assert.equal(inv.recordDatabase('/orbitdb/a', { entryCount: null }).entryCount, 7)
      assert.equal(inv.recordDatabase('/orbitdb/a', { entryCount: 9 }).entryCount, 9)
      await inv.stop()
    })

    it('records a media CID as known, then as pinned, without moving first-seen', async () => {
      let t = 0
      const inv = make(new MemoryDatastore(), () => new Date(Date.UTC(2026, 0, 1, 0, 0, t)))
      await inv.load()

      t = 5
      const queued = inv.recordMedia('bafyMedia', { dbAddress: '/orbitdb/a' })
      assert.equal(queued.pinnedAt, null, 'known but not pinned yet')

      t = 11
      const pinned = inv.recordMedia('bafyMedia', { dbAddress: '/orbitdb/a', pinned: true })
      assert.equal(pinned.firstSeenAt, queued.firstSeenAt)
      assert.equal(pinned.pinnedAt, '2026-01-01T00:00:11.000Z')

      // A repeat pin does not move the pinned time either.
      t = 40
      assert.equal(inv.recordMedia('bafyMedia', { pinned: true }).pinnedAt, '2026-01-01T00:00:11.000Z')
      await inv.stop()
    })

    it('counts a database’s media once, not once per sighting', async () => {
      const inv = make(new MemoryDatastore())
      await inv.load()
      inv.recordDatabase('/orbitdb/a')
      inv.recordMedia('bafy1', { dbAddress: '/orbitdb/a' })
      inv.recordMedia('bafy1', { dbAddress: '/orbitdb/a', pinned: true })
      inv.recordMedia('bafy2', { dbAddress: '/orbitdb/a', pinned: true })
      assert.equal(inv.getDatabase('/orbitdb/a').mediaCount, 2)
      await inv.stop()
    })
  })

  describe('durability', () => {
    it('is still there after a restart, which is the whole point', async () => {
      const dir = await mkdtemp(join(tmpdir(), 'relay-inventory-'))
      try {
        const open = async () => {
          const ds = new LevelDatastore(join(dir, 'data'))
          await ds.open()
          return ds
        }

        let ds = await open()
        let inv = make(ds, () => new Date(Date.UTC(2026, 0, 1)))
        await inv.load()
        inv.recordDatabase('/orbitdb/zdpuSurvivor', { origin: 'pinning-sync', entryCount: 3 })
        inv.recordMedia('bafySurvivor', { dbAddress: '/orbitdb/zdpuSurvivor', pinned: true })
        await inv.stop()
        await ds.close()

        // A different process would see exactly this: the blocks are still
        // pinned on disk, and now the relay can still say what they are.
        ds = await open()
        inv = make(ds)
        await inv.load()

        const db = inv.getDatabase('/orbitdb/zdpuSurvivor')
        assert.ok(db, 'database record survived')
        assert.equal(db.origin, 'pinning-sync')
        assert.equal(db.entryCount, 3)
        assert.equal(db.firstSeenAt, '2026-01-01T00:00:00.000Z')
        assert.equal(db.mediaCount, 1)

        const media = inv.getMedia('bafySurvivor')
        assert.ok(media, 'media record survived')
        assert.equal(media.pinnedAt, '2026-01-01T00:00:00.000Z')
        assert.equal(media.dbAddress, '/orbitdb/zdpuSurvivor')

        assert.equal(inv.summary().databases, 1)
        assert.equal(inv.summary().pinnedMediaCids, 1)
        await inv.stop()
        await ds.close()
      } finally {
        await rm(dir, { recursive: true, force: true })
      }
    })

    it('stores an OrbitDB address as one key, slashes and all', async () => {
      const ds = new MemoryDatastore()
      const inv = make(ds)
      await inv.load()
      // Two addresses that differ only below a slash must not collide, and a
      // Key must not read the address as a path.
      inv.recordDatabase('/orbitdb/zdpuA/posts')
      inv.recordDatabase('/orbitdb/zdpuA/comments')
      await inv.flush()

      const keys = []
      for await (const entry of ds.query({ prefix: inventoryKeys.DB_PREFIX })) keys.push(entry.key.toString())
      assert.equal(keys.length, 2)
      for (const key of keys) {
        const segments = key.slice(inventoryKeys.DB_PREFIX.length + 1)
        assert.ok(!segments.includes('/'), `one key per record, got ${key}`)
      }
      assert.equal(inv.listDatabases().total, 2)
      await inv.stop()
    })

    it('skips an unreadable record instead of refusing to start', async () => {
      const ds = new MemoryDatastore()
      await ds.put(inventoryKeys.dbKey('/orbitdb/good'), new TextEncoder().encode(
        JSON.stringify({ address: '/orbitdb/good', firstSeenAt: '2026-01-01T00:00:00.000Z' }),
      ))
      await ds.put(inventoryKeys.dbKey('/orbitdb/corrupt'), new TextEncoder().encode('{not json'))
      await ds.put(inventoryKeys.dbKey('/orbitdb/wrongshape'), new TextEncoder().encode('{"nope":1}'))

      const inv = make(ds)
      await inv.load()
      assert.ok(inv.getDatabase('/orbitdb/good'))
      assert.equal(inv.getDatabase('/orbitdb/corrupt'), null)
      assert.equal(inv.getDatabase('/orbitdb/wrongshape'), null)
      assert.equal(inv.summary().databases, 1)
      await inv.stop()
    })

    it('retries a failed write rather than losing it', async () => {
      const ds = new MemoryDatastore()
      let fail = true
      const failing = {
        ...ds,
        query: ds.query.bind(ds),
        get: ds.get.bind(ds),
        put: async (k, v) => {
          if (fail) throw new Error('disk full')
          return ds.put(k, v)
        },
      }
      const inv = make(failing)
      await inv.load()
      inv.recordDatabase('/orbitdb/a')
      await assert.rejects(() => inv.flush(), /disk full/)
      assert.equal(inv.summary().pendingWrites, 1, 'still pending after the failure')

      fail = false
      await inv.flush()
      assert.equal(inv.summary().pendingWrites, 0)
      const keys = []
      for await (const entry of ds.query({ prefix: inventoryKeys.DB_PREFIX })) keys.push(entry.key.toString())
      assert.equal(keys.length, 1)
      await inv.stop()
    })
  })

  describe('listing', () => {
    it('pages through without repeating or dropping a record', async () => {
      let t = 0
      const inv = make(new MemoryDatastore(), () => new Date(Date.UTC(2026, 0, 1, 0, 0, t)))
      await inv.load()
      for (let i = 0; i < 25; i++) {
        t = i
        inv.recordDatabase(`/orbitdb/db-${String(i).padStart(2, '0')}`)
      }

      const seen = []
      let cursor
      let pages = 0
      do {
        const page = inv.listDatabases({ cursor, limit: 10 })
        assert.equal(page.total, 25)
        seen.push(...page.records.map((r) => r.address))
        cursor = page.nextCursor
        pages++
        assert.ok(pages < 10, 'pagination terminates')
      } while (cursor != null)

      assert.equal(seen.length, 25)
      assert.equal(new Set(seen).size, 25, 'no repeats')
      await inv.stop()
    })

    it('lists most recently accessed first', async () => {
      let t = 0
      const inv = make(new MemoryDatastore(), () => new Date(Date.UTC(2026, 0, 1, 0, 0, t)))
      await inv.load()
      t = 1
      inv.recordDatabase('/orbitdb/old')
      t = 2
      inv.recordDatabase('/orbitdb/new')
      t = 3
      inv.recordDatabase('/orbitdb/old')

      assert.deepEqual(
        inv.listDatabases().records.map((r) => r.address),
        ['/orbitdb/old', '/orbitdb/new'],
      )
      await inv.stop()
    })

    it('summarises what is held', async () => {
      let t = 0
      const inv = make(new MemoryDatastore(), () => new Date(Date.UTC(2026, 0, 1, 0, 0, t)))
      await inv.load()
      t = 10
      inv.recordDatabase('/orbitdb/a')
      t = 20
      inv.recordDatabase('/orbitdb/b')
      inv.recordMedia('bafy1', { pinned: true })
      inv.recordMedia('bafy2')

      const summary = inv.summary()
      assert.equal(summary.databases, 2)
      assert.equal(summary.mediaCids, 2)
      assert.equal(summary.pinnedMediaCids, 1, 'known-but-not-pinned is not counted as pinned')
      assert.equal(summary.oldestDatabaseSeenAt, '2026-01-01T00:00:10.000Z')
      assert.equal(summary.newestDatabaseSeenAt, '2026-01-01T00:00:20.000Z')
      await inv.stop()
    })

    it('starts over on a cursor it cannot place, rather than throwing', async () => {
      const inv = make(new MemoryDatastore())
      await inv.load()
      inv.recordDatabase('/orbitdb/a')
      const page = inv.listDatabases({ cursor: 'bm90LWEtcmVhbC1jdXJzb3I' })
      assert.equal(page.records.length, 1)
      await inv.stop()
    })
  })
})
