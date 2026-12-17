import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { OrbitDBAccessController } from '@orbitdb/core'

import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * Databases whose access controller is one shared OrbitDB database.
 *
 * OrbitDB opens an access-controller database once and hands the same
 * instance to every database that reads it; closing any of those databases
 * closes it (`access.close`). An app that keeps several books under one
 * access list does this on purpose.
 *
 * On a fresh relay, the app brings two such books at once. The relay syncs
 * them one after the other or side by side; each sync opens the shared
 * access-controller database and its own book. Both books have to arrive and
 * stay open, whichever sync finishes first.
 *
 * Found by a review on 8ed2151 (0.11.5), where one of the two books often
 * never opened on the relay: these tests fail there in 11 of 13 runs. They
 * pass since 0.12.0 (#119, books not lost when many apps arrive at once).
 * `SHARED_ACL_ROUNDS` runs each case more often.
 */

const ROUNDS = Number(process.env.SHARED_ACL_ROUNDS || 1)

describe('databases that read one shared access-controller database', function () {
  this.timeout(600000)

  let tempRoot

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'shared-access-controller-'))
  })

  after(async () => {
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  /** A book whose access controller is the database `<acl>`, as the other books'. */
  const openSharedBook = async (client, name, acl) =>
    await client.orbitdb.open(name, {
      type: 'events',
      AccessController: async (params) => await OrbitDBAccessController({ write: ['*'] })({ ...params, name: acl }),
    })

  const variants = [
    { connectFirst: false, identifyAsRelay: false },
    { connectFirst: true, identifyAsRelay: false },
    { connectFirst: false, identifyAsRelay: true },
    { connectFirst: true, identifyAsRelay: true },
  ]
  for (const { connectFirst, identifyAsRelay } of variants)
  for (let round = 0; round < ROUNDS; round++) {
    const how = `${connectFirst ? 'opened while connected' : 'written before connecting'}${identifyAsRelay ? ', identify as the relay CLI' : ''}`
    it(`both reach a fresh relay and stay open there (${how}, round ${round + 1})`, async () => {
      const wsPort = 36001 + Math.floor(Math.random() * 1000)
      const relay = await createRelayServiceNode({
        storageDir: join(tempRoot, `relay-${connectFirst}-${identifyAsRelay}-${round}`),
        wsPort,
        tcpPort: wsPort - 1,
        identifyAsRelay,
      })
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      const state = async (address) => {
        const db = service.pinnedOpenDatabases.get(address)
        return { open: db != null, entries: db != null ? (await db.all()).length : 0 }
      }
      let app
      try {
        app = await createClient(join(tempRoot, `app-${connectFirst}-${identifyAsRelay}-${round}`))
        const tag = `${connectFirst}-${identifyAsRelay}-${round}`
        if (connectFirst) await app.libp2p.dial(relay.relayAddr)
        const first = await openSharedBook(app, `shared-1-${tag}`, `shared-access-${tag}`)
        const second = await openSharedBook(app, `shared-2-${tag}`, `shared-access-${tag}`)
        assert.equal(first.access.address, second.access.address)
        await first.add({ name: 'one' })
        await second.add({ name: 'two' })

        if (!connectFirst) await app.libp2p.dial(relay.relayAddr)
        await waitFor(
          async () => {
            const states = await Promise.all([first, second].map((db) => state(db.address)))
            return states.every((each) => each.open && each.entries === 1)
          },
          120000,
          500,
        ).catch(async (error) => {
          const states = await Promise.all([first, second].map((db) => state(db.address)))
          throw new Error(`relay: ${JSON.stringify(states)}: ${error.message}`)
        })

        // Both still readable: neither's access-controller database was
        // closed under it by the other's sync.
        await first.add({ name: 'one', n: 2 })
        await second.add({ name: 'two', n: 2 })
        await waitFor(
          async () => {
            const states = await Promise.all([first, second].map((db) => state(db.address)))
            return states.every((each) => each.open && each.entries === 2)
          },
          60000,
          500,
        ).catch(async (error) => {
          const states = await Promise.all([first, second].map((db) => state(db.address)))
          throw new Error(`relay after a second entry each: ${JSON.stringify(states)}: ${error.message}`)
        })
      } finally {
        if (app) await stopClient(app)
        await closeRelayServiceNode(relay)
      }
    })
  }

  it('a book with entries keeps working after the relay looked at an empty one that reads the same access-controller database', async () => {
    const wsPort = 37001 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay-empty-reader'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const service = relay.libp2p.services.orbitdbReplication.databaseService
    const state = async (address) => {
      const db = service.pinnedOpenDatabases.get(address)
      return { open: db != null, entries: db != null ? (await db.all()).length : 0 }
    }
    let app
    try {
      app = await createClient(join(tempRoot, 'app-empty-reader'))
      const book = await openSharedBook(app, 'with-entries', 'shared-access-empty')
      await book.add({ name: 'one' })
      await app.libp2p.dial(relay.relayAddr)
      await waitFor(async () => (await state(book.address)).entries === 1, 120000, 500)

      // A second book under the same access list, with nothing in it yet. The
      // relay syncs it, finds nothing and closes it again.
      const empty = await openSharedBook(app, 'still-empty', 'shared-access-empty')
      const syncs = () => service.pinningSyncOperations
      const before = syncs()
      await service.syncAllOrbitDBRecords(empty.address)
      assert.ok(syncs() > before, 'no sync of the empty book ran')
      assert.equal((await state(empty.address)).open, false)
      // The shared access-controller database is still held open and
      // readable: closing the empty book did not close it.
      const aclDb = service.pinnedOpenDatabases.get(book.access.address)
      assert.ok(aclDb != null, 'the shared access-controller database is no longer held open')
      await aclDb.all()

      // The first book still takes new entries on the relay.
      await book.add({ name: 'one', n: 2 })
      await waitFor(async () => (await state(book.address)).entries === 2, 60000, 500).catch(async (error) => {
        throw new Error(`relay: ${JSON.stringify(await state(book.address))}: ${error.message}`)
      })
    } finally {
      if (app) await stopClient(app)
      await closeRelayServiceNode(relay)
    }
  })
})
