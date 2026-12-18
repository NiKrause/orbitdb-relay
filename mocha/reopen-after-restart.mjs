import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { IPFSAccessController } from '@orbitdb/core'
import { multiaddr } from '@multiformats/multiaddr'

import { createClient, stopClient, waitFor } from './lib/relay-replication-harness.mjs'
import { forkRelay } from './lib/relay-child.mjs'

/**
 * A relay that restarts with databases on its disk, and the apps that follow
 * them coming back (#130). After a start every database is closed. The relay
 * opens a followed one straight from disk, eight at a time, as it opens one
 * it closed for want of a follower. Before, each went through the sync queue,
 * two at a time and about 2.5 s each: 0.4 databases a second, 100 s for the
 * BOOKS here, hours for a relay with thousands.
 */
const BOOKS = 40
const BOOKS_PER_APP = 20
/** Well under the 100 s the sync queue took for BOOKS. */
const REOPEN_WITHIN_MS = 20000

const openBook = async (client, name) =>
  await client.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })

const peersOf = (client) => client.libp2p.getConnections().map((connection) => connection.remotePeer.toString())

for (const [label, options] of [
  ['closing off', {}],
  ['closing on', { heldOpen: { quietMs: 600000 } }],
]) {
  describe(`a relay restarted with ${BOOKS} databases on its disk (${label})`, function () {
    this.timeout(600000)

    let tempRoot
    let basePort
    let relay
    const apps = []
    const books = []
    let changed
    let reopenedInMs

    const startRelay = async () =>
      await forkRelay({
        storageDir: join(tempRoot, 'relay'),
        wsPort: basePort,
        tcpPort: basePort + 1,
        identifyAsRelay: true,
        ...options,
      })

    before(async () => {
      tempRoot = await mkdtemp(join(tmpdir(), 'reopen-after-restart-'))
      basePort = 30600 + Math.floor(Math.random() * 1000)
      relay = await startRelay()

      while (books.length < BOOKS) {
        const app = await createClient(join(tempRoot, `app-${apps.length}`))
        app.books = []
        apps.push(app)
        for (let count = 0; count < BOOKS_PER_APP && books.length < BOOKS; count++) {
          const db = await openBook(app, `book-${books.length}`)
          await db.add({ name: `contact ${books.length}` })
          app.books.push(db)
          books.push(db.address)
        }
        await app.libp2p.dial(multiaddr(relay.addr))
        await waitFor(async () => (await relay.usage()).heldOpen === books.length, 120000, 500)
      }

      // The apps go, the relay restarts, and one app writes meanwhile.
      for (const app of apps) {
        await app.libp2p.hangUp(multiaddr(`/p2p/${relay.peerId}`))
        await waitFor(() => !peersOf(app).includes(relay.peerId), 10000, 50)
      }
      await relay.stop()
      changed = apps[0].books[0]
      await changed.add({ name: 'written while the relay was down' })
      relay = await startRelay()
      assert.equal((await relay.usage()).heldOpen, 0, 'nothing is open after a start')

      // Everybody comes back at once.
      const t0 = Date.now()
      await Promise.all(apps.map((app) => app.libp2p.dial(multiaddr(relay.addr))))
      await waitFor(async () => (await relay.usage()).heldOpen === BOOKS, 120000, 200)
      reopenedInMs = Date.now() - t0
    })

    after(async () => {
      await Promise.all(apps.map((app) => stopClient(app)))
      await relay?.stop()
      if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
    })

    it(`holds every followed database open again within ${REOPEN_WITHIN_MS / 1000} s`, () => {
      assert.ok(
        reopenedInMs < REOPEN_WITHIN_MS,
        `${BOOKS} databases took ${reopenedInMs} ms; through the sync queue it was about 100 s`,
      )
    })

    it('opens them from disk, not through the sync queue', async () => {
      const state = await relay.state(books[1])
      assert.ok(state.syncOperations < BOOKS / 4, `${state.syncOperations} syncs for ${BOOKS} databases`)
    })

    it('gets the entry an app wrote while the relay was down', async () => {
      await waitFor(async () => (await relay.state(changed.address)).entries === 2, 30000, 200)
    })

    it('names every database again as one it holds (/pinning/databases)', async () => {
      const state = await relay.state(books[1])
      assert.ok(state.syncedDatabases >= BOOKS, `${state.syncedDatabases} of ${BOOKS}`)
    })
  })
}
