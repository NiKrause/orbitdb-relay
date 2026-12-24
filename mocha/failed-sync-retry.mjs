import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { OrbitDBAccessController, parseAddress } from '@orbitdb/core'
import * as Block from 'multiformats/block'
import * as dagCbor from '@ipld/dag-cbor'
import { CID } from 'multiformats/cid'
import { base58btc } from 'multiformats/bases/base58'
import { sha256 } from 'multiformats/hashes/sha2'

import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * A sync that fails while the app is still there is tried again.
 *
 * Seen in pad's browser suite (`e2e/private-project.spec.js`, CI run
 * 50658843047 and a local run on 21.12.2026): a private project is an events
 * database whose access controller is an OrbitDB database, and that
 * database's own controller is `ipfs`, the owner's write set in one block.
 * The relay's open of the controller database failed with
 * `LoadBlockFailedError` for that block ("Want was aborted" after OrbitDB's
 * 30 s), and the sync gave up. Up to 0.12.4 a sync was started again only by
 * a new message or subscription on the topic; pad writes nothing more until
 * its user types, so the relay never held the project, although the browser
 * stayed connected and subscribed for minutes.
 *
 * Here the app withholds that block until the relay's first sync of the
 * database has failed, and sends nothing on the topic afterwards.
 *
 * Trying again is not enough by itself. The app's bitswap answered the
 * relay's want with "don't have" and keeps that want, as bitswap never sends
 * a cancel; when the block is put back, Helia announces it before storing it,
 * so the app looks for it, misses, and ignores every later want of the relay
 * for it. The relay therefore cancels a want it gave up on
 * (`src/services/bitswap-want-race.ts`), and its next sync is looked at
 * afresh.
 */

/** Every chunk of a Helia `blockstore.get`. */
const collect = async (chunks) => {
  const parts = []
  for await (const chunk of chunks) parts.push(chunk)
  return Buffer.concat(parts)
}

const decode = async (bytes) => (await Block.decode({ bytes, codec: dagCbor, hasher: sha256 })).value

/** The `/ipfs/` block of the access controller of `db`'s controller database. */
const controllerBlockOf = async (app, db) => {
  const controllerDb = CID.parse(parseAddress(db.access.address).hash, base58btc)
  const manifest = await decode(await collect(app.ipfs.blockstore.get(controllerDb)))
  assert.match(manifest.accessController, /^\/ipfs\//)
  return CID.parse(manifest.accessController.slice('/ipfs/'.length), base58btc)
}

describe('a sync that failed while an app is subscribed', function () {
  this.timeout(300000)

  let tempRoot
  let previousRetryMs

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'failed-sync-retry-'))
    previousRetryMs = process.env.RELAY_ORBITDB_SYNC_RETRY_MS
    // The first retry 2 s after the failure, instead of 5 s.
    process.env.RELAY_ORBITDB_SYNC_RETRY_MS = '2000'
  })

  after(async () => {
    if (previousRetryMs === undefined) delete process.env.RELAY_ORBITDB_SYNC_RETRY_MS
    else process.env.RELAY_ORBITDB_SYNC_RETRY_MS = previousRetryMs
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('is tried again once the access controller block can be had, with no new message on the topic', async () => {
    const wsPort = 39101 + Math.floor(Math.random() * 800)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const service = relay.libp2p.services.orbitdbReplication.databaseService
    let app
    try {
      app = await createClient(join(tempRoot, 'app'))
      // A private project as pad makes it: only its owner writes.
      const db = await app.orbitdb.open(`private-project-${Date.now()}`, {
        type: 'events',
        AccessController: OrbitDBAccessController({ write: [app.orbitdb.identity.id] }),
      })
      await db.add({ text: 'written before the relay saw the project' })

      // Withheld until the relay's first sync is over.
      const block = await controllerBlockOf(app, db)
      const bytes = await collect(app.ipfs.blockstore.get(block))
      for await (const _ of app.ipfs.pins.rm(block)) {} // eslint-disable-line no-unused-vars, no-empty
      await app.ipfs.blockstore.delete(block)
      assert.equal(await app.ipfs.blockstore.has(block), false)

      // Each sync of the project the relay runs, and how it ended.
      const attempts = []
      const sync = service.syncAllOrbitDBRecords.bind(service)
      service.syncAllOrbitDBRecords = async (address) => {
        if (address !== db.address) return await sync(address)
        const attempt = { startedAt: Date.now(), done: false }
        attempts.push(attempt)
        try {
          return await sync(address)
        } finally {
          attempt.done = true
        }
      }
      const held = async () => {
        const open = service.pinnedOpenDatabases.get(db.address)
        return open != null && (await open.all()).length === 1
      }

      await app.libp2p.dial(relay.relayAddr)
      await waitFor(() => attempts.some(({ done }) => done), 120000, 100)
      assert.equal(await held(), false, 'the relay holds the project although the block was withheld')
      assert.ok(service.pinningFailedSyncs >= 1, 'no sync failed while the block was withheld')

      // The app has the block again and sends nothing on the topic: no
      // message, no new subscription.
      await app.ipfs.blockstore.put(block, bytes)

      await waitFor(held, 90000, 500).catch((error) => {
        throw new Error(
          `the relay does not hold the project ${Math.round((Date.now() - attempts[0].startedAt) / 1000)} s after the first sync began; ` +
            `syncs of it: ${attempts.length}: ${error.message}`,
        )
      })
      assert.ok(attempts.length >= 2, `held after ${attempts.length} sync(s)`)
    } finally {
      if (app) await stopClient(app)
      await closeRelayServiceNode(relay)
    }
  })
})
