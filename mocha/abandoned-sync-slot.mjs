import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import * as Block from 'multiformats/block'
import * as dagCbor from '@ipld/dag-cbor'
import { base58btc } from 'multiformats/bases/base58'
import { sha256 } from 'multiformats/hashes/sha2'

import {
  closeRelayServiceNode,
  createClient,
  createHeliaNode,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * Databases announced by somebody who left before the relay had their
 * manifests, with a running relay and gossipsub's own view of who is
 * subscribed. Each used to hold one of the sync queue's two slots for about
 * 35 s, so four of them kept the next app's database waiting for over a
 * minute. The rules themselves are in `mocha/orbitdb-sync-queue.mjs`.
 */

/** An address as OrbitDB makes them, of a manifest nobody has. */
const addressNobodyHas = async (name) => {
  const { cid } = await Block.encode({ value: { name, made: 'up' }, codec: dagCbor, hasher: sha256 })
  return `/orbitdb/${cid.toString(base58btc)}`
}

describe('the sync slots of databases whose announcer left', function () {
  this.timeout(180000)

  let tempRoot
  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'abandoned-sync-slot-'))
  })
  after(async () => {
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('are free for the next app', async () => {
    const wsPort = 38101 + Math.floor(Math.random() * 900)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const replication = relay.libp2p.services.orbitdbReplication
    const queue = () => replication.createPinningHttpHandlers().getStats().syncQueue
    let visitor
    let app
    try {
      visitor = await createHeliaNode()
      const gone = await Promise.all(['one', 'two', 'three', 'four'].map(addressNobodyHas))
      for (const topic of gone) visitor.libp2p.services.pubsub.subscribe(topic)
      await visitor.libp2p.dial(relay.relayAddr)
      await waitFor(() => queue().active === 2 && queue().waiting === 2, 20000, 50)
      await visitor.ipfs.stop()
      await visitor.libp2p.stop()

      app = await createClient(join(tempRoot, 'app'))
      const db = await app.orbitdb.open(`new-book-${Date.now()}`, { type: 'events' })
      await db.add({ text: 'written by the next app' })
      await app.libp2p.dial(relay.relayAddr)

      // Far less than the 30 s OrbitDB asks for one manifest.
      const service = replication.databaseService
      await waitFor(async () => {
        const open = service.pinnedOpenDatabases.get(db.address)
        return open != null && (await open.all()).length === 1
      }, 20000, 100).catch((error) => {
        throw new Error(`the relay does not hold the app's database: ${error.message}; ${JSON.stringify(queue())}`)
      })
      const { activeTopics, cooldownTopics, timedOutSyncs } = queue()
      assert.deepEqual(activeTopics.filter(({ topic }) => gone.includes(topic)), [])
      assert.deepEqual([cooldownTopics, timedOutSyncs], [0, 0])
    } finally {
      if (app) await stopClient(app)
      if (visitor) await visitor.libp2p.stop()
      await closeRelayServiceNode(relay)
    }
  })
})
