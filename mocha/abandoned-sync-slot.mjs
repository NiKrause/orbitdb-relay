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
 * Databases announced by somebody who left before the relay had what it needs
 * to open them, with a running relay and gossipsub's own view of who is
 * subscribed. Each used to hold one of the sync queue's two slots for 30 s and
 * more, so four of them kept the next app's database waiting for about a
 * minute. The rules themselves are in `mocha/orbitdb-sync-queue.mjs`.
 */

const ADDRESS_BOOKS = '@le-space/orbitdb-access-controller-decontact'

const encode = (value) => Block.encode({ value, codec: dagCbor, hasher: sha256 })
const orbitdbAddress = (cid) => `/orbitdb/${cid.toString(base58btc)}`

/** An address as OrbitDB makes them, of a manifest nobody has. */
const addressNobodyHas = async (name) => orbitdbAddress((await encode({ name, made: 'up' })).cid)

/** The manifest of an address book whose access rules nobody has. */
const manifestWithoutRules = async (name) => {
  const type = 'decontact-address-book'
  const rules = await encode({ type, owner: `did:key:made-up-${name}` })
  return await encode({
    name: `/myAddressBook/${name}`,
    type: 'documents',
    accessController: `/${type}/${rules.cid.toString(base58btc)}`,
  })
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

  /**
   * A visitor announces the databases of `announce(visitor)`, more than there
   * are slots, and leaves once `mayLeave(relay)`. The next app's database must
   * then be held at once.
   */
  const nextAppIsServed = async (
    label,
    { announce, mayLeave = async () => true, accessControllers, leavesTheirTopics = false },
  ) => {
    const wsPort = 38101 + Math.floor(Math.random() * 900)
    // How often the relay looks which topics it may leave; read as it starts.
    const leaveMs = process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS
    process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS = '500'
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, label, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
      accessControllers,
    })
    const replication = relay.libp2p.services.orbitdbReplication
    const queue = () => replication.createPinningHttpHandlers().getStats().syncQueue
    /** What the relay itself is subscribed to, as gossipsub has it. */
    const relayTopics = () => relay.libp2p.services.pubsub.getTopics()
    let visitor
    let app
    try {
      visitor = await createHeliaNode()
      const gone = await announce(visitor)
      for (const topic of gone) visitor.libp2p.services.pubsub.subscribe(topic)
      await visitor.libp2p.dial(relay.relayAddr)
      await waitFor(() => queue().active === 2 && queue().waiting === 2, 20000, 50)
      // The relay subscribes to a topic as it begins the sync.
      assert.equal(gone.filter((topic) => relayTopics().includes(topic)).length, 2)
      await waitFor(() => mayLeave(relay), 20000, 50)
      await visitor.ipfs.stop()
      await visitor.libp2p.stop()

      app = await createClient(join(tempRoot, label, 'app'))
      const db = await app.orbitdb.open(`new-book-${Date.now()}`, { type: 'events' })
      await db.add({ text: 'written by the next app' })
      await app.libp2p.dial(relay.relayAddr)

      // Far less than the 30 s OrbitDB asks for one block.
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

      if (leavesTheirTopics) {
        // The syncs that gave their slots back run on until OrbitDB stops
        // asking, about 30 s. The relay then leaves their topics: nobody is
        // on them. It stays on the one of the app's database, which OrbitDB
        // is subscribed to: gossipsub keeps no count of who asked.
        await waitFor(() => gone.every((topic) => !relayTopics().includes(topic)), 90000, 200).catch((error) => {
          throw new Error(`the relay is still subscribed for the visitor: ${error.message}; ${JSON.stringify(queue())}`)
        })
        const after = queue()
        assert.deepEqual([after.detached, after.awaitedTopics, after.handedBackSyncs], [0, 0, 2])
        assert.ok(relayTopics().includes(db.address), 'the relay left the topic of a database it holds open')
        // And still gets what the app writes.
        await db.add({ text: 'written after the relay left the other topics' })
        await waitFor(async () => (await service.pinnedOpenDatabases.get(db.address)?.all())?.length === 2, 20000, 100)
      }
    } finally {
      if (leaveMs === undefined) delete process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS
      else process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS = leaveMs
      if (app) await stopClient(app)
      if (visitor) await visitor.libp2p.stop()
      await closeRelayServiceNode(relay)
    }
  }

  const NAMES = ['one', 'two', 'three', 'four']

  it('are free for the next app, and their topics are left once their syncs have ended', async () => {
    await nextAppIsServed('no-manifest', {
      announce: () => Promise.all(NAMES.map(addressNobodyHas)),
      leavesTheirTopics: true,
    })
  })

  it('are free for the next app when the relay got the manifests, but not the access rules', async () => {
    const { loadAccessControllers } = await import('../dist/access/configured-access-controllers.js')
    const manifests = await Promise.all(NAMES.map(manifestWithoutRules))
    await nextAppIsServed('no-access-rules', {
      // The relay knows the controller, so OrbitDB asks for its block.
      accessControllers: await loadAccessControllers([ADDRESS_BOOKS]),
      announce: async (visitor) => {
        for (const { cid, bytes } of manifests) await visitor.ipfs.blockstore.put(cid, bytes)
        return manifests.map(({ cid }) => orbitdbAddress(cid))
      },
      mayLeave: async (relay) => {
        for (const { cid } of manifests) {
          if (!(await relay.storage.blockstore.has(cid))) return false
        }
        return true
      },
    })
  })
})
