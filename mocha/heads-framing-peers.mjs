import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { IPFSAccessController } from '@orbitdb/core'

import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * The heads exchange between real nodes on 127.0.0.1 (orbitdb/orbitdb#1261).
 *
 * Alice and Bob write into the same database before they meet. When they do,
 * each takes the other's entry, and the log of each has two heads. Alice then
 * comes to the relay and sends it both heads, one after the other, which the
 * relay's stream hands over as one chunk: OrbitDB 4.0.4 alone fails on it with
 * `too many terminals` and the relay holds nothing. With the relay's framing
 * (src/services/orbitdb-heads-framing.ts) it holds both entries, and Carol,
 * who comes after Alice and Bob have gone, gets both from the relay.
 *
 * Carol's node reads heads framed as well, as an app with deContact's patch of
 * @orbitdb/core does: the relay sends her its two heads in the same way.
 */

const localOrbitDbDir = join(process.cwd(), 'orbitdb')

/** Make an app's node read heads one at a time, with the relay's own framing. */
const frameHeadsOf = (client, framing) => {
  const { libp2p } = client
  const handle = libp2p.handle.bind(libp2p)
  const dialProtocol = libp2p.dialProtocol.bind(libp2p)
  libp2p.handle = (protocols, handler, options) => {
    const list = Array.isArray(protocols) ? protocols : [protocols]
    return Promise.all(list.map((protocol) => handle(protocol, framing.withOrbitdbHeadsFraming(protocol, handler), options)))
  }
  libp2p.dialProtocol = async (peer, protocols, options) =>
    framing.frameDialedOrbitdbHeadsStream(await dialProtocol(peer, protocols, options), Array.isArray(protocols) ? protocols : [protocols])
}

const peersOf = (client) => new Set(client.libp2p.getConnections().map((connection) => connection.remotePeer.toString()))

describe('heads of a log written by two peers before they met', function () {
  this.timeout(180000)

  let tempRoot
  let framing

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'heads-framing-peers-'))
    framing = await import('../dist/services/orbitdb-heads-framing.js')
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('reach the relay together, and another peer gets both from it', async () => {
    const wsPort = 33001 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const service = relay.libp2p.services.orbitdbReplication.databaseService
    const open = (client) =>
      client.orbitdb.open('written-before-they-met', {
        type: 'events',
        AccessController: IPFSAccessController({ write: ['*'] }),
      })

    let alice
    let bob
    let carol
    try {
      alice = await createClient(join(tempRoot, 'alice'))
      bob = await createClient(join(tempRoot, 'bob'))

      // The same name and access controller make the same address, with no
      // network: each writes on their own.
      alice.db = await open(alice)
      bob.db = await open(bob)
      assert.equal(alice.db.address, bob.db.address)
      const address = alice.db.address
      await alice.db.add({ from: 'Alice' })
      await bob.db.add({ from: 'Bob' })

      // They meet, and each takes the other's entry.
      await alice.libp2p.dial(bob.libp2p.getMultiaddrs()[0])
      await waitFor(async () => (await alice.db.all()).length === 2 && (await bob.db.all()).length === 2, 60000)
      assert.equal((await alice.db.log.heads()).length, 2, 'two heads: neither entry is after the other')
      await stopClient(bob)
      bob = null
      await waitFor(() => peersOf(alice).size === 0, 10000)

      // Alice comes to the relay with both heads.
      await alice.libp2p.dial(relay.relayAddr)
      const relayEntries = async () => {
        const db = service.pinnedOpenDatabases.get(address)
        return db != null ? (await db.all()).length : 0
      }
      await waitFor(async () => (await relayEntries()) === 2, 45000).catch(async (error) => {
        throw new Error(`the relay holds ${await relayEntries()} of 2 entries: ${error.message}`)
      })
      await stopClient(alice)
      alice = null

      // Carol comes after both have gone.
      carol = await createClient(join(tempRoot, 'carol'))
      frameHeadsOf(carol, framing)
      await carol.libp2p.dial(relay.relayAddr)
      carol.db = await carol.orbitdb.open(address)
      await waitFor(async () => (await carol.db.all()).length === 2, 60000)
      assert.deepEqual(
        (await carol.db.all()).map((entry) => entry.value.from).sort(),
        ['Alice', 'Bob'],
      )
    } finally {
      for (const client of [alice, bob, carol]) {
        if (client) await stopClient(client)
      }
      await closeRelayServiceNode(relay)
    }
  })

  it('reach the relay on a stream the relay dials', async () => {
    const wsPort = 34001 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay-dials'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const service = relay.libp2p.services.orbitdbReplication.databaseService
    const open = (client) =>
      client.orbitdb.open('the-relay-dials', {
        type: 'events',
        AccessController: IPFSAccessController({ write: ['*'] }),
      })
    const relayEntries = async (address) => {
      const db = service.pinnedOpenDatabases.get(address)
      return db != null ? (await db.all()).length : 0
    }

    let alice
    let bob
    let dave
    try {
      alice = await createClient(join(tempRoot, 'alice-dials'))
      bob = await createClient(join(tempRoot, 'bob-dials'))
      dave = await createClient(join(tempRoot, 'dave-dials'))
      alice.db = await open(alice)
      bob.db = await open(bob)
      dave.db = await open(dave)
      const address = alice.db.address
      await alice.db.add({ from: 'Alice' })
      await bob.db.add({ from: 'Bob' })
      await dave.db.add({ from: 'Dave' })

      // Alice and Bob meet: Alice's log has two heads.
      await alice.libp2p.dial(bob.libp2p.getMultiaddrs()[0])
      await waitFor(async () => (await alice.db.all()).length === 2, 60000)
      assert.equal((await alice.db.log.heads()).length, 2)
      await stopClient(bob)
      bob = null
      await waitFor(() => peersOf(alice).size === 0, 10000)

      // Dave brings his entry first, so the relay holds the database open.
      await dave.libp2p.dial(relay.relayAddr)
      await waitFor(async () => (await relayEntries(address)) === 1, 45000)
      await stopClient(dave)
      dave = null

      // Alice starts no heads exchange herself: her heads reach the relay only
      // on the stream the relay dials when it sees her subscribe.
      const dialProtocol = alice.libp2p.dialProtocol.bind(alice.libp2p)
      alice.libp2p.dialProtocol = async (peer, protocols, options) => {
        const list = Array.isArray(protocols) ? protocols : [protocols]
        if (list.some((protocol) => protocol.startsWith('/orbitdb/heads/'))) {
          throw Object.assign(new Error('not from this side'), { name: 'UnsupportedProtocolError' })
        }
        return dialProtocol(peer, protocols, options)
      }
      await alice.libp2p.dial(relay.relayAddr)
      await waitFor(async () => (await relayEntries(address)) === 3, 45000).catch(async (error) => {
        throw new Error(`the relay holds ${await relayEntries(address)} of 3 entries: ${error.message}`)
      })
    } finally {
      for (const client of [alice, bob, dave]) {
        if (client) await stopClient(client)
      }
      await closeRelayServiceNode(relay)
    }
  })
})
