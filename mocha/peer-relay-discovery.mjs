import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'

import { multiaddr } from '@multiformats/multiaddr'

import { createClient, stopClient, waitFor } from './lib/relay-replication-harness.mjs'
import { forkRelay } from './lib/relay-child.mjs'

/**
 * Relays that find each other on the pubsub discovery topic (#117, stage 1),
 * each in a process of its own, on 127.0.0.1.
 *
 * Relays publish their addresses on the discovery topic, and so does an app.
 * An app connected to two relays carries each relay's record to the other.
 * Before stage 1 that was all: libp2p keeps a discovered peer in its peer
 * store and dials nobody. Now a relay that watches the topic dials the other
 * and keeps it as a peer relay, and a database only one of them holds reaches
 * an app on the other.
 *
 * Relay X publishes on the topic and does not watch it: the control.
 */

const TOPIC = 'todo._peer-discovery._p2p._pubsub'

describe('relays that find each other on the discovery topic', function () {
  this.timeout(600000)
  let failed = null
  beforeEach(function () {
    if (failed) this.skip()
  })
  afterEach(function () {
    if (this.currentTest?.state === 'failed') failed = this.currentTest.title
  })

  let tempRoot
  let basePort
  let o
  let n
  let x
  let carol
  let alice
  let bob
  let address

  const watching = { sightingTopics: [TOPIC], addressFilter: 'any', maintainMs: 2000 }
  const startRelay = async (name, offset, peerRelays) =>
    await forkRelay({
      storageDir: join(tempRoot, name),
      wsPort: basePort + offset,
      tcpPort: basePort + offset + 1,
      discoveryTopics: [TOPIC],
      peerRelays,
    })
  const peersOf = (client) =>
    Array.from(new Set(client.libp2p.getConnections().map((connection) => connection.remotePeer.toString())))
  const connectionsOf = async (relay) => await relay.connections()

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'peer-relay-discovery-'))
    basePort = 29600 + Math.floor(Math.random() * 1000)
    o = await startRelay('relay-o', 0, watching)
    n = await startRelay('relay-n', 2, watching)
    x = await startRelay('relay-x', 4, { addressFilter: 'any' })
  })

  after(async () => {
    for (const client of [carol, alice, bob]) if (client) await stopClient(client)
    for (const relay of [o, n, x]) await relay?.stop()
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('not connected before anybody carries their records', async () => {
    await delay(3000)
    assert.ok(!(await connectionsOf(o)).includes(n.peerId))
    assert.equal((await o.peerRelays()).sighted, 0)
  })

  it('an app on the topic, connected to all three: the two that watch it connect, the control does not', async () => {
    // Carol opens no database: she only carries the records.
    carol = await createClient(join(tempRoot, 'carol'))
    for (const relay of [o, n, x]) await carol.libp2p.dial(multiaddr(relay.addr))
    await waitFor(async () => (await connectionsOf(o)).includes(n.peerId), 60000)
    await waitFor(async () => (await o.peerRelays()).recognised >= 1 && (await n.peerRelays()).recognised >= 1, 30000)
    // N and X (and Carol, whose 127.0.0.1 address the test lets through; she
    // is dialled, says she is no relay, and loses the place).
    await waitFor(async () => (await o.peerRelays()).sighted >= 2, 30000)
    // Whichever dialled first holds the place; the other recognises it.
    const places = (await o.peerRelays()).connected + (await n.peerRelays()).connected
    assert.ok(places >= 1, 'neither holds a place for the other')

    // X watches nothing and dials nobody. O and N dial it, being a relay, and
    // keep it: X is connected to them because they chose it, not the other way.
    assert.equal((await x.peerRelays()).sighted, 0)
    assert.equal((await x.peerRelays()).connected, 0)
  })

  it('a database only O holds reaches an app that reaches N alone', async () => {
    alice = await createClient(join(tempRoot, 'alice'))
    await alice.libp2p.dial(multiaddr(o.addr))
    const db = await alice.orbitdb.open('card', { type: 'events' })
    await waitFor(() => alice.libp2p.services.pubsub.getSubscribers(db.address).some((p) => p.toString() === o.peerId), 120000)
    await db.add({ name: 'Alice', version: 1 })
    address = db.address
    await waitFor(async () => (await o.state(address)).entries === 1, 120000)

    // Bob, her contact, reads it through O and goes.
    bob = await createClient(join(tempRoot, 'bob'))
    await bob.libp2p.dial(multiaddr(o.addr))
    bob.db = await bob.orbitdb.open(address)
    await waitFor(async () => (await bob.db.all()).length === 1, 120000)
    await bob.libp2p.hangUp(multiaddr(`/p2p/${o.peerId}`))
    await waitFor(() => peersOf(bob).length === 0, 20000)

    // Alice changes her card twice, through O alone, and goes.
    await db.add({ name: 'Alice', version: 2 })
    await db.add({ name: 'Alice', version: 3 })
    await waitFor(async () => (await o.state(address)).entries === 3, 120000)
    await stopClient(alice)
    alice = null
    assert.equal((await n.state(address)).holdsOpen, false, 'N holds the card before anybody asked it')

    // Carol does not have the card: she cannot be the one who brings it.
    assert.equal((await carol.libp2p.services.pubsub.getTopics()).includes(address.toString()), false)

    await bob.libp2p.dial(multiaddr(n.addr))
    await waitFor(async () => (await bob.db.all()).length === 3, 120000)
    assert.deepEqual(peersOf(bob), [n.peerId], 'Bob reached somebody besides relay N')
    assert.equal((await n.state(address)).entries, 3)
  })
})
