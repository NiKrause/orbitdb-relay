import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'

import { multiaddr } from '@multiformats/multiaddr'

import { createClient, stopClient, waitFor } from './lib/relay-replication-harness.mjs'
import { forkRelay } from './lib/relay-child.mjs'

/**
 * Two relays that are connected to each other, between real nodes on
 * 127.0.0.1. Relay O is the one an app wrote to; relay N is the other one.
 *
 * A relay gets a database from a peer relay when an app that reaches it asks
 * for that database, and gives a peer relay a database it holds. It does not
 * take a database because a peer relay has it.
 *
 * Each relay runs in a process of its own (`lib/relay-child.mjs`).
 *
 * The apps here opened the database before they come to the second relay, as
 * a contact's app has: a relay learns that an app wants a database from the
 * app's subscription to its topic, and an app subscribes once it has opened
 * the database.
 */

describe('relays connected to each other', function () {
  // Each step builds on the ones before. The waits are for something that has
  // to happen, so they end as soon as it does; they are long only so that a
  // loaded machine is not taken for a broken relay. A step that fails skips
  // the steps after it, which would only fail for the same reason.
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
  let alice
  let bob
  let carol
  let dave
  /** Alice's card: Bob and Carol have it. */
  let address
  /** Alice's notes: Dave has them, and nobody asks relay N for them before he does. */
  let notes

  const startRelay = async (name, offset) =>
    await forkRelay({
      storageDir: join(tempRoot, name),
      wsPort: basePort + offset,
      tcpPort: basePort + offset + 1,
      peerRelays: {},
    })
  const peersOf = (client) =>
    Array.from(new Set(client.libp2p.getConnections().map((connection) => connection.remotePeer.toString())))
  const entriesOf = async (client) => (await client.db.all()).length
  /** An app that opened a database through relay O, and then went away. */
  const createContact = async (name, dbAddress = address) => {
    const client = await createClient(join(tempRoot, name))
    await client.libp2p.dial(multiaddr(o.addr))
    client.db = await client.orbitdb.open(dbAddress)
    await waitFor(async () => (await entriesOf(client)) === 1, 120000)
    await client.libp2p.hangUp(multiaddr(`/p2p/${o.peerId}`))
    await waitFor(() => peersOf(client).length === 0, 20000)
    return client
  }

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'peer-relays-'))
    basePort = 28500 + Math.floor(Math.random() * 1000)
    o = await startRelay('relay-o', 0)
    n = await startRelay('relay-n', 2)

    alice = await createClient(join(tempRoot, 'alice'))
    await alice.libp2p.dial(multiaddr(o.addr))
    // Alice writes once relay O has opened the database and subscribed to it.
    // Written earlier, the entry reaches O only by the heads exchange that O's
    // subscription starts, and on a loaded machine O's sync pass could end
    // before it; nothing would bring the entry again, and every step after
    // this one failed for that reason alone.
    const oSubscribed = (db) =>
      waitFor(() => alice.libp2p.services.pubsub.getSubscribers(db.address).some((peer) => peer.toString() === o.peerId), 120000)
    alice.db = await alice.orbitdb.open('card', { type: 'events' })
    await oSubscribed(alice.db)
    await alice.db.add({ name: 'Alice', version: 1 })
    address = alice.db.address
    alice.notes = await alice.orbitdb.open('notes', { type: 'events' })
    await oSubscribed(alice.notes)
    await alice.notes.add({ note: 'first' })
    notes = alice.notes.address
  })

  after(async () => {
    for (const client of [alice, bob, carol, dave]) if (client) await stopClient(client)
    await o?.stop()
    await n?.stop()
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('a peer that is not a relay is served as before: its database is taken over pubsub alone', async () => {
    await waitFor(async () => (await o.state(address)).entries === 1, 120000)
    // Bob and Carol are Alice's contacts. Both have her card as it is now,
    // and both are away when she changes it.
    bob = await createContact('bob')
    carol = await createContact('carol')
    await waitFor(async () => (await o.state(notes)).entries === 1, 120000)
    dave = await createContact('dave', notes)
    await alice.db.add({ name: 'Alice', version: 2 })
    await alice.notes.add({ note: 'second' })
    await waitFor(async () => (await o.state(address)).entries === 2, 120000)
    await waitFor(async () => (await o.state(notes)).entries === 2, 120000)
  })

  it('not connected: a database on one relay is not on the other', async () => {
    const state = await n.state(address)
    assert.deepEqual(state.connections, [])
    assert.equal(state.holdsOpen, false)
    assert.equal(state.hasManifest, false)
    assert.equal(state.holdsOnDisk, false)

    // Bob comes back on a network that reaches relay N alone: he has the card
    // as far as he had it, and her change does not arrive.
    await bob.libp2p.dial(multiaddr(n.addr))
    await waitFor(async () => (await n.state(address)).entries === 1, 120000)
    await delay(5000)
    assert.equal(await entriesOf(bob), 1)
    assert.equal((await n.state(address)).entries, 1)
    await bob.libp2p.hangUp(multiaddr(`/p2p/${n.peerId}`))
  })

  it('connected, nobody asks: the second relay does not take the database', async () => {
    // O dials N: the relay that must not copy is the one that was dialled.
    await o.dial(n.addr)
    // N knows that O is subscribed to the notes, which is what used to make
    // it fetch the manifest and queue a sync.
    await waitFor(async () => (await n.state(notes)).subscribers.includes(o.peerId), 60000)
    const before = await n.state(notes)
    await delay(10000)

    const state = await n.state(notes)
    assert.deepEqual(state.connections, [o.peerId])
    assert.equal(state.hasManifest, false, 'N fetched the manifest of a database nobody asked it for')
    assert.equal(state.holdsOpen, false, 'N holds a database nobody asked it for')
    assert.equal(state.holdsOnDisk, false)
    assert.equal(state.syncOperations, before.syncOperations, 'N synced after a peer relay connected')
    assert.equal(state.syncedDatabases, 1, 'N holds more than the one database Bob brought')
  })

  it('connected: fetched from the peer relay when an app asks the second relay for it', async () => {
    // Dave has the notes as they were, and reaches relay N alone. N has
    // nothing of them; O holds them open.
    assert.equal(await entriesOf(dave), 1)
    await dave.libp2p.dial(multiaddr(n.addr))
    await waitFor(async () => (await entriesOf(dave)) === 2, 180000)
    await waitFor(async () => (await n.state(notes)).entries === 2, 120000)
    assert.deepEqual(peersOf(dave), [n.peerId], 'Dave reached somebody besides relay N')
  })

  it('connected: the database N holds for an app is brought up to date from the peer relay', async () => {
    // N has the card on disk as far as Bob had it; O is subscribed to it.
    await waitFor(async () => (await n.state(address)).entries === 2, 120000)
    await bob.libp2p.dial(multiaddr(n.addr))
    await waitFor(async () => (await entriesOf(bob)) === 2, 120000)
    assert.deepEqual(peersOf(bob), [n.peerId], 'Bob reached somebody besides relay N')
  })

  it('a later change passes from one relay to the other while both hold the database', async () => {
    await alice.db.add({ name: 'Alice', version: 3 })
    await waitFor(async () => (await n.state(address)).entries === 3, 120000)
    await waitFor(async () => (await entriesOf(bob)) === 3, 120000)
    assert.deepEqual(peersOf(bob), [n.peerId], 'Bob reached somebody besides relay N')
    assert.deepEqual(peersOf(alice), [o.peerId], 'Alice reached somebody besides relay O')
  })

  it('the first relay restarted, the database on its disk: a new relay gets it for an app', async () => {
    // Only relay O is left with the changes: Alice, Bob and relay N are gone.
    await stopClient(alice)
    alice = null
    await stopClient(bob)
    bob = null
    await n.stop()
    await o.stop()
    o = await startRelay('relay-o', 0)
    let state = await o.state(address)
    assert.equal(state.holdsOpen, false, 'the restarted relay has the database on disk, not open')
    assert.equal(state.holdsOnDisk, true)

    // Relay M never saw anything, and dials O.
    n = await startRelay('relay-m', 4)
    await n.dial(o.addr)
    await delay(3000)
    state = await o.state(address)
    assert.deepEqual(state.connections, [n.peerId])
    assert.equal(state.holdsOpen, false, 'O opened a database nobody asked for')

    // Carol has the card as it was before both changes, and reaches M alone.
    assert.equal(await entriesOf(carol), 1)
    await carol.libp2p.dial(multiaddr(n.addr))
    await waitFor(async () => (await entriesOf(carol)) === 3, 240000)
    // Carol's heads exchanges with M wait for M's open of the card and run
    // the moment it is open, so she can have the changes a few hundred ms
    // before M's sync has received them as an update and holds the card.
    await waitFor(async () => (await n.state(address)).entries === 3, 30000).catch(() => false)
    assert.equal((await n.state(address)).entries, 3)
    // M exchanges heads with O as soon as it has opened the card, so Carol
    // can have the changes a few seconds before O holds the card open.
    await waitFor(async () => (await o.state(address)).holdsOpen, 30000).catch(() => false)
    assert.equal((await o.state(address)).holdsOpen, true, 'O did not open the database for its peer relay')
    assert.deepEqual(peersOf(carol), [n.peerId], 'Carol reached somebody besides relay M')
  })
})
