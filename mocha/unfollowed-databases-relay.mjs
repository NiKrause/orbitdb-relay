import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'

import { IPFSAccessController, OrbitDBAccessController } from '@orbitdb/core'
import { multiaddr } from '@multiformats/multiaddr'

import { createClient, stopClient, waitFor } from './lib/relay-replication-harness.mjs'
import { forkRelay } from './lib/relay-child.mjs'

/**
 * A relay that closes the databases nobody connected follows
 * (`RELAY_HELD_OPEN_QUIET_MS`, `RELAY_HELD_OPEN_MAX`), between real nodes on
 * 127.0.0.1, each relay in a process of its own.
 *
 * In the terms of an address-book app: an address book is one database, and
 * its pubsub topic is its address. Alice writes her card into Bob's book, so
 * her app follows Bob's book. Bob's app follows its own book.
 *
 * How many databases: OTHER_BOOKS besides Bob's. A mocha run can carry a few
 * hundred (each one is opened by a real client and synced by the relay); the
 * 1,000 of a real relay are for the load test (`bench/held-open-load.mjs`).
 */
const OTHER_BOOKS = Number(process.env.UNFOLLOWED_TEST_DATABASES || 150)
/**
 * The other books come from several apps, each with this many. One app that
 * arrives with 150 books at once is more than a relay takes from one peer in
 * the time a test has, with or without the settings tested here.
 */
const BOOKS_PER_APP = 25
const QUIET_MS = 3000

const peersOf = (client) =>
  Array.from(new Set(client.libp2p.getConnections().map((connection) => connection.remotePeer.toString())))

const leave = async (client, relay) => {
  await client.libp2p.hangUp(multiaddr(`/p2p/${relay.peerId}`))
  await waitFor(() => !peersOf(client).includes(relay.peerId), 10000, 50)
}

/** A book anybody may write into, as a contact writes its card into it. */
const openBook = async (client, name) =>
  await client.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })

/** The topics the relay names to this peer as its subscriptions. */
const relaySubscriptionsSeenBy = (client, relay, addresses) =>
  addresses.filter((address) =>
    client.libp2p.services.pubsub.getSubscribers(address).some((peer) => peer.toString() === relay.peerId),
  ).length

describe('a relay that closes the databases nobody connected follows', function () {
  this.timeout(600000)

  let tempRoot
  let basePort
  const relays = []
  const clients = []

  const startRelay = async (name, offset, options) => {
    const relay = await forkRelay({
      storageDir: join(tempRoot, name),
      wsPort: basePort + offset,
      tcpPort: basePort + offset + 1,
      // Identify as the relay CLI does: no heads protocol per open database.
      identifyAsRelay: true,
      ...options,
    })
    relays.push(relay)
    return relay
  }
  const startClient = async (name) => {
    const client = await createClient(join(tempRoot, name))
    clients.push(client)
    return client
  }

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'unfollowed-databases-'))
    basePort = 29600 + Math.floor(Math.random() * 1000)
  })

  after(async () => {
    await Promise.all(clients.map((client) => stopClient(client)))
    await Promise.all(relays.map((relay) => relay.stop()))
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  describe(`with ${OTHER_BOOKS} other databases on the relay`, () => {
    let relay
    let alice
    let bob
    /** The apps that own the other books. */
    const others = []
    /** Bob's book. */
    let book
    const otherBooks = []
    let whileOpen

    before(async () => {
      relay = await startRelay('relay', 0, { heldOpen: { quietMs: QUIET_MS } })
      alice = await startClient('alice')
      bob = await startClient('bob')

      // Each book is written before its app reaches the relay, so the relay
      // gets the entry with the heads its app sends when the relay opens it.
      bob.db = await openBook(bob, 'bobs-book')
      await bob.db.add({ name: 'Bob' })
      book = bob.db.address
      await bob.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => (await relay.state(book)).entries === 1, 60000)

      while (otherBooks.length < OTHER_BOOKS) {
        const app = await startClient(`app-${others.length}`)
        others.push(app)
        for (let count = 0; count < BOOKS_PER_APP && otherBooks.length < OTHER_BOOKS; count++) {
          const db = await openBook(app, `book-${otherBooks.length}`)
          await db.add({ name: `contact ${otherBooks.length}` })
          otherBooks.push(db.address)
        }
        await app.libp2p.dial(multiaddr(relay.addr))
        await waitFor(async () => (await relay.usage()).heldOpen === otherBooks.length + 1, 120000, 500)
      }
    })

    it('holds every database open while its app is connected, far longer than the quiet time', async () => {
      await waitFor(async () => {
        const usage = await relay.usage()
        return usage.heldOpen === OTHER_BOOKS + 1 && usage.syncsQueuedOrRunning === 0
      }, 500000, 1000)
      await delay(QUIET_MS * 2)
      whileOpen = await relay.usage()
      assert.equal(whileOpen.heldOpen, OTHER_BOOKS + 1, 'a database with a connected follower was closed')
      assert.equal(whileOpen.subscriptions, OTHER_BOOKS + 1)

      // What the relay names to a peer at a connection: its subscriptions.
      const visitor = await startClient('visitor-while-open')
      await visitor.libp2p.dial(multiaddr(relay.addr))
      await waitFor(() => relaySubscriptionsSeenBy(visitor, relay, [...otherBooks, book]) === OTHER_BOOKS + 1, 20000)
      await leave(visitor, relay)
      assert.deepEqual(
        { closedQuiet: whileOpen.stats.closedQuiet, closedCap: whileOpen.stats.closedCap },
        { closedQuiet: 0, closedCap: 0 },
      )
    })

    it('passes a change through while both are connected, and keeps the book open', async () => {
      await alice.libp2p.dial(multiaddr(relay.addr))
      alice.db = await alice.orbitdb.open(book)
      await waitFor(async () => (await alice.db.all()).length === 1, 60000)
      await alice.db.add({ name: 'Alice', version: 1 })
      await waitFor(async () => (await bob.db.all()).length === 2, 60000)
      await delay(QUIET_MS * 2)
      const state = await relay.state(book)
      assert.equal(state.holdsOpen, true, 'the book was closed while Alice and Bob followed it')
      assert.equal(state.entries, 2)
    })

    it('holds the book open and gets the entry while only Alice is connected', async () => {
      // Step 1: Bob is offline. Alice changes her card and writes it into Bob's book.
      await leave(bob, relay)
      await alice.db.add({ name: 'Alice', version: 2 })
      alice.change = (await alice.db.log.heads())[0].hash
      await waitFor(async () => (await relay.state(book)).entries === 3, 60000)
      await delay(QUIET_MS * 2)
      assert.equal((await relay.state(book)).holdsOpen, true, 'the book was closed while Alice followed it')
      assert.equal((await bob.db.all()).length, 2, 'Bob is offline and cannot have the change yet')
    })

    it('closes every database once nobody connected follows it, and keeps it on disk', async () => {
      // Step 2: Alice and Bob are both offline. So are the apps of the other books.
      await leave(alice, relay)
      for (const app of others) await leave(app, relay)
      await waitFor(async () => (await relay.usage()).heldOpen === 0, 120000)

      const state = await relay.state(book)
      assert.equal(state.holdsOpen, false)
      assert.equal(state.holdsOnDisk, true, 'the closed book is no longer on the relay')
      assert.equal(await relay.hasBlock(alice.change), true, "Alice's change is not on the relay's disk")

      // POST /pinning/has-entry reads a closed database's entries from disk.
      assert.deepEqual(await relay.hasEntry(book, alice.change), {
        ok: true,
        hasEntry: true,
        entryCount: null,
        source: 'blockstore (database closed)',
      })
      // An entry the relay holds, but of another database, is not one of this one.
      assert.equal((await relay.hasEntry(otherBooks[0], alice.change)).hasEntry, false)

      const closed = await relay.usage()
      assert.equal(closed.stats.closedQuiet, OTHER_BOOKS + 1)
      assert.equal(closed.stats.closedNow, OTHER_BOOKS + 1)
      assert.equal(closed.subscriptions, 0, 'the relay is still subscribed to topics of closed databases')
    })

    it('uses less memory and fewer open files, and names fewer subscriptions to a peer', async () => {
      const closed = await relay.usage()
      console.log(
        `      ${OTHER_BOOKS + 1} databases open:   ${whileOpen.openFiles} open files, heap ${Math.round(whileOpen.heapUsed / 1e6)} MB, rss ${Math.round(whileOpen.rss / 1e6)} MB`,
      )
      console.log(
        `      ${OTHER_BOOKS + 1} databases closed: ${closed.openFiles} open files, heap ${Math.round(closed.heapUsed / 1e6)} MB, rss ${Math.round(closed.rss / 1e6)} MB`,
      )
      if (whileOpen.openFiles != null) {
        // Each open database has files of its own open (its heads and index).
        assert.ok(
          whileOpen.openFiles - closed.openFiles >= OTHER_BOOKS,
          `open files went from ${whileOpen.openFiles} to ${closed.openFiles}`,
        )
      }
      assert.equal(whileOpen.collected, true, 'the relay process cannot collect garbage on demand')
      if (OTHER_BOOKS >= 100) {
        // Measured after a collection: about 30 kB of heap for each database.
        // With few databases the difference is within what the heap moves by itself.
        assert.ok(
          whileOpen.heapUsed - closed.heapUsed >= OTHER_BOOKS * 10_000,
          `heap went from ${whileOpen.heapUsed} to ${closed.heapUsed}`,
        )
      }

      const visitor = await startClient('visitor')
      await visitor.libp2p.dial(multiaddr(relay.addr))
      await delay(2000)
      assert.equal(relaySubscriptionsSeenBy(visitor, relay, [...otherBooks, book]), 0)
      await leave(visitor, relay)
    })

    it('opens the book again when Bob comes back, and gives him the change', async () => {
      // Step 3. Bob wrote while he was offline, and writes nothing more: what
      // he wrote reaches the relay by the heads exchange alone.
      await bob.db.add({ name: 'Bob', written: 'while offline' })
      await bob.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => (await bob.db.all()).length === 4, 60000)
      assert.ok((await bob.db.all()).some((entry) => entry.hash === alice.change))

      await waitFor(async () => {
        const state = await relay.state(book)
        return state.holdsOpen && state.entries === 4
      }, 60000)
      const usage = await relay.usage()
      assert.equal(usage.heldOpen, 1, 'only the book that is followed again is open')
      assert.equal(usage.stats.reopened, 1)
      assert.equal(usage.stats.closedNow, OTHER_BOOKS)
      await delay(QUIET_MS * 2)
      assert.equal((await relay.state(book)).holdsOpen, true, 'the book was closed again while Bob followed it')
    })

    it('gets what Bob writes afterwards, and gives it to Alice when she comes back', async () => {
      await bob.db.add({ name: 'Bob', version: 2 })
      await waitFor(async () => (await relay.state(book)).entries === 5, 60000)
      await leave(bob, relay)
      await waitFor(async () => !(await relay.state(book)).holdsOpen, 60000)
      await alice.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => (await alice.db.all()).length === 5, 60000)
    })
  })

  describe('with a cap on the databases held open', () => {
    const CAP = 3
    const BOOKS = 7
    let relay
    let app
    const books = []

    before(async () => {
      relay = await startRelay('relay-cap', 4, { heldOpen: { max: CAP, sweepMs: 500 } })
      app = await startClient('app-cap')
      for (let index = 0; index < BOOKS; index++) {
        const db = await openBook(app, `capped-${index}`)
        await db.add({ name: `contact ${index}` })
        books.push(db.address)
      }
      await app.libp2p.dial(multiaddr(relay.addr))
    })

    it('holds more than the cap while every database is followed', async () => {
      await waitFor(async () => {
        const usage = await relay.usage()
        return usage.heldOpen === BOOKS && usage.syncsQueuedOrRunning === 0
      }, 120000)
      await delay(3000)
      const usage = await relay.usage()
      assert.equal(usage.heldOpen, BOOKS)
      assert.equal(usage.stats.closedCap, 0)
    })

    it('closes down to the cap once they are not followed, and no further', async () => {
      await leave(app, relay)
      await waitFor(async () => (await relay.usage()).heldOpen === CAP, 60000)
      await delay(3000)
      const usage = await relay.usage()
      assert.equal(usage.heldOpen, CAP, 'closed below the cap')
      assert.deepEqual(
        { closedCap: usage.stats.closedCap, closedQuiet: usage.stats.closedQuiet, closedNow: usage.stats.closedNow },
        { closedCap: BOOKS - CAP, closedQuiet: 0, closedNow: BOOKS - CAP },
      )
      const states = await Promise.all(books.map((address) => relay.state(address)))
      assert.equal(states.filter((state) => state.holdsOnDisk).length, BOOKS, 'a closed database is not on disk')
    })

    it('opens a closed one again for its app', async () => {
      const states = await Promise.all(books.map((address) => relay.state(address)))
      const closed = books.filter((_, index) => !states[index].holdsOpen)
      await app.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => {
        const now = await Promise.all(closed.map((address) => relay.state(address)))
        return now.every((state) => state.holdsOpen && state.entries === 1)
      }, 120000)
      assert.equal((await relay.usage()).stats.reopened, BOOKS - CAP)
    })
  })

  describe('two relays connected to each other that hold the same database', () => {
    let o
    let n
    let alice
    let bob
    let card

    const closedOn = async (relay) => !(await relay.state(card)).holdsOpen

    before(async () => {
      const options = { peerRelays: {}, heldOpen: { quietMs: QUIET_MS } }
      o = await startRelay('relay-o', 6, options)
      n = await startRelay('relay-n', 8, options)
      alice = await startClient('alice-two-relays')
      bob = await startClient('bob-two-relays')

      // Alice's app reaches relay O, Bob's app reaches relay N.
      alice.db = await openBook(alice, 'card')
      await alice.db.add({ name: 'Alice', version: 1 })
      card = alice.db.address
      await alice.libp2p.dial(multiaddr(o.addr))
      await waitFor(async () => (await o.state(card)).entries === 1, 60000)

      // Bob has opened the card before, through relay O.
      await bob.libp2p.dial(multiaddr(o.addr))
      bob.db = await bob.orbitdb.open(card)
      await waitFor(async () => (await bob.db.all()).length === 1, 60000)
      await leave(bob, o)

      await o.dial(n.addr)
      await waitFor(async () => (await n.state(card)).connections.includes(o.peerId), 30000)
      await bob.libp2p.dial(multiaddr(n.addr))
      await waitFor(async () => (await n.state(card)).entries === 1, 60000)
    })

    it('both hold it open while an app follows it on each', async () => {
      await delay(QUIET_MS * 2)
      assert.equal((await o.state(card)).holdsOpen, true)
      assert.equal((await n.state(card)).holdsOpen, true)
    })

    it('both close it once no app follows it: the other relay is not a follower', async () => {
      await leave(alice, o)
      await leave(bob, n)
      // Each relay is still subscribed when the other one looks.
      await waitFor(async () => (await closedOn(o)) && (await closedOn(n)), 60000)
      await delay(QUIET_MS * 2)
      assert.equal(await closedOn(o), true, 'relay O opened it again with no app following it')
      assert.equal(await closedOn(n), true, 'relay N opened it again with no app following it')
    })

    it('an app on one relay gets an entry that only the other relay has, both having closed it', async () => {
      // Alice changes her card at relay O. Relay N has the card closed and is not told.
      await alice.libp2p.dial(multiaddr(o.addr))
      await waitFor(async () => (await o.state(card)).holdsOpen, 60000)
      await alice.db.add({ name: 'Alice', version: 2 })
      await waitFor(async () => (await o.state(card)).entries === 2, 60000)
      await leave(alice, o)
      await waitFor(async () => (await closedOn(o)) && (await closedOn(n)), 60000)

      // Bob comes back, to relay N.
      await bob.libp2p.dial(multiaddr(n.addr))
      await waitFor(async () => (await bob.db.all()).length === 2, 90000)
      await leave(bob, n)
      await waitFor(async () => (await closedOn(o)) && (await closedOn(n)), 60000)
    })
  })

  describe('an app whose subscriptions the relay could not read', () => {
    const BOOKS = 8
    let relay
    let app
    const books = []

    before(async () => {
      // gossipsub reads at most 5 subscriptions in one RPC. An app sends all
      // of its subscriptions in one when it connects.
      relay = await startRelay('relay-unreadable', 12, { heldOpen: { quietMs: 2000 }, pubsubMaxSubscriptions: 5 })
      app = await startClient('app-unreadable')
      await app.libp2p.dial(multiaddr(relay.addr))
      // One at a time while connected: each subscription comes by itself.
      for (let index = 0; index < BOOKS; index++) {
        const db = await openBook(app, `unreadable-${index}`)
        await db.add({ name: `contact ${index}` })
        books.push(db)
        await waitFor(async () => (await relay.state(db.address)).entries === 1, 60000)
      }
      await waitFor(async () => (await relay.usage()).heldOpen === BOOKS, 60000)
    })

    it('keeps its books open after it reconnects, and gets what it writes then', async () => {
      // Still subscribed: on the new connection all its subscriptions come
      // in one RPC, which the relay cannot read.
      await leave(app, relay)
      await app.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => (await relay.usage()).stats.peersWithUnreadableSubscriptions === 1, 20000)
      await delay(8000)
      assert.equal((await relay.usage()).heldOpen, BOOKS, 'closed books a connected app follows')

      await books[3].add({ name: 'contact 3', version: 2 })
      await waitFor(async () => (await relay.state(books[3].address)).entries === 2, 30000)
    })

    it('closes them once that app has gone', async () => {
      await leave(app, relay)
      await waitFor(async () => (await relay.usage()).heldOpen === 0, 60000)
      assert.equal((await relay.usage()).stats.peersWithUnreadableSubscriptions, 0)
    })
  })

  describe('databases that read one access-controller database', () => {
    let relay
    let app
    let first
    let second

    /** A book whose access controller is the database `shared-access`, as other books'. */
    const openSharedBook = async (client, name) =>
      await client.orbitdb.open(name, {
        type: 'events',
        AccessController: async (params) =>
          await OrbitDBAccessController({ write: ['*'] })({ ...params, name: 'shared-access' }),
      })

    before(async () => {
      relay = await startRelay('relay-shared-access', 14, { heldOpen: { quietMs: QUIET_MS } })
      app = await startClient('app-shared-access')
      first = await openSharedBook(app, 'shared-1')
      await first.add({ name: 'one' })
      second = await openSharedBook(app, 'shared-2')
      await second.add({ name: 'two' })
      assert.equal(first.access.address, second.access.address)
      await app.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => {
        const states = await Promise.all([first, second].map((db) => relay.state(db.address)))
        return states.every((state) => state.holdsOpen && state.entries === 1)
      }, 120000)
    })

    it('closes them together once nobody follows them', async () => {
      await leave(app, relay)
      await waitFor(async () => (await relay.usage()).heldOpen === 0, 60000)
      // A close takes the group out of `heldOpen` when it begins and counts
      // it when it has finished, after heads still in flight.
      await waitFor(async () => (await relay.usage()).stats.closedQuiet >= 2, 30000).catch(() => false)
      const closed = await relay.usage()
      // Both books, and their access-controller database when the relay held
      // it open itself (otherwise OrbitDB had it open and closed it with them).
      assert.ok(closed.stats.closedQuiet >= 2, `closed ${closed.stats.closedQuiet}`)
      for (const db of [first, second]) {
        const state = await relay.state(db.address)
        assert.equal(state.holdsOpen, false)
        assert.equal(state.holdsOnDisk, true)
      }
      assert.equal(closed.subscriptions, 0, 'still subscribed to a topic of the group')
    })

    it('opens them again for their app, and gets what it wrote meanwhile', async () => {
      await first.add({ name: 'one', written: 'while offline' })
      await second.add({ name: 'two', written: 'while offline' })
      await app.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => {
        const states = await Promise.all([first, second].map((db) => relay.state(db.address)))
        return states.every((state) => state.holdsOpen && state.entries === 2)
      }, 120000)
    })
  })

  describe('a database that is being closed while an app that follows it arrives', () => {
    let relay
    let alice
    let bob

    before(async () => {
      // No quiet time that passes by itself: each close is asked for by the test.
      relay = await startRelay('relay-arrivals', 10, { heldOpen: { quietMs: 3600000, sweepMs: 3600000 } })
      alice = await startClient('alice-arrivals')
      bob = await startClient('bob-arrivals')
    })

    /**
     * Bob's book with his own entry and one of Alice's that Bob does not have
     * yet, held open by the relay, nobody connected. Bob has written another
     * entry meanwhile, which the relay does not have.
     */
    const bookWithChangesOnBothSides = async (name) => {
      await leave(bob, relay)
      await leave(alice, relay)
      // Written before Bob reaches the relay: it comes with his heads.
      const bobDb = await openBook(bob, name)
      await bobDb.add({ name: 'Bob' })
      const address = bobDb.address
      await bob.libp2p.dial(multiaddr(relay.addr))
      await waitFor(async () => (await relay.state(address)).entries === 1, 60000)
      await leave(bob, relay)

      await alice.libp2p.dial(multiaddr(relay.addr))
      const aliceDb = await alice.orbitdb.open(address)
      await waitFor(async () => (await aliceDb.all()).length === 1, 60000)
      await aliceDb.add({ name: 'Alice', version: 2 })
      await waitFor(async () => (await relay.state(address)).entries === 2, 60000)
      await leave(alice, relay)
      await aliceDb.close()
      // Nobody follows it and nothing is working on it: it may be closed.
      await waitFor(async () => {
        const state = await relay.state(address)
        return state.holdsOpen && state.subscribers.length === 0 && !state.busy && state.unusedForMs > 500
      }, 60000, 50)

      await bobDb.add({ name: 'Bob', written: 'while offline' })
      return { address, bobDb }
    }

    const expectNothingLost = async ({ address, bobDb }, entries = 4) => {
      // The app gets the database: Alice's entry reaches Bob.
      await waitFor(async () => (await bobDb.all()).length === entries, 60000)
      // Nothing written in that moment is lost: the relay has Bob's entries.
      await waitFor(async () => {
        const state = await relay.state(address)
        return state.holdsOpen && state.entries === entries
      }, 60000)
    }

    for (const afterMs of [0, 10, 150]) {
      it(`Bob connects ${afterMs} ms after the close began, and writes nothing more`, async () => {
        // What Bob wrote offline reaches the relay by the heads exchange
        // alone: no later write pulls it in.
        const made = await bookWithChangesOnBothSides(`arrives-silent-${afterMs}`)
        await relay.close(made.address, { wait: false })
        await delay(afterMs)
        await bob.libp2p.dial(multiaddr(relay.addr))
        await expectNothingLost(made, 3)
        await leave(bob, relay)
      })
    }

    for (const afterMs of [0, 2, 10, 40, 150]) {
      it(`Bob connects ${afterMs} ms after the close began`, async () => {
        const made = await bookWithChangesOnBothSides(`arrives-connecting-${afterMs}`)
        const closedBefore = (await relay.usage()).stats.closedQuiet
        await relay.close(made.address, { wait: false })
        await delay(afterMs)
        await bob.libp2p.dial(multiaddr(relay.addr))
        await made.bobDb.add({ name: 'Bob', written: 'on arrival' })
        await expectNothingLost(made)
        assert.equal((await relay.usage()).stats.closedQuiet, closedBefore + 1, 'the close did not go through')
        await leave(bob, relay)
      })
    }

    for (const afterMs of [0, 2, 10, 40]) {
      it(`Bob, connected, opens his book ${afterMs} ms after a close that no longer asks who follows`, async () => {
        // The arrival in the worst place: after the relay last looked for a
        // follower. The close goes through, and the book has to come back.
        const made = await bookWithChangesOnBothSides(`arrives-opening-${afterMs}`)
        const { address } = made
        await made.bobDb.close()
        await bob.libp2p.dial(multiaddr(relay.addr))
        const closedBefore = (await relay.usage()).stats.closedQuiet
        // The close takes 300 ms, so Bob's subscription finds it running.
        await relay.close(address, { wait: false, ignoreFollowers: true, slowCloseMs: 300 })
        await delay(afterMs)
        made.bobDb = await bob.orbitdb.open(address)
        await made.bobDb.add({ name: 'Bob', written: 'on arrival' })
        await expectNothingLost(made)
        const usage = await relay.usage()
        assert.equal(usage.stats.closedQuiet, closedBefore + 1, 'the close did not go through')
        await leave(bob, relay)
      })
    }
  })
})
