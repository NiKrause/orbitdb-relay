import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'

import { createOrbitDB } from '@orbitdb/core'

import {
  closeRelayServiceNode,
  createClient,
  createHeliaNode,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * The relay subscribes to a database's topic as soon as an app does, and opens
 * the database in its sync queue afterwards. An app that saw the relay
 * subscribe and dialled the heads exchange in between was refused, and
 * OrbitDB's Sync (4.0.4) starts no exchange of its own with a peer that was
 * subscribed before the database was opened. So the relay makes OrbitDB
 * exchange heads with those peers once the database is open
 * (`withSubscriberExchange` in src/services/orbitdb-replication-service.ts).
 *
 * The node in the relay's place here is a plain Helia node whose OrbitDB sees
 * libp2p through `withSubscriberExchange`, as the relay's does.
 */

let withSubscriberExchange

/** A Helia node whose OrbitDB sees libp2p through `withSubscriberExchange`. */
async function createRelayLikeNode(directory) {
  const { libp2p, ipfs } = await createHeliaNode()
  const { libp2p: orbitdbLibp2p, exchangeWithSubscribers } = withSubscriberExchange(libp2p)
  const orbitdbIpfs = new Proxy(ipfs, {
    get: (target, prop) => {
      if (prop === 'libp2p') return orbitdbLibp2p
      const value = Reflect.get(target, prop)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  const orbitdb = await createOrbitDB({ ipfs: orbitdbIpfs, directory })
  return { libp2p, ipfs, orbitdb, exchangeWithSubscribers }
}

describe('heads exchanged with the peers subscribed before the database was opened', function () {
  this.timeout(90000)

  let tempRoot
  let writer
  let relay

  before(async () => {
    ;({ withSubscriberExchange } = await import('../dist/services/orbitdb-replication-service.js'))
  })

  beforeEach(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'heads-exchange-on-open-'))
    writer = await createClient(join(tempRoot, 'writer'))
    relay = await createRelayLikeNode(join(tempRoot, 'relay'))
    await writer.libp2p.dial(relay.libp2p.getMultiaddrs()[0])
  })

  afterEach(async () => {
    if (relay) await stopClient(relay)
    if (writer) await stopClient(writer)
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  /**
   * The writer writes a book; the relay subscribes to its topic and opens it
   * only once the writer has seen it subscribe, and tried the exchange.
   */
  async function openAfterTheWriterTried() {
    const book = await writer.orbitdb.open('book-of-the-writer', { type: 'events' })
    await book.add('written before the relay opened the book')
    relay.libp2p.services.pubsub.subscribe(book.address)
    await waitFor(
      () => writer.libp2p.services.pubsub.getSubscribers(book.address).some((peer) => peer.equals(relay.libp2p.peerId)),
      20000,
    )
    // The writer's exchange is refused: the relay has no handler for the book yet.
    await delay(1000)
    const copy = await relay.orbitdb.open(book.address)
    return { book, copy }
  }

  it('leaves the relay without the entry when nobody exchanges, as OrbitDB does on its own', async () => {
    const { copy } = await openAfterTheWriterTried()
    await delay(4000)
    assert.equal((await copy.all()).length, 0)
  })

  it('brings the relay the entry once it exchanges with the subscribers', async () => {
    const { copy } = await openAfterTheWriterTried()
    assert.equal(relay.exchangeWithSubscribers(copy.address), 1)
    await waitFor(async () => (await copy.all()).length === 1, 20000)
    const [entry] = await copy.all()
    assert.equal(entry.value, 'written before the relay opened the book')
  })
})

describe('the pubsub OrbitDB sees', () => {
  before(async () => {
    ;({ withSubscriberExchange } = await import('../dist/services/orbitdb-replication-service.js'))
  })

  function fakeLibp2p(subscribersByTopic) {
    const pubsub = Object.assign(new EventTarget(), {
      getSubscribers: (topic) => subscribersByTopic[topic] ?? [],
      subscribe() {},
    })
    return { pubsub, libp2p: { services: { pubsub }, getProtocols: () => ['p'] } }
  }

  it('hands each subscriber of the topic to the listeners OrbitDB registered, and to no other', () => {
    const { pubsub, libp2p } = fakeLibp2p({ '/orbitdb/a': ['peer-1', 'peer-2'], '/orbitdb/b': ['peer-3'] })
    const { libp2p: view, exchangeWithSubscribers } = withSubscriberExchange(libp2p)
    const toOrbitdb = []
    const toRelay = []
    view.services.pubsub.addEventListener('subscription-change', (event) => toOrbitdb.push(event.detail))
    pubsub.addEventListener('subscription-change', (event) => toRelay.push(event.detail))

    assert.equal(exchangeWithSubscribers('/orbitdb/a'), 2)
    assert.deepEqual(toOrbitdb, [
      { peerId: 'peer-1', subscriptions: [{ topic: '/orbitdb/a', subscribe: true }] },
      { peerId: 'peer-2', subscriptions: [{ topic: '/orbitdb/a', subscribe: true }] },
    ])
    assert.deepEqual(toRelay, [])
    assert.equal(exchangeWithSubscribers('/orbitdb/none'), 0)
  })

  it('passes real events through, and forgets a listener OrbitDB removed', () => {
    const { pubsub, libp2p } = fakeLibp2p({ '/orbitdb/a': ['peer-1'] })
    const { libp2p: view, exchangeWithSubscribers } = withSubscriberExchange(libp2p)
    const seen = []
    const listener = (event) => seen.push(event.detail.peerId)
    view.services.pubsub.addEventListener('subscription-change', listener)
    pubsub.dispatchEvent(new CustomEvent('subscription-change', { detail: { peerId: 'peer-9', subscriptions: [] } }))
    view.services.pubsub.removeEventListener('subscription-change', listener)
    exchangeWithSubscribers('/orbitdb/a')
    assert.deepEqual(seen, ['peer-9'])
    assert.deepEqual(view.getProtocols(), ['p'])
    assert.equal(view.services.pubsub.getSubscribers('/orbitdb/a')[0], 'peer-1')
  })

  it("knows the topics OrbitDB is subscribed to, and not the relay's own", () => {
    // gossipsub keeps no count of who asked for a topic: before the relay
    // leaves one it subscribed to itself, it asks whether OrbitDB is on it.
    const calls = []
    const pubsub = Object.assign(new EventTarget(), {
      getSubscribers: () => [],
      subscribe: (topic) => calls.push(['subscribe', topic]),
      unsubscribe: (topic) => calls.push(['unsubscribe', topic]),
    })
    const { libp2p: view, subscribedByOrbitdb } = withSubscriberExchange({ services: { pubsub } })

    pubsub.subscribe('/orbitdb/a')
    assert.equal(subscribedByOrbitdb('/orbitdb/a'), false)
    view.services.pubsub.subscribe('/orbitdb/a')
    assert.deepEqual([subscribedByOrbitdb('/orbitdb/a'), subscribedByOrbitdb('/orbitdb/b')], [true, false])
    view.services.pubsub.unsubscribe('/orbitdb/a')
    assert.equal(subscribedByOrbitdb('/orbitdb/a'), false)
    // Both reach the pubsub as before.
    assert.deepEqual(calls, [
      ['subscribe', '/orbitdb/a'],
      ['subscribe', '/orbitdb/a'],
      ['unsubscribe', '/orbitdb/a'],
    ])
  })

  it('keeps handing the event on when one listener throws', () => {
    const { libp2p } = fakeLibp2p({ '/orbitdb/a': ['peer-1'] })
    const { libp2p: view, exchangeWithSubscribers } = withSubscriberExchange(libp2p)
    const seen = []
    view.services.pubsub.addEventListener('subscription-change', () => {
      throw new Error('a listener that fails')
    })
    view.services.pubsub.addEventListener('subscription-change', async () => {
      seen.push('second')
      throw new Error('and one that rejects')
    })
    assert.equal(exchangeWithSubscribers('/orbitdb/a'), 1)
    assert.deepEqual(seen, ['second'])
  })
})

describe('the relay, on opening a database', function () {
  this.timeout(90000)

  it('exchanges heads with the peers subscribed to it', async () => {
    const tempRoot = await mkdtemp(join(tmpdir(), 'heads-exchange-relay-'))
    const wsPort = 29592 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({ storageDir: join(tempRoot, 'relay'), wsPort, tcpPort: wsPort - 1 })
    const writer = await createClient(join(tempRoot, 'writer'))
    try {
      const databaseService = relay.libp2p.services.orbitdbReplication.databaseService
      const opened = []
      const exchange = databaseService.onDatabaseOpened
      assert.equal(typeof exchange, 'function')
      databaseService.onDatabaseOpened = (dbAddress) => {
        opened.push(dbAddress)
        exchange(dbAddress)
      }

      await writer.libp2p.dial(relay.relayAddr)
      const book = await writer.orbitdb.open('book-the-relay-opens', { type: 'events' })
      await book.add('an entry')
      await waitFor(() => opened.includes(book.address), 30000)
    } finally {
      await stopClient(writer)
      await closeRelayServiceNode(relay)
      await rm(tempRoot, { recursive: true, force: true })
    }
  })
})
