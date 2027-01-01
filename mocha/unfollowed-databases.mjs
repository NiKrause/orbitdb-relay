import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'

import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { Entry, Identities, KeyStore } from '@orbitdb/core'

import { DatabaseService } from '../dist/services/database.js'
import { mayCarrySubscriptions, trackUnreadableSubscriptions } from '../dist/services/unreadable-subscriptions.js'
import { chooseDatabasesToClose } from '../dist/services/unfollowed-databases.js'
import {
  checkHeldOpenOption,
  heldOpenLimitsEnabled,
  heldOpenLimitsFromEnv,
  heldOpenSweepMs,
} from '../dist/config/held-open-env.js'
import { setupOrbitdbReplicationHandlers } from '../dist/services/orbitdb-replication-service.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * Closing the databases nobody connected follows: which ones, and that
 * nothing on its way to one is dropped. Without a network: the choice is a
 * function, and the close runs against databases that only record what was
 * done to them. `mocha/unfollowed-databases-relay.mjs` has the same between
 * real nodes.
 */

const NOW = 1_000_000
const held = (address, ageMs, extra = {}) => ({
  address,
  lastUsedAt: NOW - ageMs,
  followed: false,
  closable: true,
  ...extra,
})
const choose = (candidates, limits) =>
  chooseDatabasesToClose(candidates, { now: NOW, quietMs: 0, max: 0, ...limits }).map(
    ({ address, reason }) => `${address}:${reason}`,
  )

describe('which held-open databases to close', () => {
  it('none, with neither a quiet time nor a cap', () => {
    assert.deepEqual(choose([held('a', 10 ** 9), held('b', 10 ** 9)], {}), [])
  })

  it('quiet time: the ones last used or followed that long ago', () => {
    const candidates = [held('quiet', 60_000), held('just-used', 59_999), held('longer', 120_000)]
    assert.deepEqual(choose(candidates, { quietMs: 60_000 }), ['longer:quiet', 'quiet:quiet'])
  })

  it('never one that somebody connected follows, however long it has been quiet', () => {
    const candidates = [held('followed', 10 ** 9, { followed: true }), held('alone', 10 ** 9)]
    assert.deepEqual(choose(candidates, { quietMs: 1000 }), ['alone:quiet'])
    assert.deepEqual(choose(candidates, { max: 1 }), ['alone:cap'])
    assert.deepEqual(choose([held('followed', 10 ** 9, { followed: true })], { quietMs: 1000, max: 1 }), [])
  })

  it('never one that may not be closed now', () => {
    const candidates = [held('syncing', 10 ** 9, { closable: false }), held('idle', 10 ** 9)]
    assert.deepEqual(choose(candidates, { quietMs: 1000 }), ['idle:quiet'])
    assert.deepEqual(choose(candidates, { max: 1 }), ['idle:cap'])
  })

  it('cap: the least recently used first, and no more than needed', () => {
    const candidates = [held('newest', 1), held('oldest', 400), held('older', 300), held('newer', 2), held('middle', 100)]
    assert.deepEqual(choose(candidates, { max: 3 }), ['oldest:cap', 'older:cap'])
    assert.deepEqual(choose(candidates, { max: 5 }), [])
    assert.deepEqual(choose(candidates, { max: 6 }), [])
  })

  it('cap: one that is followed stays, so the cap can be exceeded', () => {
    const candidates = [
      held('followed-1', 400, { followed: true }),
      held('followed-2', 300, { followed: true }),
      held('alone', 1),
    ]
    assert.deepEqual(choose(candidates, { max: 1 }), ['alone:cap'])
  })

  it('both: what the quiet time closes counts towards the cap', () => {
    const candidates = [held('quiet-1', 9000), held('quiet-2', 8000), held('c', 30), held('d', 20), held('e', 10)]
    assert.deepEqual(choose(candidates, { quietMs: 5000, max: 2 }), ['quiet-1:quiet', 'quiet-2:quiet', 'c:cap'])
    assert.deepEqual(choose(candidates, { quietMs: 5000, max: 3 }), ['quiet-1:quiet', 'quiet-2:quiet'])
  })
})

describe('the settings for held-open databases', () => {
  it('are off until set', () => {
    const limits = heldOpenLimitsFromEnv({}, () => assert.fail('warned with nothing set'))
    assert.deepEqual(limits, { quietMs: 0, max: 0 })
    assert.equal(heldOpenLimitsEnabled(limits), false)
  })

  it('take digits only; anything else is off, and said so', () => {
    const silent = () => assert.fail('warned about a value that was taken')
    assert.deepEqual(
      heldOpenLimitsFromEnv({ RELAY_HELD_OPEN_QUIET_MS: '600000', RELAY_HELD_OPEN_MAX: ' 500 ' }, silent),
      { quietMs: 600000, max: 500 },
    )
    assert.deepEqual(heldOpenLimitsFromEnv({ RELAY_HELD_OPEN_QUIET_MS: '0', RELAY_HELD_OPEN_MAX: '' }, silent), {
      quietMs: 0,
      max: 0,
    })
    for (const value of ['-5', 'soon', 'NaN', '1.5', '0.5', '0x10', '1e3', '10m', '1,000', '600_000', 'Infinity']) {
      const warnings = []
      assert.deepEqual(
        heldOpenLimitsFromEnv({ RELAY_HELD_OPEN_QUIET_MS: value, RELAY_HELD_OPEN_MAX: value }, (message) =>
          warnings.push(message),
        ),
        { quietMs: 0, max: 0 },
        value,
      )
      assert.equal(warnings.length, 2, `${value}: not said for both`)
      assert.match(warnings[0], /RELAY_HELD_OPEN_QUIET_MS/)
      assert.match(warnings[1], /RELAY_HELD_OPEN_MAX/)
    }
    assert.equal(heldOpenLimitsEnabled({ quietMs: 0, max: 3 }), true)
    assert.equal(heldOpenLimitsEnabled({ quietMs: 3, max: 0 }), true)
  })

  it('refuse an option that is not a whole number, instead of reading it as off', () => {
    assert.deepEqual(checkHeldOpenOption({ quietMs: 60000, max: 0, sweepMs: 1 }), { quietMs: 60000, max: 0, sweepMs: 1 })
    assert.deepEqual(checkHeldOpenOption({}), {})
    for (const option of [{ quietMs: 0.5 }, { quietMs: '60000' }, { max: -1 }, { max: Number.NaN }, { sweepMs: 0 }]) {
      assert.throws(() => checkHeldOpenOption(option), TypeError, JSON.stringify(option))
    }
  })

  it('look a quarter of the quiet time apart, between 250 ms and 30 s', () => {
    assert.equal(heldOpenSweepMs({ quietMs: 600000, max: 0 }), 30000)
    assert.equal(heldOpenSweepMs({ quietMs: 20000, max: 0 }), 5000)
    assert.equal(heldOpenSweepMs({ quietMs: 100, max: 0 }), 250)
    assert.equal(heldOpenSweepMs({ quietMs: 0, max: 10 }), 30000)
    assert.equal(heldOpenSweepMs({ quietMs: 600000, max: 0, sweepMs: 50 }), 50)
  })
})

class FakePubsub extends EventTarget {
  subscribers = new Map()
  /** Connected peers, as gossipsub lists them. */
  peers = new Set()
  /** gossipsub's bound on the subscriptions in one RPC. */
  maxSubscriptions = 5

  subscribe() {}

  getPeers() {
    return Array.from(this.peers)
  }

  /** Throws for an RPC with more subscriptions than the bound, as gossipsub's does. */
  decodeRpc(bytes) {
    if (countSubscriptions(bytes) > this.maxSubscriptions) throw new Error('too many subscriptions')
    return {}
  }

  /** gossipsub reads a peer's inbound stream here. */
  async pipePeerReadStream(peerId, source) {
    for await (const chunk of source) {
      try {
        this.decodeRpc(chunk)
      } catch {
        // gossipsub drops the RPC, and says nothing
      }
    }
  }

  /** A peer connects and sends one RPC with these subscriptions. */
  async connectWith(peerId, topics) {
    this.peers.add(peerId)
    await this.pipePeerReadStream(peerId, (async function* () {
      yield subscriptionsRpc(topics)
    })())
  }

  getSubscribers(topic) {
    return this.subscribers.get(topic) ?? []
  }

  /** A peer subscribes, as gossipsub tells of it. */
  join(topic, peerId) {
    this.subscribers.set(topic, [...this.getSubscribers(topic), peerId])
    this.dispatchEvent(
      new CustomEvent('subscription-change', { detail: { peerId, subscriptions: [{ topic, subscribe: true }] } }),
    )
  }
}

/** A database that records what was done to it. */
function fakeDatabase(address, { accessController, closeGate, log } = {}) {
  const db = {
    address,
    name: address,
    done: [],
    events: new EventEmitter(),
    access: { address: accessController ?? '/ipfs/zdpuFakeAccessController' },
    log: log ?? { heads: async () => [] },
    all: async () => [],
    sync: {
      stop: async () => void db.done.push('sync stopped'),
      add: async () => {},
    },
    close: async () => {
      db.done.push('closing')
      await closeGate?.promise
      // OrbitDB closes the access controller with the database.
      await db.access.close?.()
      db.done.push('closed')
    },
  }
  return db
}

const QUIET_MS = 60_000

describe('closing a database nobody connected follows', function () {
  this.timeout(30000)

  let service
  let pubsub
  let handlers
  let streams
  let synced
  let announced
  const relays = new Set()

  /** Hold `db` open, last used `agoMs` ago. */
  const hold = (db, agoMs = QUIET_MS * 2) => {
    service.pinnedOpenDatabases.set(db.address, db)
    service.heldOpenLastUsedAt.set(db.address, Date.now() - agoMs)
    return db
  }
  const start = (heldOpen = { quietMs: QUIET_MS, max: 0, sweepMs: 3_600_000 }) => {
    handlers = setupOrbitdbReplicationHandlers({ peerId: 'relay', services: { pubsub } }, service, {
      heldOpen,
      peerRelays: {
        isPeerRelay: (peer) => relays.has(String(peer)),
        isKnownPeerRelay: (peer) => relays.has(String(peer)),
      },
    })
  }

  beforeEach(() => {
    service = new DatabaseService()
    pubsub = new FakePubsub()
    streams = []
    synced = []
    announced = []
    relays.clear()
    service.ipfs = { libp2p: { getConnections: () => [{ streams }] } }
    // What a queued topic sync would reach the network for.
    service.prefetchManifestForLogging = async () => {}
    service.fetchManifestChain = async () => ({ held: true, blocks: [], dbName: null })
    service.syncAllOrbitDBRecords = async (address) => void synced.push(address)
    service.announceHeads = async (address) => void announced.push(address)
  })

  afterEach(async () => {
    await handlers?.cleanup()
    handlers = undefined
  })

  it('closes it once its quiet time has passed, and not before', async () => {
    const quiet = hold(fakeDatabase(fakeAddress('quiet')))
    const recent = hold(fakeDatabase(fakeAddress('recent')), QUIET_MS / 2)
    start()
    await handlers.sweepHeldOpen()

    assert.deepEqual(quiet.done, ['sync stopped', 'closing', 'closed'])
    assert.equal(service.isHeldOpen(quiet.address), false)
    assert.equal(service.wasClosedUnfollowed(quiet.address), true)
    assert.deepEqual(recent.done, [])
    assert.equal(service.isHeldOpen(recent.address), true)
    assert.deepEqual(service.heldOpenCounters, { closedQuiet: 1, closedCap: 0, reopened: 0 })
  })

  it('closes nothing with neither a quiet time nor a cap', async () => {
    const db = hold(fakeDatabase(fakeAddress('kept')), 10 ** 9)
    start({ quietMs: 0, max: 0 })
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one a connected app follows', async () => {
    const db = hold(fakeDatabase(fakeAddress('followed')))
    start()
    pubsub.subscribers.set(db.address, ['app'])
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
    // Followed counts as used: its quiet time starts when the app has gone.
    pubsub.subscribers.delete(db.address)
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('reports what it knows about each open database to the choice', async () => {
    const followed = hold(fakeDatabase(fakeAddress('followed')), 5000)
    const alone = hold(fakeDatabase(fakeAddress('alone')), 5000)
    const syncing = hold(fakeDatabase(fakeAddress('syncing')), 5000)
    service.syncInFlight.set(syncing.address, { promise: new Promise(() => {}), startedAt: Date.now() })
    const before = Date.now()
    const candidates = service.heldOpenCandidates((address) => address === followed.address)
    const of = (db) => candidates.find((candidate) => candidate.address === db.address)
    assert.deepEqual(
      candidates.map(({ address, followed, closable }) => ({ address, followed, closable })),
      [
        { address: followed.address, followed: true, closable: true },
        { address: alone.address, followed: false, closable: true },
        { address: syncing.address, followed: false, closable: false },
      ],
    )
    assert.ok(of(followed).lastUsedAt >= before, 'followed does not count as used')
    assert.ok(of(alone).lastUsedAt <= before - 5000)
  })

  it('closes one that only another relay is subscribed to', async () => {
    const db = hold(fakeDatabase(fakeAddress('relays-only')))
    relays.add('peer-relay')
    pubsub.subscribers.set(db.address, ['peer-relay'])
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), false)
  })

  it('does not close one that a relay and an app are subscribed to', async () => {
    const db = hold(fakeDatabase(fakeAddress('relay-and-app')))
    relays.add('peer-relay')
    pubsub.subscribers.set(db.address, ['peer-relay', 'app'])
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('closes nothing when the pubsub cannot name the subscribers of a topic', async () => {
    const db = hold(fakeDatabase(fakeAddress('unknown-followers')))
    pubsub.getSubscribers = undefined
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one a peer just subscribed to, relay or app', async () => {
    const db = hold(fakeDatabase(fakeAddress('just-subscribed')))
    relays.add('peer-relay')
    start()
    // OrbitDB dials a peer that subscribes for its heads.
    pubsub.join(db.address, 'peer-relay')
    await delay(20)
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one a sync is working on', async () => {
    const db = hold(fakeDatabase(fakeAddress('syncing')))
    service.syncInFlight.set(db.address, { promise: new Promise(() => {}), startedAt: Date.now() })
    start()
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
  })

  it('waits for a heads exchange that is running, and does not close while one still is', async () => {
    const db = hold(fakeDatabase(fakeAddress('exchanging')))
    const stream = { protocol: `/orbitdb/heads${db.address}`, status: 'open' }
    streams.push(stream)
    start()
    const sweep = handlers.sweepHeldOpen()
    await delay(300)
    assert.deepEqual(db.done, [], 'closed while heads were in flight')
    stream.status = 'closed'
    await sweep
    assert.deepEqual(db.done, ['sync stopped', 'closing', 'closed'])
  })

  it('does not close one whose heads exchange outlasts the longest wait', async function () {
    this.timeout(40000)
    const db = hold(fakeDatabase(fakeAddress('slow-exchange')))
    streams.push({ protocol: `/orbitdb/heads${db.address}`, status: 'open' })
    start()
    // 15 s, the longest the relay waits for heads in flight anywhere.
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [], 'closed under a heads exchange that was still running')
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one that an app began to follow while the relay waited for a heads exchange', async () => {
    const db = hold(fakeDatabase(fakeAddress('followed-meanwhile')))
    const stream = { protocol: `/orbitdb/heads${db.address}`, status: 'open' }
    streams.push(stream)
    start()
    const sweep = handlers.sweepHeldOpen()
    await delay(100)
    // No event: only what the relay finds when it asks again counts here.
    pubsub.subscribers.set(db.address, ['app'])
    stream.status = 'closed'
    await sweep
    assert.deepEqual(db.done, [])
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('takes an exchange accepted before Sync stopped to its end before closing', async () => {
    const db = hold(fakeDatabase(fakeAddress('late-stream')))
    const stream = { protocol: `/orbitdb/heads${db.address}`, status: 'closed' }
    streams.push(stream)
    // A stream this instance took in the last moment before it stopped.
    db.sync.stop = async () => {
      db.done.push('sync stopped')
      stream.status = 'open'
      setTimeout(() => {
        db.done.push('exchange finished')
        stream.status = 'closed'
      }, 200)
    }
    start()
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, ['sync stopped', 'exchange finished', 'closing', 'closed'])
  })

  it('pins the media of an entry that arrived right before the close', async () => {
    const db = hold(fakeDatabase(fakeAddress('late-entry')))
    const pinned = []
    service.enqueueImageCidsForPinning = (entries) => void pinned.push(...entries.map((entry) => entry.cid))
    service.watchDatabaseUpdates(db.address, db)
    service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
    start()
    const cid = 'bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy'
    // Arrives while the relay stops Sync: too late for the watcher's timer.
    db.sync.stop = async () => void db.events.emit('update', { payload: { value: { imageCid: cid } } })
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), false)
    assert.deepEqual(pinned, [cid])
    assert.equal(service.eventHandlers.has(db.address), false, 'the update watcher is still attached')
  })

  it('makes an open of the same database wait until the close has finished', async () => {
    let release
    const closeGate = { promise: new Promise((resolve) => (release = resolve)) }
    const db = hold(fakeDatabase(fakeAddress('reopened'), { closeGate }))
    const opened = []
    service.orbitdb = {
      open: async (address) => {
        // OrbitDB hands out the instance it has until that one has closed.
        opened.push(db.done.includes('closed') ? 'a new instance' : 'the closing instance')
        return fakeDatabase(address)
      },
    }
    start()
    const sweep = handlers.sweepHeldOpen()
    await waitUntil(() => db.done.includes('closing'))
    assert.equal(service.isHeldOpen(db.address), false, 'a sync is not queued for a database that counts as held open')

    const reopening = service.retainOpenDatabase(db.address)
    await delay(100)
    assert.deepEqual(opened, [], 'opened while the close was running')
    release()
    await sweep
    await reopening
    assert.deepEqual(opened, ['a new instance'])
  })

  it('queues a sync, with its heads published after it, for a closed database that is followed again', async () => {
    const db = hold(fakeDatabase(fakeAddress('comes-back')))
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.wasClosedUnfollowed(db.address), true)

    pubsub.join(db.address, 'app')
    await waitUntil(() => announced.includes(db.address))
    assert.deepEqual(synced, [db.address])
  })

  describe('opening a closed database again', () => {
    it('opens it from disk and holds it open, without a sync, and publishes its heads', async () => {
      const db = hold(fakeDatabase(fakeAddress('reopened-directly')))
      start()
      await handlers.sweepHeldOpen()
      const again = fakeDatabase(db.address)
      service.loadManifest = async () => ({ name: 'book', accessController: '/ipfs/zdpuFakeAccessController' })
      service.orbitdb = { open: async () => again }
      pubsub.join(db.address, 'app')
      await waitUntil(() => announced.includes(db.address))
      assert.equal(service.pinnedOpenDatabases.get(db.address), again)
      assert.deepEqual(synced, [], 'took a sync slot')
      assert.equal(service.heldOpenCounters.reopened, 1)
      assert.equal(service.eventHandlers.get(db.address)?.db, again, 'its updates are not watched')
    })

    it('opens and holds its access-controller database with it', async () => {
      const ACL = fakeAddress('its-controller')
      hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase(fakeAddress('reader'), { accessController: ACL }))
      start()
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(ACL), false)
      const opened = []
      service.loadManifest = async (address) =>
        address === ACL
          ? { name: 'acl', accessController: '/ipfs/zdpuFakeAccessController' }
          : { name: 'reader', accessController: ACL }
      service.orbitdb = {
        open: async (address) => {
          opened.push(address)
          return fakeDatabase(address, address === ACL ? {} : { accessController: ACL })
        },
      }
      pubsub.join(db.address, 'app')
      await waitUntil(() => announced.includes(db.address))
      assert.deepEqual(opened, [ACL, db.address])
      assert.equal(service.isHeldOpen(ACL), true)
      assert.equal(service.isHeldOpen(db.address), true)
    })

    it('leaves it to a sync when it cannot be opened that way', async () => {
      const db = hold(fakeDatabase(fakeAddress('not-from-disk')))
      start()
      await handlers.sweepHeldOpen()
      service.loadManifest = async () => ({ name: 'book', accessController: '/ipfs/zdpuFakeAccessController' })
      service.orbitdb = {
        open: async () => {
          throw new Error('cannot open')
        },
      }
      pubsub.join(db.address, 'app')
      await waitUntil(() => synced.includes(db.address))
      await waitUntil(() => announced.includes(db.address))
      assert.equal(service.isHeldOpen(db.address), false)
    })
  })

  it('queues that sync from the next look when the subscription itself did not', async () => {
    const db = hold(fakeDatabase(fakeAddress('missed')))
    start()
    await handlers.sweepHeldOpen()
    // Subscribed, but no event reached the handler.
    pubsub.subscribers.set(db.address, ['app'])
    await handlers.sweepHeldOpen()
    await waitUntil(() => synced.includes(db.address))
  })

  it('counts a database as opened again when it is held open after a close', async () => {
    const db = hold(fakeDatabase(fakeAddress('counted')))
    start()
    await handlers.sweepHeldOpen()
    service.holdOpen(db.address, fakeDatabase(db.address))
    assert.equal(service.wasClosedUnfollowed(db.address), false)
    assert.deepEqual(service.heldOpenCounters, { closedQuiet: 1, closedCap: 0, reopened: 1 })
    const stats = service.createPinningHttpHandlers().getStats()
    assert.deepEqual(stats.heldOpen, {
      open: 1,
      closedNow: 0,
      closedQuiet: 1,
      closedCap: 0,
      reopened: 1,
      peersWithUnreadableSubscriptions: 0,
    })
  })

  describe('when the subscriptions of a connected peer could not be read', () => {
    it('closes nothing while that peer is connected, and closes again once it has gone', async () => {
      const db = hold(fakeDatabase(fakeAddress('its-book')))
      start()
      // More subscriptions in one RPC than gossipsub reads: it drops the RPC.
      await pubsub.connectWith('app', [fakeAddress('its-book'), 'b', 'c', 'd', 'e', 'f'])
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [], 'closed a book the app may still follow')
      assert.equal(service.createPinningHttpHandlers().getStats().heldOpen.peersWithUnreadableSubscriptions, 1)

      // Followed counts as used: its quiet time starts when the peer has gone.
      pubsub.peers.delete('app')
      service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(db.address), false)
    })

    it('does not mark a peer whose subscriptions were read, nor one that is a peer relay', async () => {
      const db = hold(fakeDatabase(fakeAddress('its-book')))
      relays.add('peer-relay')
      start()
      await pubsub.connectWith('app', ['a', 'b', 'c'])
      await pubsub.connectWith('peer-relay', ['a', 'b', 'c', 'd', 'e', 'f'])
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(db.address), false)
    })

    it('does not open every closed database for such a peer', async () => {
      const db = hold(fakeDatabase(fakeAddress('closed-book')))
      start()
      await handlers.sweepHeldOpen()
      assert.equal(service.wasClosedUnfollowed(db.address), true)
      await pubsub.connectWith('app', ['a', 'b', 'c', 'd', 'e', 'f'])
      await handlers.sweepHeldOpen()
      await delay(50)
      assert.deepEqual(synced, [])
    })

    it('finds the subscriptions field without decoding, and cannot be fooled by bytes it cannot skip', () => {
      assert.equal(mayCarrySubscriptions(subscriptionsRpc(['a'])), true)
      // Field 2 (a message) only, and field 3 (control) only.
      assert.equal(mayCarrySubscriptions(Uint8Array.from([0x12, 0x02, 0x0a, 0x00])), false)
      assert.equal(mayCarrySubscriptions(Uint8Array.from([0x1a, 0x00])), false)
      assert.equal(mayCarrySubscriptions(Uint8Array.from([0x12, 0x05, 0x00])), true, 'a length past the end')
      assert.equal(mayCarrySubscriptions(Uint8Array.from([0x13])), true, 'an unknown wire type')
      assert.equal(mayCarrySubscriptions(Uint8Array.from([0x12, 0x00, 0x0a, 0x00])), true)
    })

    it('is installed once per pubsub, and leaves what gossipsub reads as it was', async () => {
      const read = []
      const fake = {
        decodeRpc: () => ({}),
        getPeers: () => [],
        pipePeerReadStream: async (peerId, source) => {
          for await (const chunk of source) read.push(chunk)
        },
      }
      const first = trackUnreadableSubscriptions(fake)
      assert.equal(trackUnreadableSubscriptions(fake), first)
      const rpc = subscriptionsRpc(['a'])
      await fake.pipePeerReadStream('peer', (async function* () {
        yield rpc
      })())
      assert.deepEqual(read, [rpc])
    })
  })

  describe('messages Sync had not started on when it was stopped', () => {
    let directory
    let identity

    before(async () => {
      directory = await mkdtemp(join(tmpdir(), 'unfollowed-entry-'))
      const keystore = await KeyStore({ path: join(directory, 'keys') })
      const identities = await Identities({ keystore, path: join(directory, 'identities') })
      identity = await identities.createIdentity({ id: 'writer' })
    })

    after(async () => {
      if (directory) await rm(directory, { recursive: true, force: true })
    })

    it('are applied before the close, and their media pinned', async () => {
      const address = fakeAddress('queued-message')
      const cid = 'bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy'
      const entry = await Entry.encode(await Entry.create(identity, address, { op: 'ADD', value: { imageCid: cid } }))
      const joined = new Set()
      const log = {
        heads: async () => [],
        has: async (hash) => joined.has(hash),
        joinEntry: async (received) => {
          if (joined.has(received.hash)) return false
          joined.add(received.hash)
          return true
        },
      }
      const db = hold(fakeDatabase(address, { log }))
      const pinned = []
      service.enqueueImageCidsForPinning = (entries) => void pinned.push(...entries.map((each) => each.cid))
      service.watchDatabaseUpdates(db.address, db)
      start()
      // The relay hears the message; Sync queued it behind a slow task and
      // drops it when it is stopped.
      pubsub.dispatchEvent(new CustomEvent('message', { detail: { topic: address, data: entry.bytes, from: 'app' } }))
      service.heldOpenLastUsedAt.set(address, Date.now() - QUIET_MS * 2)
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(address), false)
      assert.deepEqual(Array.from(joined), [entry.hash], 'the entry of the dropped message was not joined')
      assert.deepEqual(pinned, [cid])
    })

    it('count as a use of the database', async () => {
      const db = hold(fakeDatabase(fakeAddress('messages')))
      start()
      pubsub.dispatchEvent(new CustomEvent('message', { detail: { topic: db.address, data: new Uint8Array([1]), from: 'app' } }))
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [])
    })
  })

  describe('what keeps a database open, each by itself', () => {
    it('an entry that arrived counts as a use', async () => {
      const db = hold(fakeDatabase(fakeAddress('updated')))
      service.watchDatabaseUpdates(db.address, db)
      service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
      start()
      db.events.emit('update', { payload: { value: {} } })
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [])
    })

    it('an on-demand heads exchange that is running', async () => {
      const db = hold(fakeDatabase(fakeAddress('on-demand')))
      service.knownDatabasesByAddress.add(db.address)
      service.loadManifest = async () => ({ name: 'on-demand', accessController: '/ipfs/zdpuFakeAccessController' })
      service.orbitdb = { open: async () => db }
      start()
      let release
      const gate = new Promise((resolve) => (release = resolve))
      const exchange = service.handleOnDemandHeadsProtocol(
        `/orbitdb/heads${db.address}`,
        { stream: {}, connection: {} },
        () => ({ handler: async () => await gate }),
      )
      await delay(50)
      service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [], 'closed under an on-demand heads exchange')
      release()
      await exchange
    })

    it('a sync of another database that works on its access-controller database', async () => {
      const ACL = fakeAddress('shared-controller')
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      let fail
      const gate = new Promise((resolve, reject) => (fail = reject))
      service.loadManifest = async () => ({ name: 'other', accessController: ACL })
      // The sync has the access-controller database in hand, before it opens
      // its own database.
      service.preOpenAccessController = async () => await gate
      start()
      const syncing = DatabaseService.prototype.syncAllOrbitDBRecords.call(service, fakeAddress('other-list'))
      await delay(50)
      await handlers.sweepHeldOpen()
      for (const each of [acl, db]) assert.deepEqual(each.done, [], `${each.address} was closed under a sync`)
      fail(new Error('test over'))
      await syncing.catch(() => {})
    })

    it('a /pinning/has-entry scan that is running', async () => {
      let release
      const gate = new Promise((resolve) => (release = resolve))
      const db = hold(fakeDatabase(fakeAddress('scanned')))
      db.all = async () => {
        await gate
        return []
      }
      start()
      const scan = service.hasLocalOrbitDBEntry(db.address, 'zdpuEntry')
      await delay(20)
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [], 'closed under an entry scan')
      release()
      await scan
    })

    it('a new instance held open while the relay waited to close the old one', async () => {
      const address = fakeAddress('replaced')
      const old = hold(fakeDatabase(address))
      const stream = { protocol: `/orbitdb/heads${address}`, status: 'open' }
      streams.push(stream)
      start()
      const sweep = handlers.sweepHeldOpen()
      await delay(100)
      const replacement = fakeDatabase(address)
      service.holdOpen(address, replacement)
      service.heldOpenLastUsedAt.set(address, Date.now() - QUIET_MS * 2)
      stream.status = 'closed'
      await sweep
      assert.deepEqual(old.done, [])
      assert.deepEqual(replacement.done, [], 'closed an instance it had not decided to close')
      assert.equal(service.pinnedOpenDatabases.get(address), replacement)
    })
  })

  it('forgets the use count of a database it closed', async () => {
    const db = hold(fakeDatabase(fakeAddress('counted-uses')))
    service.databaseUseCounts.set(db.address, 1)
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), false)
    assert.equal(service.databaseUseCounts.has(db.address), false)
  })

  it('finishes a close that has begun before the handlers are cleaned up', async () => {
    let release
    const closeGate = { promise: new Promise((resolve) => (release = resolve)) }
    const db = hold(fakeDatabase(fakeAddress('closing-at-stop'), { closeGate }))
    start()
    const sweep = handlers.sweepHeldOpen()
    await waitUntil(() => db.done.includes('closing'))
    let cleanedUp = false
    const cleanup = handlers.cleanup().then(() => (cleanedUp = true))
    handlers = undefined
    await delay(100)
    assert.equal(cleanedUp, false, 'cleaned up while a close was running')
    release()
    await Promise.all([sweep, cleanup])
    assert.deepEqual(db.done, ['sync stopped', 'closing', 'closed'])
  })

  it('queues the reopen of a followed database that does not open again less and less often', async () => {
    const db = hold(fakeDatabase(fakeAddress('does-not-reopen')))
    start()
    await handlers.sweepHeldOpen()
    pubsub.subscribers.set(db.address, ['app'])
    for (let look = 0; look < 10; look++) {
      await handlers.sweepHeldOpen()
      await delay(30)
    }
    // The first look queues one; the next may come a second later.
    assert.equal(synced.length, 1, `queued ${synced.length} times in 300 ms`)
    await delay(1100)
    await handlers.sweepHeldOpen()
    await waitUntil(() => synced.length === 2)
  })

  describe('with a cap', () => {
    it('closes the least recently used until the cap holds, whatever the quiet time', async () => {
      const dbs = [400, 300, 200, 100].map((agoMs) => hold(fakeDatabase(fakeAddress(`used-${agoMs}s-ago`)), agoMs * 1000))
      start({ quietMs: 0, max: 2, sweepMs: 3_600_000 })
      await handlers.sweepHeldOpen()
      assert.deepEqual(
        dbs.map((db) => service.isHeldOpen(db.address)),
        [false, false, true, true],
      )
      assert.deepEqual(service.heldOpenCounters, { closedQuiet: 0, closedCap: 2, reopened: 0 })
    })

    it('does not close one in the moment after a peer subscribed to it, although the cap is passed', async () => {
      const db = hold(fakeDatabase(fakeAddress('being-dialled')), 400_000)
      const followed = hold(fakeDatabase(fakeAddress('followed')), 400_000)
      pubsub.subscribers.set(followed.address, ['app'])
      relays.add('peer-relay')
      start({ quietMs: 0, max: 1, sweepMs: 3_600_000 })
      // The relay's OrbitDB is dialling this peer for its heads; no stream yet.
      pubsub.join(db.address, 'peer-relay')
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [], 'closed under a heads exchange that was being dialled')
      await delay(350)
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(db.address), false)
    })

    it('reads the count again before each close: one that left meanwhile counts', async () => {
      let release
      const closeGate = { promise: new Promise((resolve) => (release = resolve)) }
      const oldest = hold(fakeDatabase(fakeAddress('oldest'), { closeGate }), 400_000)
      const older = hold(fakeDatabase(fakeAddress('older')), 300_000)
      hold(fakeDatabase(fakeAddress('newer')), 200_000)
      hold(fakeDatabase(fakeAddress('newest')), 100_000)
      start({ quietMs: 0, max: 2, sweepMs: 3_600_000 })
      const sweep = handlers.sweepHeldOpen()
      await waitUntil(() => oldest.done.includes('closing'))
      // Another one leaves while the first close runs.
      service.pinnedOpenDatabases.delete(fakeAddress('newest'))
      release()
      await sweep
      assert.equal(service.isHeldOpen(older.address), true, 'closed below the cap')
    })

    it('leaves a followed database open although the cap is passed', async () => {
      const followed = hold(fakeDatabase(fakeAddress('followed')), 400_000)
      const alone = hold(fakeDatabase(fakeAddress('alone')), 1000)
      pubsub.subscribers.set(followed.address, ['app'])
      start({ quietMs: 0, max: 1, sweepMs: 3_600_000 })
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(followed.address), true)
      assert.equal(service.isHeldOpen(alone.address), false)
    })
  })

  describe('with an access-controller database', () => {
    const ACL = fakeAddress('access-controller')

    it('closes it together with the one database that reads it, never by itself', async () => {
      const acl = hold(fakeDatabase(ACL), QUIET_MS * 10)
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }), QUIET_MS / 2)
      // OrbitDB closes the controller's database with the database.
      db.access.close = async () => await acl.close()
      start()
      await handlers.sweepHeldOpen()
      assert.deepEqual(acl.done, [], 'closed under a database that is still open')

      service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(db.address), false)
      assert.equal(service.isHeldOpen(ACL), false, 'a closed database still counts as held open')
      assert.deepEqual(acl.done, ['sync stopped', 'closing', 'closed'])
      assert.equal(service.heldOpenCounters.closedQuiet, 2)
    })

    it('closes every database that reads it together with it, the access-controller database last and once', async () => {
      const acl = hold(fakeDatabase(ACL))
      const first = hold(fakeDatabase(fakeAddress('list-1'), { accessController: ACL }))
      const second = hold(fakeDatabase(fakeAddress('list-2'), { accessController: `/orbitdb-deferred/${ACL.slice(9)}` }))
      // OrbitDB closes the shared access-controller database with any reader.
      for (const db of [first, second]) db.access.close = async () => await acl.close()
      start()
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.equal(service.isHeldOpen(db.address), false, `${db.address} still open`)
      assert.deepEqual(first.done, ['sync stopped', 'closing', 'closed'])
      assert.deepEqual(second.done, ['sync stopped', 'closing', 'closed'])
      assert.deepEqual(acl.done, ['sync stopped', 'closing', 'closed'], 'closed more than once, or not at all')
      assert.equal(service.heldOpenCounters.closedQuiet, 3)
    })

    it('closes none of them while one reader is recent, followed, or open but not held open', async () => {
      const acl = hold(fakeDatabase(ACL))
      const first = hold(fakeDatabase(fakeAddress('list-1'), { accessController: ACL }))
      const second = hold(fakeDatabase(fakeAddress('list-2'), { accessController: ACL }), QUIET_MS / 2)
      start()
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.deepEqual(db.done, [], `${db.address} was closed (recent reader)`)

      service.heldOpenLastUsedAt.set(second.address, Date.now() - QUIET_MS * 2)
      pubsub.subscribers.set(second.address, ['app'])
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.deepEqual(db.done, [], `${db.address} was closed (followed reader)`)

      pubsub.subscribers.delete(second.address)
      for (const db of [acl, first, second]) service.heldOpenLastUsedAt.set(db.address, Date.now() - QUIET_MS * 2)
      // A third reader a sync or a heads exchange has open for a moment.
      service.openInstances.set(fakeAddress('list-3'), fakeDatabase(fakeAddress('list-3'), { accessController: ACL }))
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.deepEqual(db.done, [], `${db.address} was closed (reader in use)`)

      service.openInstances.delete(fakeAddress('list-3'))
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.equal(service.isHeldOpen(db.address), false)
    })

    it('closes none of them while the relay has a reader open for a moment, and all once it has closed it', async () => {
      const acl = hold(fakeDatabase(ACL))
      const held = hold(fakeDatabase(fakeAddress('list-1'), { accessController: ACL }))
      const reader = fakeDatabase(fakeAddress('list-2'), { accessController: ACL })
      service.loadManifest = async () => ({ name: 'list-2', accessController: ACL })
      service.orbitdb = { open: async () => reader }
      start()
      // As a sync or an on-demand heads exchange opens it.
      await service.retainOpenDatabase(reader.address)
      await handlers.sweepHeldOpen()
      for (const db of [acl, held]) assert.deepEqual(db.done, [], `${db.address} was closed under a reader in use`)

      reader.events.emit('close')
      await handlers.sweepHeldOpen()
      for (const db of [acl, held]) assert.equal(service.isHeldOpen(db.address), false)
    })

    it('counts the whole group against the cap', async () => {
      hold(fakeDatabase(ACL), 900_000)
      hold(fakeDatabase(fakeAddress('list-1'), { accessController: ACL }), 900_000)
      hold(fakeDatabase(fakeAddress('list-2'), { accessController: ACL }), 900_000)
      const newer = hold(fakeDatabase(fakeAddress('newer')), 1000)
      const newest = hold(fakeDatabase(fakeAddress('newest')), 500)
      start({ quietMs: 0, max: 2, sweepMs: 3_600_000 })
      await handlers.sweepHeldOpen()
      // Closing the group of three leaves two: nothing more is closed.
      assert.equal(service.pinnedOpenDatabases.size, 2)
      assert.equal(service.isHeldOpen(newer.address), true)
      assert.equal(service.isHeldOpen(newest.address), true)
      assert.equal(service.heldOpenCounters.closedCap, 3)
    })

    it('makes an open of the access-controller database wait for the close of its group', async () => {
      let release
      const closeGate = { promise: new Promise((resolve) => (release = resolve)) }
      const acl = hold(fakeDatabase(ACL, { closeGate }))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      db.access.close = async () => await acl.close()
      const opened = []
      service.loadManifest = async () => ({ name: 'acl', accessController: '/ipfs/zdpuFakeAccessController' })
      service.orbitdb = {
        open: async (address) => {
          opened.push(acl.done.includes('closed') ? 'a new instance' : 'the closing instance')
          return fakeDatabase(address)
        },
      }
      start()
      const sweep = handlers.sweepHeldOpen()
      await waitUntil(() => acl.done.includes('closing'))
      const reopening = service.retainOpenDatabase(ACL)
      await delay(100)
      assert.deepEqual(opened, [], 'opened while the close was running')
      release()
      await sweep
      await reopening
      assert.deepEqual(opened, ['a new instance'])
    })

    it('makes an open of another reader wait for the close of its access-controller database', async () => {
      // OrbitDB opens the access-controller database inside open(), where it
      // would be handed the instance that is closing.
      let release
      const closeGate = { promise: new Promise((resolve) => (release = resolve)) }
      const acl = hold(fakeDatabase(ACL, { closeGate }))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      db.access.close = async () => await acl.close()
      const opened = []
      service.loadManifest = async () => ({ name: 'other', accessController: ACL })
      service.orbitdb = {
        open: async (address) => {
          opened.push(acl.done.includes('closed') ? 'after the close' : 'during the close')
          return fakeDatabase(address, { accessController: ACL })
        },
      }
      start()
      const sweep = handlers.sweepHeldOpen()
      await waitUntil(() => acl.done.includes('closing'))
      const reopening = service.retainOpenDatabase(fakeAddress('other-list'))
      await delay(100)
      assert.deepEqual(opened, [], 'a reader of the closing access-controller database was opened')
      release()
      await sweep
      await reopening
      assert.deepEqual(opened, ['after the close'])
    })

    it('does not begin a close while an open that may be handed one of its databases is waiting', async () => {
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      let releaseOpen
      const openGate = new Promise((resolve) => (releaseOpen = resolve))
      service.loadManifest = async () => ({ name: 'other', accessController: ACL })
      service.orbitdb = {
        open: async (address) => {
          await openGate
          return fakeDatabase(address, { accessController: ACL })
        },
      }
      start()
      const opening = service.openDatabase(fakeAddress('other-list'))
      await delay(20)
      await handlers.sweepHeldOpen()
      for (const each of [acl, db]) assert.deepEqual(each.done, [], `${each.address} was closed under an open`)
      releaseOpen()
      await opening
    })

    it('holds back every close while an open whose manifest cannot be read runs', async () => {
      const db = hold(fakeDatabase(fakeAddress('unrelated')))
      let releaseOpen
      const openGate = new Promise((resolve) => (releaseOpen = resolve))
      service.loadManifest = async () => null
      service.orbitdb = {
        open: async (address) => {
          await openGate
          return fakeDatabase(address)
        },
      }
      start()
      const opening = service.openDatabase(fakeAddress('unknown-manifest'))
      await delay(20)
      await handlers.sweepHeldOpen()
      assert.deepEqual(db.done, [], 'closed while an open of unknown reach ran')
      releaseOpen()
      await opening
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(db.address), false)
    })

    it('keeps both while somebody follows either', async () => {
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      pubsub.subscribers.set(ACL, ['app'])
      start()
      await handlers.sweepHeldOpen()
      for (const each of [acl, db]) assert.deepEqual(each.done, [], `${each.address} was closed`)
    })

    it('does not close a database while a sync of another one works on its access-controller database', async () => {
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase(fakeAddress('list'), { accessController: ACL }))
      service.markBusy(ACL)
      start()
      await handlers.sweepHeldOpen()
      for (const each of [acl, db]) assert.deepEqual(each.done, [], `${each.address} was closed`)
    })
  })
})

async function waitUntil(predicate, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await delay(10)
  }
  assert.fail(`timed out after ${timeoutMs}ms`)
}

/** The number of subscriptions (top-level field 1) in an RPC. */
function countSubscriptions(bytes) {
  let count = 0
  let offset = 0
  while (offset < bytes.length) {
    const key = bytes[offset++]
    const length = bytes[offset++]
    if (key === 0x0a) count++
    offset += length
  }
  return count
}

/** A gossipsub RPC with these subscriptions (short topics only). */
function subscriptionsRpc(topics) {
  const bytes = []
  for (const topic of topics) {
    const name = Array.from(new TextEncoder().encode(topic))
    const subOpts = [0x08, 0x01, 0x12, name.length, ...name]
    bytes.push(0x0a, subOpts.length, ...subOpts)
  }
  return Uint8Array.from(bytes)
}
