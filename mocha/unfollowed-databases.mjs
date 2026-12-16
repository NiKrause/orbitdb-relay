import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'

import { DatabaseService } from '../dist/services/database.js'
import { chooseDatabasesToClose } from '../dist/services/unfollowed-databases.js'
import { heldOpenLimitsEnabled, heldOpenLimitsFromEnv, heldOpenSweepMs } from '../dist/config/held-open-env.js'
import { setupOrbitdbReplicationHandlers } from '../dist/services/orbitdb-replication-service.js'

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
    const limits = heldOpenLimitsFromEnv({})
    assert.deepEqual(limits, { quietMs: 0, max: 0 })
    assert.equal(heldOpenLimitsEnabled(limits), false)
  })

  it('take whole numbers above zero; anything else is off', () => {
    assert.deepEqual(heldOpenLimitsFromEnv({ RELAY_HELD_OPEN_QUIET_MS: '600000', RELAY_HELD_OPEN_MAX: '500' }), {
      quietMs: 600000,
      max: 500,
    })
    for (const value of ['0', '', '  ', '-5', 'soon', 'NaN']) {
      assert.deepEqual(heldOpenLimitsFromEnv({ RELAY_HELD_OPEN_QUIET_MS: value, RELAY_HELD_OPEN_MAX: value }), {
        quietMs: 0,
        max: 0,
      })
    }
    assert.equal(heldOpenLimitsEnabled({ quietMs: 0, max: 3 }), true)
    assert.equal(heldOpenLimitsEnabled({ quietMs: 3, max: 0 }), true)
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

  subscribe() {}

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
function fakeDatabase(address, { accessController, closeGate } = {}) {
  const db = {
    address,
    name: address,
    done: [],
    events: new EventEmitter(),
    access: { address: accessController ?? '/ipfs/zdpuFakeAccessController' },
    log: { heads: async () => [] },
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
    const quiet = hold(fakeDatabase('/orbitdb/quiet'))
    const recent = hold(fakeDatabase('/orbitdb/recent'), QUIET_MS / 2)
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
    const db = hold(fakeDatabase('/orbitdb/kept'), 10 ** 9)
    start({ quietMs: 0, max: 0 })
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one a connected app follows', async () => {
    const db = hold(fakeDatabase('/orbitdb/followed'))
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
    const followed = hold(fakeDatabase('/orbitdb/followed'), 5000)
    const alone = hold(fakeDatabase('/orbitdb/alone'), 5000)
    const syncing = hold(fakeDatabase('/orbitdb/syncing'), 5000)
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
    const db = hold(fakeDatabase('/orbitdb/relays-only'))
    relays.add('peer-relay')
    pubsub.subscribers.set(db.address, ['peer-relay'])
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), false)
  })

  it('does not close one that a relay and an app are subscribed to', async () => {
    const db = hold(fakeDatabase('/orbitdb/relay-and-app'))
    relays.add('peer-relay')
    pubsub.subscribers.set(db.address, ['peer-relay', 'app'])
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('closes nothing when the pubsub cannot name the subscribers of a topic', async () => {
    const db = hold(fakeDatabase('/orbitdb/unknown-followers'))
    pubsub.getSubscribers = undefined
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one a peer just subscribed to, relay or app', async () => {
    const db = hold(fakeDatabase('/orbitdb/just-subscribed'))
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
    const db = hold(fakeDatabase('/orbitdb/syncing'))
    service.syncInFlight.set(db.address, { promise: new Promise(() => {}), startedAt: Date.now() })
    start()
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [])
  })

  it('waits for a heads exchange that is running, and does not close while one still is', async () => {
    const db = hold(fakeDatabase('/orbitdb/exchanging'))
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
    const db = hold(fakeDatabase('/orbitdb/slow-exchange'))
    streams.push({ protocol: `/orbitdb/heads${db.address}`, status: 'open' })
    start()
    // 15 s, the longest the relay waits for heads in flight anywhere.
    await handlers.sweepHeldOpen()
    assert.deepEqual(db.done, [], 'closed under a heads exchange that was still running')
    assert.equal(service.isHeldOpen(db.address), true)
  })

  it('does not close one that an app began to follow while the relay waited for a heads exchange', async () => {
    const db = hold(fakeDatabase('/orbitdb/followed-meanwhile'))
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
    const db = hold(fakeDatabase('/orbitdb/late-stream'))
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
    const db = hold(fakeDatabase('/orbitdb/late-entry'))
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
    const db = hold(fakeDatabase('/orbitdb/reopened', { closeGate }))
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
    const db = hold(fakeDatabase('/orbitdb/comes-back'))
    start()
    await handlers.sweepHeldOpen()
    assert.equal(service.wasClosedUnfollowed(db.address), true)

    pubsub.join(db.address, 'app')
    await waitUntil(() => announced.includes(db.address))
    assert.deepEqual(synced, [db.address])
  })

  it('queues that sync from the next look when the subscription itself did not', async () => {
    const db = hold(fakeDatabase('/orbitdb/missed'))
    start()
    await handlers.sweepHeldOpen()
    // Subscribed, but no event reached the handler.
    pubsub.subscribers.set(db.address, ['app'])
    await handlers.sweepHeldOpen()
    await waitUntil(() => synced.includes(db.address))
  })

  it('counts a database as opened again when it is held open after a close', async () => {
    const db = hold(fakeDatabase('/orbitdb/counted'))
    start()
    await handlers.sweepHeldOpen()
    service.holdOpen(db.address, fakeDatabase(db.address))
    assert.equal(service.wasClosedUnfollowed(db.address), false)
    assert.deepEqual(service.heldOpenCounters, { closedQuiet: 1, closedCap: 0, reopened: 1 })
    const stats = service.createPinningHttpHandlers().getStats()
    assert.deepEqual(stats.heldOpen, { open: 1, closedNow: 0, closedQuiet: 1, closedCap: 0, reopened: 1 })
  })

  describe('with a cap', () => {
    it('closes the least recently used until the cap holds, whatever the quiet time', async () => {
      const dbs = [400, 300, 200, 100].map((agoMs) => hold(fakeDatabase(`/orbitdb/used-${agoMs}s-ago`), agoMs * 1000))
      start({ quietMs: 0, max: 2, sweepMs: 3_600_000 })
      await handlers.sweepHeldOpen()
      assert.deepEqual(
        dbs.map((db) => service.isHeldOpen(db.address)),
        [false, false, true, true],
      )
      assert.deepEqual(service.heldOpenCounters, { closedQuiet: 0, closedCap: 2, reopened: 0 })
    })

    it('does not close one in the moment after a peer subscribed to it, although the cap is passed', async () => {
      const db = hold(fakeDatabase('/orbitdb/being-dialled'), 400_000)
      const followed = hold(fakeDatabase('/orbitdb/followed'), 400_000)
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

    it('leaves a followed database open although the cap is passed', async () => {
      const followed = hold(fakeDatabase('/orbitdb/followed'), 400_000)
      const alone = hold(fakeDatabase('/orbitdb/alone'), 1000)
      pubsub.subscribers.set(followed.address, ['app'])
      start({ quietMs: 0, max: 1, sweepMs: 3_600_000 })
      await handlers.sweepHeldOpen()
      assert.equal(service.isHeldOpen(followed.address), true)
      assert.equal(service.isHeldOpen(alone.address), false)
    })
  })

  describe('with an access-controller database', () => {
    const ACL = '/orbitdb/access-controller'

    it('closes it together with the one database that reads it, never by itself', async () => {
      const acl = hold(fakeDatabase(ACL), QUIET_MS * 10)
      const db = hold(fakeDatabase('/orbitdb/list', { accessController: ACL }), QUIET_MS / 2)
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

    it('closes neither while two open databases read it', async () => {
      const acl = hold(fakeDatabase(ACL))
      const first = hold(fakeDatabase('/orbitdb/list-1', { accessController: ACL }))
      const second = hold(fakeDatabase('/orbitdb/list-2', { accessController: `/orbitdb-deferred/${ACL.slice(9)}` }))
      start()
      await handlers.sweepHeldOpen()
      for (const db of [acl, first, second]) assert.deepEqual(db.done, [], `${db.address} was closed`)
    })

    it('keeps both while somebody follows either', async () => {
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase('/orbitdb/list', { accessController: ACL }))
      pubsub.subscribers.set(ACL, ['app'])
      start()
      await handlers.sweepHeldOpen()
      for (const each of [acl, db]) assert.deepEqual(each.done, [], `${each.address} was closed`)
    })

    it('does not close a database while a sync of another one works on its access-controller database', async () => {
      const acl = hold(fakeDatabase(ACL))
      const db = hold(fakeDatabase('/orbitdb/list', { accessController: ACL }))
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
