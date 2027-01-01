import assert from 'node:assert/strict'

import { trackUnreadableSubscriptions } from '../dist/services/unreadable-subscriptions.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * Regression cover for the jam that stopped `either-thing-fatal-true.2n6.me`
 * from discovering databases over pubsub: two topic syncs that never finished
 * held both slots of the sync queue for good, so every topic announced after
 * them was queued and never run. From outside the process the node looked fine
 * — `connections` was healthy, and `POST /pinning/sync` still answered, because
 * the HTTP handler bypasses this queue entirely.
 */

class FakePubsub extends EventTarget {
  constructor() {
    super()
    this.subscribed = []
    this.hangingSubscribes = new Set()
  }

  // Synchronous and returning `undefined`, as `@libp2p/gossipsub` 16 does. This
  // fake used to be `async`, which is why nothing caught #66: `withDeadline`
  // called `.catch` on the return value and threw on the real one.
  subscribe(topic) {
    if (this.hangingSubscribes.has(topic)) {
      // A pubsub that hands back a promise and never settles it. Not gossipsub
      // 16, but `pubsub` is untyped at the call site, and this is the case the
      // subscribe deadline is there for.
      return new Promise(() => {})
    }
    this.subscribed.push(topic)
  }

  /** A message on the topic, as a writer's heads broadcast arrives. */
  publish(topic) {
    this.dispatchEvent(
      new CustomEvent('message', {
        detail: { topic, data: new Uint8Array() },
      }),
    )
  }

  announce(topic, peerId = '12D3KooWFakeRemotePeer') {
    this.dispatchEvent(
      new CustomEvent('subscription-change', {
        detail: {
          peerId,
          subscriptions: [{ topic, subscribe: true }],
        },
      }),
    )
  }
}

/** A pubsub that names who is subscribed to a topic, as gossipsub does. */
class SubscribersPubsub extends FakePubsub {
  constructor() {
    super()
    this.subscribers = new Map()
  }

  getSubscribers(topic) {
    return [...(this.subscribers.get(topic) ?? [])]
  }

  join(topic, peer) {
    if (!this.subscribers.has(topic)) this.subscribers.set(topic, new Set())
    this.subscribers.get(topic).add(peer)
  }

  leave(topic, peer) {
    this.subscribers.get(topic)?.delete(peer)
  }
}

/** A pubsub the relay can leave a topic of, as gossipsub's. */
class LeavablePubsub extends SubscribersPubsub {
  constructor() {
    super()
    this.left = []
  }

  unsubscribe(topic) {
    this.left.push(topic)
  }
}

function createFakeDatabaseService() {
  const state = {
    hangingTopics: new Set(),
    syncedTopics: [],
    syncStarts: [],
    prefetchedTopics: [],
    hangingPrefetches: new Set(),
    heldOpen: new Set(),
    rememberedPeers: [],
    fetchedChains: [],
    releases: new Map(),
    /** End a hanging sync: as synced, or with `false` as failed. */
    release: (topic, result) => state.releases.get(topic)?.(result),
  }

  return {
    state,
    prefetchManifestForLogging: async (topic) => {
      state.prefetchedTopics.push(topic)
      if (state.hangingPrefetches.has(topic)) {
        // A manifest nobody serves; the real one gives up after 5 s.
        await new Promise(() => {})
      }
    },
    getCachedDbName: () => undefined,
    rememberDatabasePeer: (topic) => {
      state.rememberedPeers.push(topic)
    },
    isHeldOpen: (topic) => state.heldOpen.has(topic),
    fetchManifestChain: async (topic) => {
      state.fetchedChains.push(topic)
      return { held: true, blocks: [], dbName: null }
    },
    syncAllOrbitDBRecords: async (topic) => {
      state.syncStarts.push(topic)
      if (state.hangingTopics.has(topic)) {
        // No abort path — exactly like the real OrbitDB/Helia call. Only the
        // test ends one, with `state.release`.
        const result = await new Promise((resolve) => state.releases.set(topic, resolve))
        if (result === false) return false
      }
      state.syncedTopics.push(topic)
    },
  }
}

async function waitFor(predicate, timeoutMs, label) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
  assert.fail(`timed out after ${timeoutMs}ms waiting for ${label}`)
}

const HANGING = [
  fakeAddress('zdpuHangingSettingsDbOne'),
  fakeAddress('zdpuHangingSettingsDbTwo'),
  fakeAddress('zdpuHangingSettingsDbThree'),
]
const HEALTHY = fakeAddress('zdpuHealthyPostsDb')

describe('orbitdb topic sync queue', function () {
  this.timeout(30000)

  let setupOrbitdbReplicationHandlers
  let handlers
  let previousEnv

  before(async () => {
    previousEnv = {
      timeout: process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS,
      cooldown: process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS,
      maxCooldown: process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS,
    }
    ;({ setupOrbitdbReplicationHandlers } = await import(
      '../dist/services/orbitdb-replication-service.js'
    ))
  })

  after(() => {
    for (const [key, value] of [
      ['RELAY_ORBITDB_SYNC_TIMEOUT_MS', previousEnv.timeout],
      ['RELAY_ORBITDB_SYNC_COOLDOWN_MS', previousEnv.cooldown],
      ['RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS', previousEnv.maxCooldown],
    ]) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
  })

  afterEach(async () => {
    await handlers?.cleanup()
    handlers = undefined
  })

  it('keeps running new topics while other syncs hang', async () => {
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '300'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    for (const topic of HANGING) databaseService.state.hangingTopics.add(topic)

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    // Three databases that never finish, against a queue with two slots.
    for (const topic of HANGING) pubsub.announce(topic)
    await waitFor(
      () => databaseService.state.syncStarts.length === 2,
      2000,
      'both queue slots to be occupied',
    )

    // A healthy database announced while the queue is full. Before the timeout
    // existed this sync never started, no matter how long the relay ran.
    pubsub.announce(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HEALTHY),
      5000,
      'the healthy database to be synced',
    )

    const stats = handlers.getQueueStats()
    assert.ok(
      stats.timedOutSyncs >= 2,
      `expected the hanging syncs to time out, got ${stats.timedOutSyncs}`,
    )
    assert.ok(
      stats.cooldownTopics >= 1,
      `expected timed-out topics to be in cooldown, got ${stats.cooldownTopics}`,
    )
  })

  it('holds a timed-out topic back instead of re-queueing it at once', async () => {
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '200'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '60000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '60000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.hangingTopics.add(HANGING[0])

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HANGING[0])
    await waitFor(
      () => handlers.getQueueStats().timedOutSyncs === 1,
      3000,
      'the hanging sync to time out',
    )

    // Re-announcement during the cooldown must not start the sync again;
    // otherwise a permanently broken database still owns a slot continuously.
    for (let i = 0; i < 5; i++) pubsub.announce(HANGING[0])
    await new Promise((resolve) => setTimeout(resolve, 300))

    assert.equal(databaseService.state.syncStarts.length, 1)
    assert.equal(handlers.getQueueStats().cooldownTopics, 1)
  })

  it('clears a topic\'s backoff once its sync succeeds', async () => {
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '200'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '250'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '250'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.hangingTopics.add(HANGING[0])

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HANGING[0])
    await waitFor(
      () => handlers.getQueueStats().timedOutSyncs === 1,
      3000,
      'the hanging sync to time out',
    )

    databaseService.state.hangingTopics.delete(HANGING[0])
    await waitFor(
      () => handlers.getQueueStats().cooldownTopics === 0,
      3000,
      'the cooldown to elapse',
    )

    pubsub.announce(HANGING[0])
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HANGING[0]),
      3000,
      'the recovered database to be synced',
    )
    assert.equal(handlers.getQueueStats().cooldownTopics, 0)
  })

  it('does not let a hanging subscribe hold a slot', async () => {
    // Where the deployed relay actually hung: every timed-out task stopped
    // inside the subscribe step, before it reached any sync work.
    process.env.RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS = '200'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    pubsub.hangingSubscribes.add(HEALTHY)

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HEALTHY)
    // Without the deadline the task would sit in subscribe for the full 10 s
    // sync timeout; with it, the sync runs as soon as subscribing gives up.
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HEALTHY),
      3000,
      'the sync to run despite a hanging subscribe',
    )
    assert.equal(handlers.getQueueStats().timedOutSyncs, 0)
  })

  it('subscribes a new topic once and prefetches its manifest (#66)', async () => {
    // gossipsub 16's subscribe returns `undefined`. From 0.10.7 the relay called
    // `.catch` on that and threw, so every explicit subscribe failed: the topic
    // never reached the subscribed set, the manifest prefetch never ran, and
    // each later sync of the topic subscribed — and failed — all over again.
    process.env.RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.length === 1,
      3000,
      'the first sync',
    )
    await waitFor(
      () => databaseService.state.prefetchedTopics.includes(HEALTHY),
      3000,
      'the manifest prefetch',
    )

    // Announced again: the sync runs again, the subscribe does not.
    pubsub.announce(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.length === 2,
      3000,
      'the second sync',
    )
    assert.deepEqual(pubsub.subscribed, [HEALTHY])
    assert.deepEqual(databaseService.state.prefetchedTopics, [HEALTHY])
  })

  it('does not hold the slot for the logging prefetch', async () => {
    // The prefetch only names the topic in a log line, and the sync loads the
    // same manifest first thing. Awaited, a manifest nobody serves would cost
    // the slot its timeout twice.
    process.env.RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.hangingPrefetches.add(HEALTHY)

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HEALTHY),
      1000,
      'the sync to run while the prefetch hangs',
    )
    assert.deepEqual(databaseService.state.prefetchedTopics, [HEALTHY])
  })

  it('queues no sync for a database the relay holds open (#66)', async () => {
    // OrbitDB replicates a database the relay holds open by itself. Every
    // message on its topic used to queue another full sync regardless, and a
    // busy database kept a slot from the ones the relay had not seen yet.
    process.env.RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const OPEN = fakeAddress('zdpuHeldOpenTodoList')
    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.heldOpen.add(OPEN)

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    for (let i = 0; i < 20; i++) {
      pubsub.publish(OPEN)
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
    pubsub.announce(OPEN)

    // A database the relay does not hold open still syncs on a message.
    pubsub.publish(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HEALTHY),
      3000,
      'the database that is not held open to sync',
    )

    assert.deepEqual(databaseService.state.syncStarts, [HEALTHY])
    assert.equal(handlers.getQueueStats().queuedTopics, 0)
  })

  it('names the topics currently holding a slot', async () => {
    process.env.RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '5000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '5000'

    const pubsub = new FakePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.hangingTopics.add(HANGING[0])

    handlers = setupOrbitdbReplicationHandlers(
      { services: { pubsub } },
      databaseService,
    )

    pubsub.announce(HANGING[0])
    await waitFor(
      () => handlers.getQueueStats().activeTopics.length === 1,
      3000,
      'the running topic to be reported',
    )

    const [entry] = handlers.getQueueStats().activeTopics
    assert.equal(entry.topic, HANGING[0])
    assert.ok(
      Number.isFinite(entry.runningMs) && entry.runningMs >= 0,
      `expected a runtime for the held slot, got ${entry.runningMs}`,
    )

    // A finished topic must not linger in the readout.
    databaseService.state.hangingTopics.delete(HANGING[0])
    pubsub.announce(HEALTHY)
    await waitFor(
      () => databaseService.state.syncedTopics.includes(HEALTHY),
      5000,
      'the healthy topic to finish',
    )
    assert.ok(
      !handlers.getQueueStats().activeTopics.some((e) => e.topic === HEALTHY),
      'a finished topic should not be reported as active',
    )
  })
})

describe('a failed topic sync tried again', function () {
  this.timeout(30000)

  const TOPIC = fakeAddress('zdpuPrivateProjectWhoseControllerBlockWasLate')
  const APP = '12D3KooWFakeAppStillSubscribed'
  const RELAY = '12D3KooWFakePeerRelay'

  /**
   * A database service whose sync of a topic fails the first `failures` times,
   * as `DatabaseService.syncAllOrbitDBRecords` reports it: `false`.
   */
  const createFailingDatabaseService = ({ failures = Infinity, holdsOnDisk = true } = {}) => {
    const service = createFakeDatabaseService()
    service.state.failures = failures
    service.syncAllOrbitDBRecords = async (topic) => {
      service.state.syncStarts.push(topic)
      if (service.state.syncStarts.filter((t) => t === topic).length <= service.state.failures) return false
      service.state.syncedTopics.push(topic)
      return true
    }
    service.holdsOnDisk = async () => holdsOnDisk
    return service
  }

  const starts = (service) => service.state.syncStarts.filter((topic) => topic === TOPIC).length
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

  let handlers
  let previousEnv
  let setupOrbitdbReplicationHandlers

  before(async () => {
    ;({ setupOrbitdbReplicationHandlers } = await import(
      '../dist/services/orbitdb-replication-service.js'
    ))
    previousEnv = {
      RELAY_ORBITDB_SYNC_RETRY_MS: process.env.RELAY_ORBITDB_SYNC_RETRY_MS,
      RELAY_ORBITDB_SYNC_RETRIES: process.env.RELAY_ORBITDB_SYNC_RETRIES,
      RELAY_ORBITDB_SYNC_TIMEOUT_MS: process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS,
      RELAY_ORBITDB_SYNC_COOLDOWN_MS: process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS,
      RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS: process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS,
    }
  })

  beforeEach(() => {
    process.env.RELAY_ORBITDB_SYNC_RETRY_MS = '50'
    process.env.RELAY_ORBITDB_SYNC_RETRIES = '5'
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '10000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '60000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '60000'
  })

  afterEach(async () => {
    await handlers?.cleanup()
    handlers = undefined
  })

  after(() => {
    for (const [key, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
  })

  it('runs it again while an app is subscribed, with no new message', async () => {
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService({ failures: 2 })
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => databaseService.state.syncedTopics.includes(TOPIC), 3000, 'the third sync to hold it')
    assert.equal(starts(databaseService), 3)
    assert.equal(handlers.getQueueStats().retryingTopics, 0)
    // Held: nothing is tried again.
    await pause(300)
    assert.equal(starts(databaseService), 3)
  })

  it('waits longer before each attempt', async () => {
    process.env.RELAY_ORBITDB_SYNC_RETRY_MS = '100'
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService({ failures: 3 })
    const startedAt = []
    const sync = databaseService.syncAllOrbitDBRecords
    databaseService.syncAllOrbitDBRecords = async (topic) => {
      startedAt.push(Date.now())
      return await sync(topic)
    }
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => databaseService.state.syncedTopics.includes(TOPIC), 5000, 'the fourth sync to hold it')
    const gaps = startedAt.slice(1).map((at, i) => at - startedAt[i])
    // 100, 200, 400 ms, each give or take the timers.
    assert.ok(gaps[0] >= 90, `first gap ${gaps[0]} ms`)
    assert.ok(gaps[1] >= 190, `second gap ${gaps[1]} ms`)
    assert.ok(gaps[2] >= 390, `third gap ${gaps[2]} ms`)
  })

  it('stops once no app is subscribed', async () => {
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService()
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 1, 3000, 'the first sync')
    pubsub.leave(TOPIC, APP)
    await pause(600)
    assert.equal(starts(databaseService), 1, 'tried again for nobody')
    assert.equal(handlers.getQueueStats().retryingTopics, 0)
  })

  it('gives up after RELAY_ORBITDB_SYNC_RETRIES attempts', async () => {
    process.env.RELAY_ORBITDB_SYNC_RETRY_MS = '20'
    process.env.RELAY_ORBITDB_SYNC_RETRIES = '3'
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService()
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 4, 3000, 'the first sync and three more')
    await pause(500)
    assert.equal(starts(databaseService), 4)
    assert.equal(handlers.getQueueStats().retryingTopics, 0)

    // A new subscription still syncs it, as before.
    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 5, 3000, 'the sync of the new subscription')
  })

  it('does not count a peer relay as an app', async () => {
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, RELAY)
    const databaseService = createFailingDatabaseService()
    const peerRelays = {
      isPeerRelay: () => false,
      isKnownPeerRelay: (peer) => String(peer) === RELAY,
    }
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService, { peerRelays })

    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 1, 3000, 'the first sync')
    await pause(500)
    assert.equal(starts(databaseService), 1, 'tried again for another relay')
  })

  it('does not try again a database whose manifest the relay does not hold', async () => {
    // Nothing shows such a database exists: a subscription alone could make
    // the relay spend a slot on it again and again.
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService({ holdsOnDisk: false })
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 1, 3000, 'the first sync')
    await pause(500)
    assert.equal(starts(databaseService), 1)
  })

  it('does not try again for a pubsub that cannot name subscribers', async () => {
    const pubsub = new FakePubsub()
    const databaseService = createFailingDatabaseService()
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => starts(databaseService) === 1, 3000, 'the first sync')
    await pause(500)
    assert.equal(starts(databaseService), 1)
  })

  it('leaves a sync that timed out to its cooldown', async () => {
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '100'
    const pubsub = new SubscribersPubsub()
    pubsub.join(TOPIC, APP)
    const databaseService = createFailingDatabaseService()
    databaseService.state.hangingTopics.add(TOPIC)
    databaseService.syncAllOrbitDBRecords = async (topic) => {
      databaseService.state.syncStarts.push(topic)
      await new Promise(() => {})
    }
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.announce(TOPIC)
    await waitFor(() => handlers.getQueueStats().timedOutSyncs === 1, 3000, 'the sync to time out')
    await pause(500)
    assert.equal(starts(databaseService), 1)
    assert.equal(handlers.getQueueStats().cooldownTopics, 1)
  })
})

describe('a database nobody connected has any more', function () {
  this.timeout(30000)

  // OrbitDB asks for a manifest, or for an access controller's block, for 30 s,
  // also when whoever announced the database has left and nobody else has it.
  // Two visitors' databases took
  // both slots that long, and every other one waited. The syncs here end only
  // with the test, so a slot is free early only when it was given back.
  const GONE = ['One', 'Two', 'Three', 'Four'].map((name) => fakeAddress(`zdpuWolkenfabrikGone${name}`))
  const NEW = fakeAddress('zdpuWolkenfabrikNewBook')
  const VISITOR = '12D3KooWFakeVisitor'
  const APP = '12D3KooWFakeAppWithANewBook'
  const RELAY = '12D3KooWFakePeerRelay'
  const peerRelays = {
    isPeerRelay: (peer) => String(peer) === RELAY,
    isKnownPeerRelay: (peer) => String(peer) === RELAY,
  }

  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

  let handlers
  let previousEnv
  let setupOrbitdbReplicationHandlers

  before(async () => {
    ;({ setupOrbitdbReplicationHandlers } = await import(
      '../dist/services/orbitdb-replication-service.js'
    ))
    previousEnv = {
      RELAY_ORBITDB_SYNC_TIMEOUT_MS: process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS,
      RELAY_ORBITDB_SYNC_COOLDOWN_MS: process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS,
      RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS: process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS,
      RELAY_ORBITDB_SYNC_HANDED_BACK_MAX: process.env.RELAY_ORBITDB_SYNC_HANDED_BACK_MAX,
      RELAY_ORBITDB_SYNC_RETRY_MS: process.env.RELAY_ORBITDB_SYNC_RETRY_MS,
    }
    // Longer than any of these tests: nothing here is a timeout's doing.
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '60000'
    process.env.RELAY_ORBITDB_SYNC_COOLDOWN_MS = '60000'
    process.env.RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS = '60000'
  })

  afterEach(async () => {
    // `cleanup` waits for running syncs, which hang here on purpose.
    void handlers?.cleanup()
    handlers = undefined
    delete process.env.RELAY_ORBITDB_SYNC_HANDED_BACK_MAX
    delete process.env.RELAY_ORBITDB_SYNC_RETRY_MS
  })

  after(() => {
    for (const [key, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
  })

  /**
   * A relay whose syncs of {@link GONE} hang. It has the manifest alone of
   * `manifests`, and a copy of `copies`.
   */
  const relayWith = ({ manifests = [], copies = [], options } = {}) => {
    const pubsub = new SubscribersPubsub()
    const databaseService = createFakeDatabaseService()
    for (const topic of GONE) databaseService.state.hangingTopics.add(topic)
    databaseService.holdsOnDisk = async (topic) => manifests.includes(topic) || copies.includes(topic)
    databaseService.hasCopy = (topic) => copies.includes(topic)
    databaseService.announceHeads = async () => {}
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService, options)
    return {
      pubsub,
      databaseService,
      state: databaseService.state,
      subscribe: (peer, topic) => {
        pubsub.join(topic, peer)
        pubsub.announce(topic)
      },
      leaves: (peer) => {
        for (const topic of pubsub.subscribers.keys()) pubsub.leave(topic, peer)
      },
    }
  }

  it('gives its slot back, or takes none, and a new database is synced at once', async () => {
    const { state, subscribe, leaves } = relayWith()
    // Two take the slots, two wait behind them.
    for (const topic of GONE) subscribe(VISITOR, topic)
    await waitFor(() => handlers.getQueueStats().active === 2, 2000, 'both slots to be taken')
    leaves(VISITOR)
    subscribe(APP, NEW)
    await waitFor(() => state.syncedTopics.includes(NEW), 4000, 'the new database to be synced')
    assert.deepEqual(state.syncStarts, [GONE[0], GONE[1], NEW], 'one of a visitor who left was started')
    const stats = handlers.getQueueStats()
    assert.deepEqual(
      [stats.waiting, stats.queuedTopics, stats.cooldownTopics, stats.timedOutSyncs],
      [0, 0, 0, 0],
    )
    // The two that gave their slots back are still at work, and are counted.
    assert.deepEqual([stats.detached, stats.handedBackSyncs], [2, 2])
  })

  it('gives its slot back, or takes none, also when the relay has its manifest alone', async () => {
    // The fast lane has it within moments; that alone does not open a database.
    const { state, subscribe, leaves } = relayWith({ manifests: GONE })
    for (const topic of GONE) subscribe(VISITOR, topic)
    await waitFor(() => handlers.getQueueStats().active === 2, 2000, 'both slots to be taken')
    leaves(VISITOR)
    subscribe(APP, NEW)
    await waitFor(() => state.syncedTopics.includes(NEW), 4000, 'the new database to be synced')
    assert.deepEqual(state.syncStarts, [GONE[0], GONE[1], NEW], 'one of a visitor who left was started')
  })

  it('is waited for again, not begun again, when it is announced again', async () => {
    // A pass cannot be stopped, so the one that gave its slot back is still
    // at work. The database service would only let a second one join it and
    // answer "done" after a short wait, whatever became of the first.
    const { state, subscribe, leaves } = relayWith()
    for (const topic of GONE) subscribe(VISITOR, topic)
    await waitFor(() => handlers.getQueueStats().active === 2, 2000, 'both slots to be taken')
    leaves(VISITOR)
    await waitFor(() => handlers.getQueueStats().queuedTopics === 0, 4000, 'the queue to be empty')

    // One whose sync was running, and one that never had its turn.
    state.hangingTopics.delete(GONE[3])
    subscribe(VISITOR, GONE[0])
    subscribe(VISITOR, GONE[3])
    await waitFor(() => state.syncedTopics.includes(GONE[3]), 500, 'the one that never had its turn to be synced')
    assert.equal(state.syncStarts.filter((topic) => topic === GONE[0]).length, 1, 'begun a second time')
    let stats = handlers.getQueueStats()
    assert.deepEqual([stats.active, stats.detached], [1, 1], 'the pass is in a slot again')
    assert.equal(stats.activeTopics[0].topic, GONE[0])

    state.release(GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 0, 500, 'the pass to end')
    assert.ok(state.syncedTopics.includes(GONE[0]))
    // Synced and done with: the next announcement begins a pass of its own.
    state.hangingTopics.clear()
    subscribe(VISITOR, GONE[0])
    await waitFor(() => state.syncStarts.filter((topic) => topic === GONE[0]).length === 2, 500, 'a new pass')
  })

  it('is run again when the pass it waited for again fails', async () => {
    process.env.RELAY_ORBITDB_SYNC_RETRY_MS = '50'
    const { state, subscribe, leaves } = relayWith({ manifests: [GONE[0]] })
    const starts = () => state.syncStarts.filter((topic) => topic === GONE[0]).length
    subscribe(VISITOR, GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    leaves(VISITOR)
    await waitFor(() => handlers.getQueueStats().active === 0, 3000, 'the slot to be given back')

    subscribe(APP, GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the pass to be waited for again')
    assert.equal(starts(), 1)
    state.hangingTopics.clear()
    state.release(GONE[0], false)
    await waitFor(() => state.syncedTopics.includes(GONE[0]), 2000, 'the sync to be run again')
    assert.equal(starts(), 2)
  })

  it('gives its slot back when only another relay is subscribed to it', async () => {
    // A relay subscribes to a topic when it begins a sync, before it has
    // anything of the database. Two connected relays asked for a database
    // nobody serves held each other's slot.
    const { subscribe, leaves, pubsub } = relayWith({ options: { peerRelays } })
    pubsub.join(GONE[0], RELAY)
    subscribe(VISITOR, GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    leaves(VISITOR)
    await waitFor(() => handlers.getQueueStats().active === 0, 3000, 'the slot to be given back')
  })

  it('takes no slot for another relay when it has the manifest alone', async () => {
    // What the fast lane left on disk does not open a database; the other
    // relay sent its subscriptions again at every reconnect.
    const { state, pubsub } = relayWith({ manifests: [GONE[0]], copies: [NEW], options: { peerRelays } })
    pubsub.join(GONE[0], RELAY)
    pubsub.join(NEW, RELAY)
    pubsub.announce(GONE[0], RELAY)
    pubsub.announce(NEW, RELAY)
    // A copy is opened for the other relay, as before.
    await waitFor(() => state.syncedTopics.includes(NEW), 2000, 'the copy to be opened')
    await waitFor(() => handlers.getQueueStats().queuedTopics === 0, 2000, 'the queue to be empty')
    assert.deepEqual(state.syncStarts, [NEW])
  })

  it('gives back only so many slots at a time', async () => {
    // A slot given back is one more sync at work: without a bound, whoever
    // subscribes, waits a second and leaves starts as many as it likes.
    process.env.RELAY_ORBITDB_SYNC_HANDED_BACK_MAX = '1'
    const { state, subscribe, leaves } = relayWith()
    subscribe(VISITOR, GONE[0])
    subscribe(VISITOR, GONE[1])
    await waitFor(() => handlers.getQueueStats().active === 2, 2000, 'both slots to be taken')
    leaves(VISITOR)
    await pause(2500)
    let stats = handlers.getQueueStats()
    assert.deepEqual([stats.active, stats.detached, stats.handedBackSyncs], [1, 1, 1])
    assert.equal(stats.activeTopics[0].topic, GONE[1])

    // The one that ran on has ended: the other may give its slot back.
    state.release(GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 0, 3000, 'the second slot to be given back')
    stats = handlers.getQueueStats()
    assert.deepEqual([stats.detached, stats.handedBackSyncs], [1, 2])
  })

  it('gives no slot back when that is switched off', async () => {
    process.env.RELAY_ORBITDB_SYNC_HANDED_BACK_MAX = '0'
    const { subscribe, leaves } = relayWith()
    subscribe(VISITOR, GONE[0])
    subscribe(VISITOR, GONE[1])
    await waitFor(() => handlers.getQueueStats().active === 2, 2000, 'both slots to be taken')
    leaves(VISITOR)
    await pause(2500)
    const stats = handlers.getQueueStats()
    assert.deepEqual([stats.active, stats.detached, stats.handedBackSyncs], [2, 0, 0])
  })

  it('keeps its slot while somebody is subscribed', async () => {
    const { state, subscribe, leaves, pubsub } = relayWith()
    subscribe(VISITOR, GONE[0])
    pubsub.join(GONE[0], APP)
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    leaves(VISITOR)
    await pause(2500)
    assert.equal(handlers.getQueueStats().active, 1)
    assert.deepEqual(state.syncStarts, [GONE[0]])
  })

  it('is synced all the same when the relay has a copy of it', async () => {
    const { state, subscribe, leaves } = relayWith({ copies: [NEW, GONE[0]] })
    subscribe(VISITOR, NEW)
    subscribe(VISITOR, GONE[0])
    leaves(VISITOR)
    await waitFor(() => state.syncedTopics.includes(NEW), 2000, 'the held database to be synced')
    await pause(2500)
    assert.equal(handlers.getQueueStats().active, 1, 'a running sync of a held database lost its slot')
  })

  it('is not given up by a database service that cannot tell what it has', async () => {
    // Nobody is subscribed when its turn comes, and nobody later.
    const { pubsub, databaseService } = relayWith()
    delete databaseService.hasCopy
    pubsub.publish(GONE[0])
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    await pause(2500)
    assert.equal(handlers.getQueueStats().active, 1)
  })

  it('is not given up while a peer is connected whose subscriptions could not be read', async () => {
    // "Not known" is not "nobody": that peer may be the one that has it.
    const { subscribe, leaves, pubsub } = relayWith()
    const tracker = trackUnreadableSubscriptions(pubsub)
    let unreadable = [APP]
    tracker.peers = () => unreadable
    subscribe(VISITOR, GONE[0])
    leaves(VISITOR)
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    await pause(2500)
    assert.equal(handlers.getQueueStats().active, 1)
    // Gone as well: now nobody has it.
    unreadable = []
    await waitFor(() => handlers.getQueueStats().active === 0, 3000, 'the slot to be given back')
  })
})

describe('a topic that is not the address of a database', function () {
  this.timeout(30000)

  // Whoever is connected chooses the topics it subscribes to and publishes
  // on. OrbitDB opens a string that is no address as the name of a new
  // database, and parsing a long one takes long.
  const APP = '12D3KooWFakeAppWithAnOddTopic'
  const NOT_ADDRESSES = {
    'a name': '/orbitdb/some-name',
    'the prefix alone': '/orbitdb/',
    'an address with a path below it': `${fakeAddress('a book')}/name`,
    'an address with a line after it': `${fakeAddress('a book')}\n`,
    'a long text': `/orbitdb/z${'A'.repeat(200_000)}`,
  }

  let handlers
  let setupOrbitdbReplicationHandlers

  before(async () => {
    ;({ setupOrbitdbReplicationHandlers } = await import(
      '../dist/services/orbitdb-replication-service.js'
    ))
  })

  afterEach(async () => {
    await handlers?.cleanup()
    handlers = undefined
  })

  for (const [label, topic] of Object.entries(NOT_ADDRESSES)) {
    it(`is not acted on: ${label}`, async () => {
      const pubsub = new SubscribersPubsub()
      const databaseService = createFakeDatabaseService()
      handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

      pubsub.join(topic, APP)
      pubsub.announce(topic, APP)
      pubsub.publish(topic)
      await new Promise((resolve) => setTimeout(resolve, 200))

      const { state } = databaseService
      assert.deepEqual(
        [state.rememberedPeers, state.fetchedChains, state.prefetchedTopics, state.syncStarts, pubsub.subscribed],
        [[], [], [], [], []],
      )
      assert.equal(handlers.getQueueStats().queuedTopics, 0)
    })
  }

  it('is acted on when it is one', async () => {
    const topic = fakeAddress('a book')
    const pubsub = new SubscribersPubsub()
    const databaseService = createFakeDatabaseService()
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService)

    pubsub.join(topic, APP)
    pubsub.announce(topic, APP)
    await waitFor(() => databaseService.state.syncedTopics.includes(topic), 2000, 'the sync')
    assert.deepEqual(databaseService.state.rememberedPeers, [topic])
    assert.deepEqual(pubsub.subscribed, [topic])
  })
})

describe('a topic the relay subscribed to ahead of a sync', function () {
  this.timeout(30000)

  // The relay subscribes to a topic when it begins a sync, so that an app
  // sends its heads before the database is open here. It never left one:
  // every topic anybody announced stayed among its subscriptions, which it
  // sends in one message to each peer that connects.
  const TOPIC = fakeAddress('a book its reader closed')
  const VISITOR = '12D3KooWFakeVisitor'
  const APP = '12D3KooWFakeAppStillThere'
  const RELAY = '12D3KooWFakePeerRelay'
  const peerRelays = {
    isPeerRelay: (peer) => String(peer) === RELAY,
    isKnownPeerRelay: (peer) => String(peer) === RELAY,
  }
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

  let handlers
  let previousEnv
  let setupOrbitdbReplicationHandlers

  before(async () => {
    ;({ setupOrbitdbReplicationHandlers } = await import(
      '../dist/services/orbitdb-replication-service.js'
    ))
    previousEnv = {
      RELAY_ORBITDB_SYNC_TIMEOUT_MS: process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS,
      RELAY_ORBITDB_TOPIC_LEAVE_MS: process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS,
    }
    process.env.RELAY_ORBITDB_SYNC_TIMEOUT_MS = '60000'
  })

  afterEach(async () => {
    void handlers?.cleanup()
    handlers = undefined
    delete process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS
  })

  after(() => {
    for (const [key, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
  })

  /** A relay, and whether OrbitDB is subscribed to a topic (`undefined`: it cannot be asked). */
  const relayWith = ({ orbitdbSubscribed = () => false, ...options } = {}) => {
    const pubsub = new LeavablePubsub()
    const databaseService = createFakeDatabaseService()
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService, {
      ...options,
      ...(orbitdbSubscribed != null ? { orbitdbSubscribed } : {}),
    })
    return {
      pubsub,
      state: databaseService.state,
      subscribe: (peer, topic) => {
        pubsub.join(topic, peer)
        pubsub.announce(topic, peer)
      },
      awaited: () => handlers.getQueueStats().awaitedTopics,
    }
  }

  /** A visitor subscribes, the sync ends, the visitor leaves. */
  const visitedAndLeft = async (relay, topic = TOPIC) => {
    relay.subscribe(VISITOR, topic)
    await waitFor(() => relay.state.syncedTopics.includes(topic), 2000, 'the sync to end')
    await waitFor(() => handlers.getQueueStats().queuedTopics === 0, 2000, 'the queue to be empty')
    assert.deepEqual([relay.pubsub.subscribed, relay.pubsub.left, relay.awaited()], [[topic], [], 1])
    relay.pubsub.leave(topic, VISITOR)
  }

  it('is left once nobody is on it, and subscribed to again for the next sync', async () => {
    const relay = relayWith()
    await visitedAndLeft(relay)
    handlers.leaveUnusedTopics()
    assert.deepEqual([relay.pubsub.left, relay.awaited()], [[TOPIC], 0])

    relay.subscribe(VISITOR, TOPIC)
    await waitFor(() => relay.pubsub.subscribed.length === 2, 2000, 'the second subscription')
  })

  it('is left by itself, on a timer', async () => {
    // gossipsub tells of no topic when a peer disconnects.
    process.env.RELAY_ORBITDB_TOPIC_LEAVE_MS = '100'
    const relay = relayWith()
    await visitedAndLeft(relay)
    await waitFor(() => relay.pubsub.left.length === 1, 3000, 'the relay to leave the topic')
  })

  it('is kept while an app is subscribed to it', async () => {
    // The app's next message on the topic is what syncs a database whose
    // sync failed.
    const relay = relayWith()
    relay.pubsub.join(TOPIC, APP)
    await visitedAndLeft(relay)
    handlers.leaveUnusedTopics()
    assert.deepEqual([relay.pubsub.left, relay.awaited()], [[], 1])
  })

  it('is not kept for another relay', async () => {
    const relay = relayWith({ peerRelays })
    relay.pubsub.join(TOPIC, RELAY)
    await visitedAndLeft(relay)
    handlers.leaveUnusedTopics()
    assert.deepEqual([relay.pubsub.left, relay.awaited()], [[TOPIC], 0])
  })

  it('is not left when OrbitDB is subscribed to it: only the note goes', async () => {
    // gossipsub keeps no count of who asked: leaving would end OrbitDB's
    // subscription, and an open database would hear nothing more.
    // The note goes at the end of the sync, with the visitor still there:
    // from then on the subscription is OrbitDB's to end.
    const relay = relayWith({ orbitdbSubscribed: (topic) => topic === TOPIC })
    relay.subscribe(VISITOR, TOPIC)
    await waitFor(() => relay.state.syncedTopics.includes(TOPIC), 2000, 'the sync to end')
    await waitFor(() => handlers.getQueueStats().queuedTopics === 0, 2000, 'the queue to be empty')
    assert.deepEqual([relay.pubsub.subscribed, relay.pubsub.left, relay.awaited()], [[TOPIC], [], 0])

    relay.pubsub.leave(TOPIC, VISITOR)
    handlers.leaveUnusedTopics()
    assert.deepEqual([relay.pubsub.left, relay.awaited()], [[], 0])
  })

  it('is not left when OrbitDB cannot be asked', async () => {
    const relay = relayWith({ orbitdbSubscribed: null })
    await visitedAndLeft(relay)
    handlers.leaveUnusedTopics()
    assert.deepEqual([relay.pubsub.left, relay.awaited()], [[], 1])
  })

  it('is not left while a peer is connected whose subscriptions could not be read', async () => {
    const relay = relayWith()
    const tracker = trackUnreadableSubscriptions(relay.pubsub)
    let unreadable = [APP]
    tracker.peers = () => unreadable
    await visitedAndLeft(relay)
    handlers.leaveUnusedTopics()
    assert.deepEqual(relay.pubsub.left, [])
    unreadable = []
    handlers.leaveUnusedTopics()
    assert.deepEqual(relay.pubsub.left, [TOPIC])
  })

  it('is not left while its sync runs on without a slot', async () => {
    const pubsub = new LeavablePubsub()
    const databaseService = createFakeDatabaseService()
    databaseService.state.hangingTopics.add(TOPIC)
    // Says it has no copy: only then is a slot given back.
    databaseService.hasCopy = () => false
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService, {
      orbitdbSubscribed: () => false,
    })
    pubsub.join(TOPIC, VISITOR)
    pubsub.announce(TOPIC, VISITOR)
    await waitFor(() => handlers.getQueueStats().active === 1, 2000, 'the sync to start')
    pubsub.leave(TOPIC, VISITOR)
    await waitFor(() => handlers.getQueueStats().detached === 1, 3000, 'the slot to be given back')
    handlers.leaveUnusedTopics()
    assert.deepEqual(pubsub.left, [])

    // The pass ends: the topic is left with it, without waiting for the timer.
    databaseService.state.release(TOPIC)
    await waitFor(() => pubsub.left.length === 1, 2000, 'the relay to leave the topic')
    assert.equal(handlers.getQueueStats().detached, 0)
  })

  it('is one of 512 at most', async () => {
    // What the relay is subscribed to goes to each peer that connects, in one
    // message, and a peer does not read one with too many.
    const relay = relayWith()
    const topics = Array.from({ length: 520 }, (_, index) => fakeAddress(`book ${index}`))
    for (const topic of topics) relay.subscribe(APP, topic)
    await waitFor(() => relay.state.syncedTopics.length === topics.length, 20000, 'every sync to end')
    assert.deepEqual([relay.pubsub.subscribed.length, relay.awaited()], [512, 512])
    await pause(50)
    assert.deepEqual(relay.pubsub.left, [])
  })
})
