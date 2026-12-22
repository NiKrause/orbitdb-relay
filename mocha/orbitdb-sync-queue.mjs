import assert from 'node:assert/strict'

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

  announce(topic) {
    this.dispatchEvent(
      new CustomEvent('subscription-change', {
        detail: {
          peerId: '12D3KooWFakeRemotePeer',
          subscriptions: [{ topic, subscribe: true }],
        },
      }),
    )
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
    rememberDatabasePeer: () => {},
    isHeldOpen: (topic) => state.heldOpen.has(topic),
    fetchManifestChain: async () => ({ held: true, blocks: [], dbName: null }),
    syncAllOrbitDBRecords: async (topic) => {
      state.syncStarts.push(topic)
      if (state.hangingTopics.has(topic)) {
        // No abort path — exactly like the real OrbitDB/Helia call.
        await new Promise(() => {})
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
  '/orbitdb/zdpuHangingSettingsDbOne',
  '/orbitdb/zdpuHangingSettingsDbTwo',
  '/orbitdb/zdpuHangingSettingsDbThree',
]
const HEALTHY = '/orbitdb/zdpuHealthyPostsDb'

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

    const OPEN = '/orbitdb/zdpuHeldOpenTodoList'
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

  const TOPIC = '/orbitdb/zdpuPrivateProjectWhoseControllerBlockWasLate'
  const APP = '12D3KooWFakeAppStillSubscribed'
  const RELAY = '12D3KooWFakePeerRelay'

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
