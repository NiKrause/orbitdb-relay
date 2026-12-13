import assert from 'node:assert/strict'

/**
 * Peer relays without a network: which relays are dialled, which keep their
 * place, and what a subscription from a peer relay leads to. The connection
 * manager, the list and the pubsub are fakes; `peer-relay-replication.mjs`
 * runs the same rules between real relay nodes.
 */

const SELF = '12D3KooWSelfSelfSelfSelfSelfSelfSelfSelfSelfSelfSelfS'
const peer = (n) => `12D3KooWPeer${String(n).padStart(40, '0')}`
const publicAddr = (n, id = peer(n)) => `/ip4/203.0.${Math.floor(n / 200)}.${(n % 200) + 1}/tcp/9091/p2p/${id}`

const RELAY_PROTOCOLS = ['/meshsub/1.2.0', '/libp2p/circuit/relay/0.2.0/hop']

async function waitFor(predicate, label, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await predicate()) return
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  assert.fail(`timed out waiting for ${label}`)
}

/**
 * libp2p components as the service uses them. `answers` decides what a dial
 * to a peer id leads to: an array of protocols (identify completes with
 * them), `'refuse'` (the dial fails) or `'silent'` (identify never completes).
 */
function createFakeNode(answers = () => RELAY_PROTOCOLS) {
  const events = new EventTarget()
  const open = new Map()
  const node = {
    dialled: [],
    tags: new Map(),
    closed: [],
    handled: [],
    components: {
      peerId: { toString: () => SELF },
      events,
      registrar: {
        handle: async (protocol) => void node.handled.push(protocol),
        unhandle: async () => {},
      },
      peerStore: {
        merge: async (id, data) => void node.tags.set(String(id), Object.keys(data.tags ?? {})),
      },
      connectionManager: {
        getConnections: (id) => (open.has(String(id)) ? [{ status: 'open' }] : []),
        closeConnections: async (id) => {
          node.closed.push(String(id))
          node.drop(String(id))
        },
        openConnection: async (addrs) => {
          const text = addrs.map(String)
          const id = text[0].split('/p2p/')[1]
          node.dialled.push({ id, addrs: text })
          const answer = answers(id)
          if (answer === 'refuse') throw new Error('connection refused')
          const remotePeer = { toString: () => id }
          open.set(id, remotePeer)
          if (Array.isArray(answer)) {
            setTimeout(() => node.identify(id, answer), 1)
          }
          return { remotePeer, status: 'open' }
        },
      },
    },
    /** A peer that connected by itself, or whose identify completes now. */
    connect(id) {
      open.set(id, { toString: () => id })
    },
    identify(id, protocols) {
      if (!open.has(id)) return
      events.dispatchEvent(
        new CustomEvent('peer:identify', { detail: { peerId: open.get(id), protocols } }),
      )
    },
    drop(id) {
      if (!open.delete(id)) return
      events.dispatchEvent(new CustomEvent('peer:disconnect', { detail: { toString: () => id } }))
    },
  }
  return node
}

const FAST = {
  maintainMs: 3_600_000,
  identifyTimeoutMs: 60,
  redialDelayMs: 5,
  backoffMs: 3_600_000,
  resolveHost: async () => ['93.184.216.34'],
}

describe('peer relays', function () {
  this.timeout(20000)

  let peerRelayService
  let isPublicDialAddress
  let PEER_RELAY_PROTOCOL
  let PEER_RELAY_TAG
  let service

  const start = async (node, init) => {
    service = peerRelayService({ ...FAST, ...init })(node.components)
    await service.start()
    await service.afterStart()
    await service.maintain()
    return service
  }

  before(async () => {
    ;({ peerRelayService, isPublicDialAddress, PEER_RELAY_PROTOCOL, PEER_RELAY_TAG } = await import(
      '../dist/index.js'
    ))
  })

  afterEach(async () => {
    await service?.beforeStop()
    await service?.stop()
    service = null
  })

  it('dials nobody when nothing is set, and announces the peer protocol', async () => {
    const node = createFakeNode()
    await start(node, {})
    assert.deepEqual(node.dialled, [])
    assert.deepEqual(node.handled, [PEER_RELAY_PROTOCOL])
    assert.equal(service.stats().connected, 0)
  })

  it('keeps at most the cap of relays from the list', async () => {
    const node = createFakeNode()
    const list = Array.from({ length: 20 }, (_, n) => ({ peerId: peer(n), multiaddrs: [publicAddr(n)] }))
    await start(node, { max: 3, discover: async () => list })

    assert.equal(node.dialled.length, 3)
    assert.equal(new Set(node.dialled.map((d) => d.id)).size, 3)
    assert.equal(service.stats().connected, 3)
    assert.equal(service.stats().candidates, 20)
    // Kept: the connection manager closes the lowest tag values first.
    for (const { id } of node.dialled) assert.deepEqual(node.tags.get(id), [PEER_RELAY_TAG])

    await service.maintain()
    assert.equal(node.dialled.length, 3, 'a full set dials nobody else')
  })

  it('chooses among the candidates at random', async () => {
    const list = Array.from({ length: 10 }, (_, n) => ({ peerId: peer(n), multiaddrs: [publicAddr(n)] }))
    const picked = async (random) => {
      const node = createFakeNode()
      await start(node, { max: 2, discover: async () => list, random })
      await service.beforeStop()
      return node.dialled.map((d) => d.id)
    }
    assert.deepEqual(await picked(() => 0), [peer(0), peer(1)])
    assert.deepEqual(await picked(() => 0.999), [peer(9), peer(8)])
  })

  it('replaces a relay that does not answer, and does not dial it again during its backoff', async () => {
    const answers = { [peer(0)]: 'refuse', [peer(1)]: 'silent', [peer(2)]: ['/meshsub/1.2.0'], [peer(3)]: [PEER_RELAY_PROTOCOL] }
    const node = createFakeNode((id) => answers[id] ?? RELAY_PROTOCOLS)
    const list = Array.from({ length: 6 }, (_, n) => ({ peerId: peer(n), multiaddrs: [publicAddr(n)] }))
    // In list order: 0 refuses, 1 never identifies, 2 speaks gossipsub but is
    // no relay, 3 is a relay without gossipsub, 4 and 5 answer.
    await start(node, { max: 2, discover: async () => list, random: () => 0 })
    await waitFor(() => service.stats().connected === 2, 'two relays that answer')

    assert.deepEqual(node.dialled.map((d) => d.id), [peer(0), peer(1), peer(2), peer(3), peer(4), peer(5)])
    assert.equal(service.isKnownPeerRelay(peer(4)), true)
    assert.equal(service.isKnownPeerRelay(peer(0)), false)
    assert.equal(service.stats().backedOff, 4)
    // The ones that connected without answering were hung up on.
    assert.deepEqual(node.closed.sort(), [peer(1), peer(2), peer(3)].sort())

    // One of the kept relays goes and does not come back: its place goes to
    // nobody, because every other candidate is still backed off.
    answers[peer(4)] = 'refuse'
    node.drop(peer(4))
    await waitFor(() => service.stats().backedOff === 5, 'the lost relay to be given up')
    assert.equal(service.stats().connected, 1)
    const dials = node.dialled.length
    await service.maintain()
    assert.equal(node.dialled.length, dials, 'a backed-off relay was dialled again')
  })

  it('dials a lost relay again and keeps it when it comes back', async () => {
    const node = createFakeNode()
    await start(node, { max: 1, discover: async () => [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }] })
    assert.equal(service.stats().connected, 1)

    node.drop(peer(1))
    assert.equal(service.stats().connected, 0)
    await waitFor(() => service.stats().connected === 1, 'the redial')
    assert.equal(node.dialled.length, 2)
    assert.equal(service.stats().backedOff, 0)
  })

  it('does not dial itself', async () => {
    const node = createFakeNode()
    await start(node, {
      named: [publicAddr(1, SELF)],
      discover: async () => [{ peerId: SELF, multiaddrs: [publicAddr(2, SELF)] }],
    })
    assert.deepEqual(node.dialled, [])
    assert.equal(service.stats().candidates, 0)
    assert.equal(service.stats().named, 0)
  })

  it('does not dial a private address from the list, and dials an operator-named one', async () => {
    const node = createFakeNode()
    const resolveHost = async (host) => (host === 'inside.example' ? ['10.0.0.7'] : ['93.184.216.34'])
    const privateAddrs = [
      `/ip4/127.0.0.1/tcp/9091/p2p/${peer(1)}`,
      `/ip4/10.1.2.3/tcp/9091/p2p/${peer(1)}`,
      `/ip4/192.168.1.5/tcp/9091/ws/p2p/${peer(1)}`,
      `/ip4/169.254.169.254/tcp/80/p2p/${peer(1)}`,
      `/ip6/::1/tcp/9091/p2p/${peer(1)}`,
      `/ip6/fd00::1/tcp/9091/p2p/${peer(1)}`,
      `/dns4/localhost/tcp/9091/p2p/${peer(1)}`,
      `/dns4/inside.example/tcp/9091/p2p/${peer(1)}`,
      `/dnsaddr/relay.example/p2p/${peer(1)}`,
      `/ip4/93.184.216.34/tcp/9091/p2p/${peer(9)}/p2p-circuit/p2p/${peer(1)}`,
    ]
    for (const addr of privateAddrs) {
      assert.equal(await isPublicDialAddress(addr, resolveHost), false, addr)
    }
    assert.equal(await isPublicDialAddress(`/dns4/relay.example/tcp/443/tls/ws/p2p/${peer(1)}`, resolveHost), true)

    const namedPrivate = `/ip4/192.168.7.7/tcp/9091/p2p/${peer(3)}`
    await start(node, {
      named: [namedPrivate],
      resolveHost,
      discover: async () => [
        { peerId: peer(1), multiaddrs: privateAddrs },
        // One private and one public address: only the public one is dialled.
        { peerId: peer(2), multiaddrs: [`/ip4/10.9.9.9/tcp/9091/p2p/${peer(2)}`, publicAddr(2)] },
        // An address that names another peer than its entry is dropped.
        { peerId: peer(4), multiaddrs: [publicAddr(5)] },
      ],
    })

    const dialled = Object.fromEntries(node.dialled.map((d) => [d.id, d.addrs]))
    assert.deepEqual(Object.keys(dialled).sort(), [peer(2), peer(3)].sort())
    assert.deepEqual(dialled[peer(2)], [publicAddr(2)])
    assert.deepEqual(dialled[peer(3)], [namedPrivate])
    assert.equal(service.stats().connected, 2)
  })

  it('keeps a named relay beside a full set, and keeps trying it', async () => {
    let reachable = false
    const node = createFakeNode((id) => (id === peer(7) && !reachable ? 'refuse' : RELAY_PROTOCOLS))
    await start(node, {
      max: 1,
      backoffMs: 5,
      named: [publicAddr(7)],
      discover: async () => [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }],
    })
    assert.equal(service.stats().connected, 1)
    assert.equal(service.stats().named, 1)
    assert.equal(service.isKnownPeerRelay(peer(7)), true, 'a named relay is a peer relay before it answers')

    reachable = true
    await new Promise((resolve) => setTimeout(resolve, 20))
    await service.maintain()
    assert.equal(service.stats().connected, 2)
  })

  it('keeps the last list when it cannot be read', async () => {
    const node = createFakeNode()
    let fail = false
    await start(node, {
      max: 1,
      refreshMs: 0,
      discover: async () => {
        if (fail) throw new Error('503')
        return [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }]
      },
    })
    fail = true
    await service.maintain()
    assert.equal(service.stats().candidates, 1)
    assert.equal(service.stats().connected, 1)
  })

  it('reads the Aleph list through a replaceable fetch, scoped by profile', async () => {
    const { peerRelayInitFromEnv } = await import('../dist/index.js')
    const requested = []
    const post = (n, content) => ({
      hash: `hash-${n}`,
      item_hash: `hash-${n}`,
      address: `0x${String(n).padStart(40, '0')}`,
      ref: 'simple-todo-bootstrap',
      type: 'relay-bootstrap-v2',
      time: Date.now() / 1000,
      content: { peerId: peer(n), updatedAt: Date.now(), profile: 'orbitdb-relay', ...content },
    })
    const fetch = async (url) => {
      requested.push(String(url))
      return {
        ok: true,
        status: 200,
        json: async () => ({
          posts: [
            post(1, { multiaddrs: [publicAddr(1), `/ip4/192.168.1.9/tcp/9091/p2p/${peer(1)}`] }),
            post(2, { multiaddrs: [`/ip4/127.0.0.1/tcp/9091/p2p/${peer(2)}`] }),
            post(3, { multiaddrs: [publicAddr(3)], profile: 'uc-go-peer' }),
            post(4, { multiaddrs: [publicAddr(4)], updatedAt: Date.now() - 48 * 3600_000 }),
          ],
        }),
      }
    }

    const off = peerRelayInitFromEnv({})
    assert.equal(off.discover, null)
    assert.deepEqual(off.named, [])
    assert.equal(off.max, 8)

    const init = peerRelayInitFromEnv(
      { RELAY_PEER_DISCOVERY: 'aleph', RELAY_PEER_MAX: '3', RELAY_PEERS: ` ${publicAddr(9)} , ` },
      { fetch },
    )
    assert.equal(init.max, 3)
    assert.deepEqual(init.named, [publicAddr(9)])
    // Another profile, a stale record and private addresses are not candidates.
    assert.deepEqual(await init.discover(), [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }])
    assert.ok(requested.length > 0 && requested.every((url) => url.startsWith('https://api.aleph.im/')))
  })

  it('recognises a relay that dialled it, also when its subscriptions come before its identify', async () => {
    const node = createFakeNode()
    await start(node, { identifyTimeoutMs: 2000 })

    node.connect(peer(1))
    const pending = service.isPeerRelay(peer(1))
    assert.ok(pending instanceof Promise, 'the answer waits for identify')
    node.identify(peer(1), [...RELAY_PROTOCOLS, PEER_RELAY_PROTOCOL])
    assert.equal(await pending, true)
    assert.equal(service.isPeerRelay(peer(1)), true)
    assert.equal(service.stats().recognised, 1)

    // An app: no peer protocol. A relay server alone does not make it one.
    node.connect(peer(2))
    node.identify(peer(2), RELAY_PROTOCOLS)
    assert.equal(service.isPeerRelay(peer(2)), false)

    // Gone: forgotten.
    node.drop(peer(1))
    assert.equal(service.isPeerRelay(peer(1)), false)
    assert.equal(service.stats().recognised, 0)
  })

  it('does not recognise by the peer protocol when that is switched off', async () => {
    const node = createFakeNode()
    await start(node, { recognise: false })
    assert.deepEqual(node.handled, [])
    node.connect(peer(1))
    node.identify(peer(1), [...RELAY_PROTOCOLS, PEER_RELAY_PROTOCOL])
    assert.equal(service.isPeerRelay(peer(1)), false)
  })
})

describe('a database a peer relay is subscribed to', function () {
  this.timeout(20000)

  const RELAY = peer(1)
  const APP = peer(2)
  const OPEN = '/orbitdb/zdpuHeldOpenHere'
  const ON_DISK = '/orbitdb/zdpuHeldOnDiskNotOpen'
  const UNKNOWN = '/orbitdb/zdpuNotHeldHere'

  let setupOrbitdbReplicationHandlers
  let handlers
  let pubsub
  let state

  const announce = (peerId, topic) =>
    pubsub.dispatchEvent(
      new CustomEvent('subscription-change', {
        detail: { peerId, subscriptions: [{ topic, subscribe: true }] },
      }),
    )
  const settle = () => new Promise((resolve) => setTimeout(resolve, 100))

  before(async () => {
    ;({ setupOrbitdbReplicationHandlers } = await import('../dist/services/orbitdb-replication-service.js'))
  })

  beforeEach(() => {
    pubsub = new EventTarget()
    pubsub.subscribe = () => {}
    state = { synced: [], fetched: [], remembered: [], announced: [] }
    const databaseService = {
      prefetchManifestForLogging: async () => {},
      getCachedDbName: () => undefined,
      rememberDatabasePeer: (topic, peerId) => void state.remembered.push([topic, peerId]),
      isHeldOpen: (topic) => topic === OPEN,
      holdsOnDisk: async (topic) => topic === OPEN || topic === ON_DISK,
      fetchManifestChain: async (topic) => {
        state.fetched.push(topic)
        return { held: true, blocks: [], dbName: null }
      },
      syncAllOrbitDBRecords: async (topic) => void state.synced.push(topic),
      announceHeads: async (topic) => void state.announced.push(topic),
    }
    handlers = setupOrbitdbReplicationHandlers({ services: { pubsub } }, databaseService, {
      peerRelays: {
        isPeerRelay: async (peerId) => peerId === RELAY,
        isKnownPeerRelay: (peerId) => peerId === RELAY,
      },
    })
  })

  afterEach(async () => {
    await handlers.cleanup()
  })

  it('is left alone when this relay does not hold it', async () => {
    announce(RELAY, UNKNOWN)
    pubsub.dispatchEvent(new CustomEvent('message', { detail: { topic: UNKNOWN, from: RELAY } }))
    await settle()
    assert.deepEqual(state.fetched, [], 'no manifest is fetched')
    assert.deepEqual(state.synced, [], 'no sync is queued')
    // Remembered all the same: when an app asks for it later, this is the
    // peer to exchange with.
    assert.deepEqual(state.remembered, [[UNKNOWN, RELAY]])
  })

  it('is opened when this relay holds it on disk', async () => {
    announce(RELAY, ON_DISK)
    await settle()
    assert.deepEqual(state.synced, [ON_DISK])
    // The peer subscribed before the database was open here, so the heads are
    // published once it is.
    assert.deepEqual(state.announced, [ON_DISK])
    assert.deepEqual(state.fetched, [])
  })

  it('needs nothing when this relay holds it open', async () => {
    announce(RELAY, OPEN)
    await settle()
    assert.deepEqual(state.synced, [])
    assert.deepEqual(state.fetched, [])
  })

  it('is taken as before when the subscriber is not a relay', async () => {
    announce(APP, UNKNOWN)
    await settle()
    assert.deepEqual(state.fetched, [UNKNOWN])
    assert.deepEqual(state.synced, [UNKNOWN])
    assert.deepEqual(state.announced, [])
  })
})
