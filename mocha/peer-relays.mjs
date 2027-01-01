import assert from 'node:assert/strict'

/**
 * Peer relays without a network: which relays are dialled, which keep their
 * place, and what a subscription from a peer relay leads to. The connection
 * manager, the list and the pubsub are fakes; `peer-relay-replication.mjs`
 * runs the same rules between real relay nodes.
 */

import { generateKeyPair } from '@libp2p/crypto/keys'
import { multiaddr } from '@multiformats/multiaddr'
import { base58btc } from 'multiformats/bases/base58'
import { fakeAddress } from './lib/fake-address.mjs'

// Real peer ids: an address is only dialled if it parses, peer id included.
const newPeerId = async () =>
  base58btc.encode((await generateKeyPair('Ed25519')).publicKey.toMultihash().bytes).slice(1)
const SELF = await newPeerId()
const PEERS = await Promise.all(Array.from({ length: 1001 }, newPeerId))
const peer = (n) => PEERS[n]
const publicAddr = (n, id = peer(n)) => `/ip4/203.0.${Math.floor(n / 200)}.${(n % 200) + 1}/tcp/9091/p2p/${id}`

const PEER_RELAY_TAG_NAME = 'orbitdb-relay-peer'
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
 * them), `'refuse'` (the dial fails), `'silent'` (identify never completes)
 * or `'hang'` (the dial stays open until the test or the signal ends it).
 */
function createFakeNode(answers = () => RELAY_PROTOCOLS) {
  const events = new EventTarget()
  const open = new Map()
  const connectionOf = (id, direction) => ({
    remotePeer: { toString: () => id },
    status: 'open',
    direction,
    close: async () => {
      node.closed.push(id)
      node.drop(id)
    },
  })
  const node = {
    dialled: [],
    tags: new Map(),
    closed: [],
    handled: [],
    /** Runs inside `peerStore.merge`, i.e. after identify and before the place is `connected`. */
    onMerge: null,
    components: {
      peerId: { toString: () => SELF },
      events,
      // the discovery topics: `sighting()` below dispatches their messages
      pubsub: new EventTarget(),
      registrar: {
        handle: async (protocol) => void node.handled.push(protocol),
        unhandle: async () => {},
      },
      peerStore: {
        merge: async (id, data) => {
          node.tags.set(String(id), Object.keys(data.tags ?? {}))
          await node.onMerge?.(String(id))
        },
      },
      connectionManager: {
        getConnections: () => Array.from(open.values()),
        // As libp2p: a peer that is connected already is not dialled again.
        openConnection: async (addrs, options = {}) => {
          const text = addrs.map(String)
          const id = text[0].split('/p2p/')[1]
          if (open.has(id)) return open.get(id)
          node.dialled.push({ id, addrs: text })
          const answer = answers(id)
          if (answer === 'refuse') throw new Error('connection refused')
          if (answer === 'hang') {
            await new Promise((_, reject) => {
              options.signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true })
            })
          }
          open.set(id, connectionOf(id, 'outbound'))
          if (Array.isArray(answer)) {
            setTimeout(() => node.identify(id, answer), 1)
          }
          return open.get(id)
        },
      },
    },
    /** A peer that connected by itself. */
    connect(id) {
      open.set(id, connectionOf(id, 'inbound'))
    },
    isOpen: (id) => open.has(id),
    identify(id, protocols) {
      if (!open.has(id)) return
      events.dispatchEvent(
        new CustomEvent('peer:identify', { detail: { peerId: open.get(id).remotePeer, protocols } }),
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
    assert.equal(service.isKnownPeerRelay(peer(4)), false, 'a relay that lost its place is no peer relay')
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

  it('dials a listed relay on a public IP address only, and an operator-named one whatever its address', async () => {
    const id = peer(1)
    const dialled = [
      `/ip4/93.184.216.34/tcp/9091/p2p/${id}`,
      `/ip4/93.184.216.34/tcp/9092/ws/p2p/${id}`,
      `/ip4/93.184.216.34/udp/9094/quic-v1/p2p/${id}`,
      `/ip6/2a00:1450:4001:81b::200e/tcp/9091/p2p/${id}`,
      `/ip6/2A00:1450:4001:081B:0:0:0:200E/udp/9094/quic-v1/p2p/${id}`,
    ]
    const notDialled = [
      // private, loopback, link-local, shared, multicast
      `/ip4/127.0.0.1/tcp/9091/p2p/${id}`,
      `/ip4/10.1.2.3/tcp/9091/p2p/${id}`,
      `/ip4/192.168.1.5/tcp/9091/ws/p2p/${id}`,
      `/ip4/169.254.169.254/tcp/80/p2p/${id}`,
      `/ip4/100.64.0.1/tcp/9091/p2p/${id}`,
      `/ip4/224.0.0.1/tcp/9091/p2p/${id}`,
      `/ip4/0.0.0.0/tcp/9091/p2p/${id}`,
      `/ip6/::1/tcp/9091/p2p/${id}`,
      `/ip6/fd00::1/tcp/9091/p2p/${id}`,
      `/ip6/fe80::1/tcp/9091/p2p/${id}`,
      // an IPv4 address inside an IPv6 one
      `/ip6/::127.0.0.1/tcp/9091/p2p/${id}`,
      `/ip6/::ffff:10.0.0.1/tcp/9091/p2p/${id}`,
      `/ip6/64:ff9b::7f00:1/tcp/9091/p2p/${id}`,
      `/ip6/2002:7f00:1::1/tcp/9091/p2p/${id}`,
      `/ip6/2001:db8::1/tcp/9091/p2p/${id}`,
      // host names: the address dialled has to be the address checked
      `/dns4/relay.example/tcp/9091/p2p/${id}`,
      `/dns6/relay.example/tcp/9091/p2p/${id}`,
      `/dns/relay.example/tcp/443/tls/ws/p2p/${id}`,
      `/dns4/localhost/tcp/9091/p2p/${id}`,
      `/dnsaddr/relay.example/p2p/${id}`,
      `/ip4/93.184.216.34/tcp/443/tls/sni/relay.example/ws/p2p/${id}`,
      `/ip4/93.184.216.34/tcp/443/tls/sni/localhost/ws/p2p/${id}`,
      // anything behind or instead of a direct transport
      `/ip4/93.184.216.34/tcp/1/ip4/127.0.0.1/tcp/2/p2p/${id}`,
      `/ip4/93.184.216.34/tcp/9091/p2p/${peer(9)}/p2p-circuit/p2p/${id}`,
      `/ip4/93.184.216.34/tcp/9091`,
      `/ip4/93.184.216.34/p2p/${id}`,
      'not a multiaddr',
    ]
    for (const addr of dialled) assert.equal(isPublicDialAddress(addr), true, addr)
    for (const addr of notDialled) assert.equal(isPublicDialAddress(addr), false, addr)

    const node = createFakeNode()
    const namedPrivate = `/ip4/192.168.7.7/tcp/9091/p2p/${peer(3)}`
    const namedHost = `/dns4/relay.example/tcp/443/tls/ws/p2p/${peer(6)}`
    await start(node, {
      named: [namedPrivate, namedHost],
      discover: async () => [
        { peerId: peer(1), multiaddrs: notDialled.filter((addr) => addr.endsWith(id)) },
        // One private and one public address: only the public one is dialled.
        { peerId: peer(2), multiaddrs: [`/ip4/10.9.9.9/tcp/9091/p2p/${peer(2)}`, publicAddr(2)] },
        // An address that names another peer than its entry is dropped.
        { peerId: peer(4), multiaddrs: [publicAddr(5)] },
      ],
    })

    const byPeer = Object.fromEntries(node.dialled.map((d) => [d.id, d.addrs]))
    assert.deepEqual(Object.keys(byPeer).sort(), [peer(2), peer(3), peer(6)].sort())
    assert.deepEqual(byPeer[peer(2)], [publicAddr(2)])
    assert.deepEqual(byPeer[peer(3)], [namedPrivate])
    assert.deepEqual(byPeer[peer(6)], [namedHost])
    assert.equal(service.stats().connected, 3)
    assert.equal(service.stats().candidates, 1, 'an entry without a usable address is no candidate')
  })

  it('keeps a bounded number of entries of a list, and of addresses of an entry', async () => {
    const node = createFakeNode()
    const many = Array.from({ length: 200 }, (_, n) => `/ip4/93.184.${n}.1/tcp/9091/p2p/${peer(0)}`)
    const list = [
      { peerId: peer(0), multiaddrs: many },
      ...Array.from({ length: 1000 }, (_, n) => ({ peerId: peer(n + 1), multiaddrs: [publicAddr(n + 1)] })),
    ]
    await start(node, { max: 1, random: () => 0, discover: async () => list })
    assert.equal(service.stats().candidates, 256)
    assert.deepEqual(node.dialled, [{ id: peer(0), addrs: many.slice(0, 8) }])
  })

  it('leaves a peer alone that is connected already and is not a relay, whatever the list says', async () => {
    const node = createFakeNode()
    // An app: gossipsub, no relay server, no peer protocol.
    node.connect(peer(1))
    node.identify(peer(1), ['/meshsub/1.2.0'])
    await start(node, { discover: async () => [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }] })

    assert.equal(node.isOpen(peer(1)), true, 'the app lost its connection')
    assert.deepEqual(node.closed, [])
    assert.equal(service.isKnownPeerRelay(peer(1)), false)
    assert.equal(service.stats().connected, 0)
    assert.equal(service.stats().backedOff, 1)

  })

  it('gives a place to a relay that connected by itself, without a dial', async () => {
    const node = createFakeNode()
    let list = []
    await start(node, { refreshMs: 0, discover: async () => list })
    node.connect(peer(2))
    node.identify(peer(2), RELAY_PROTOCOLS)
    list = [{ peerId: peer(2), multiaddrs: [publicAddr(2)] }]
    await service.maintain()

    assert.deepEqual(node.dialled, [])
    assert.equal(service.stats().connected, 1)
    assert.deepEqual(node.tags.get(peer(2)), [PEER_RELAY_TAG])
  })

  it('does not take a listed peer for a relay before a dial to it has completed', async () => {
    const node = createFakeNode((id) => (id === peer(1) ? 'hang' : RELAY_PROTOCOLS))
    service = peerRelayService({
      ...FAST,
      dialTimeoutMs: 200,
      named: [publicAddr(7)],
      discover: async () => [{ peerId: peer(1), multiaddrs: [publicAddr(1)] }],
    })(node.components)
    await service.start()
    await service.afterStart()
    await waitFor(() => node.dialled.some((d) => d.id === peer(1)), 'the dial to start')

    // The entry is somebody's claim; the dial has not completed.
    assert.equal(service.isKnownPeerRelay(peer(1)), false)
    assert.equal(service.isPeerRelay(peer(1)), false)
    // A relay the operator named is one from the start.
    assert.equal(service.isKnownPeerRelay(peer(7)), true)
    await service.maintain()
    assert.equal(service.isKnownPeerRelay(peer(1)), false)
  })

  it('does not count a relay as connected that went while it was being checked', async () => {
    const node = createFakeNode()
    let drops = 1
    node.onMerge = (id) => {
      if (drops-- > 0) node.drop(id)
    }
    await start(node, { named: [publicAddr(7)], backoffMs: 5 })
    assert.equal(service.stats().connected, 0, 'counted as connected without a connection')

    // And it is dialled again.
    await waitFor(async () => {
      await service.maintain()
      return service.stats().connected === 1
    }, 'the named relay to be dialled again')
    assert.equal(node.isOpen(peer(7)), true)
  })

  it('waits longer before each redial of a relay whose connections do not last', async () => {
    const node = createFakeNode()
    await start(node, { named: [publicAddr(7)], redialDelayMs: 5, backoffMs: 400, stableMs: 60_000 })
    assert.equal(node.dialled.length, 1)

    // First loss: one quick redial.
    node.drop(peer(7))
    await waitFor(() => service.stats().connected === 1, 'the first redial')
    assert.equal(node.dialled.length, 2)

    // It goes again at once: now the backoff applies.
    node.drop(peer(7))
    await new Promise((resolve) => setTimeout(resolve, 150))
    await service.maintain()
    assert.equal(node.dialled.length, 2, 'redialled without a backoff')
    await waitFor(() => service.stats().connected === 1, 'the redial after the backoff')
    assert.equal(node.dialled.length, 3)
  })

  it('forgets the backoff after a connection that lasted', async () => {
    const node = createFakeNode()
    await start(node, { named: [publicAddr(7)], redialDelayMs: 5, backoffMs: 60_000, stableMs: 30 })
    for (let round = 0; round < 3; round++) {
      await new Promise((resolve) => setTimeout(resolve, 50))
      node.drop(peer(7))
      await waitFor(() => service.stats().connected === 1, `redial ${round + 1}`)
    }
    assert.equal(node.dialled.length, 4)
  })

  it('dials named relays and stops, also while the list does not answer', async () => {
    const node = createFakeNode()
    let aborted = false
    service = peerRelayService({
      ...FAST,
      named: [publicAddr(7)],
      discover: ({ signal }) =>
        new Promise(() => {
          signal.addEventListener('abort', () => (aborted = true))
        }),
    })(node.components)
    await service.start()
    await service.afterStart()
    await waitFor(() => service.stats().connected === 1, 'the named relay, without the list')

    const stopped = Date.now()
    await service.beforeStop()
    assert.ok(Date.now() - stopped < 1000, 'stop waited for the list')
    assert.equal(aborted, true, 'the read was not told to stop')
  })

  it('gives up a list read that takes too long, and stops during a dial', async () => {
    const node = createFakeNode(() => 'hang')
    let reads = 0
    await start(node, {
      listTimeoutMs: 50,
      discover: () => {
        reads++
        return new Promise(() => {})
      },
    })
    assert.equal(reads, 1)
    assert.equal(service.stats().candidates, 0)
    assert.notEqual(service.stats().listReadAt, null)
    await service.beforeStop()

    // A dial that is under way ends with the stop.
    service = peerRelayService({ ...FAST, dialTimeoutMs: 60_000, named: [publicAddr(7)] })(node.components)
    await service.start()
    await service.afterStart()
    await waitFor(() => node.dialled.length === 1, 'the dial to start')
    const stopped = Date.now()
    await service.beforeStop()
    assert.ok(Date.now() - stopped < 1000, 'stop waited for the dial')
  })

  it('keeps no record of a wait for identify that has ended', async () => {
    const node = createFakeNode()
    await start(node, { identifyTimeoutMs: 30 })
    node.connect(peer(1))
    const answers = await Promise.all(Array.from({ length: 500 }, () => service.isPeerRelay(peer(1))))
    assert.ok(answers.every((answer) => answer === false))
    assert.equal(service.identifyWaiters.size, 0)

    // Ended by identify, or by the peer going, as well.
    const pending = [service.isPeerRelay(peer(1)), service.isPeerRelay(peer(1))]
    node.identify(peer(1), ['/meshsub/1.2.0'])
    await Promise.all(pending)
    assert.equal(service.identifyWaiters.size, 0)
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

  it('reads the Aleph list through a replaceable fetch, scoped by profile, beyond its first page', async () => {
    const { peerRelayInitFromEnv } = await import('../dist/index.js')
    const requested = []
    const post = (n, content) => ({
      hash: `hash-${n}`,
      item_hash: `hash-${n}`,
      address: `0x${String(n).padStart(40, '0')}`,
      ref: 'simple-todo-bootstrap',
      type: 'relay-bootstrap-v2',
      time: Date.now() / 1000,
      content: { peerId: peer(n), updatedAt: Date.now() - n, profile: 'orbitdb-relay', ...content },
    })
    const pages = {
      1: [
        post(1, { multiaddrs: [publicAddr(1), `/ip4/192.168.1.9/tcp/9091/p2p/${peer(1)}`] }),
        post(2, { multiaddrs: [`/ip4/127.0.0.1/tcp/9091/p2p/${peer(2)}`] }),
        post(3, { multiaddrs: [publicAddr(3)], profile: 'uc-go-peer' }),
        post(4, { multiaddrs: [publicAddr(4)], updatedAt: Date.now() - 48 * 3600_000 }),
      ],
      // The first page already yields a relay; this one is read all the same.
      2: [post(5, { multiaddrs: [publicAddr(5)] }), post(1, { multiaddrs: [publicAddr(11, peer(1))] })],
    }
    const signals = []
    const fetch = async (url, init) => {
      requested.push(String(url))
      signals.push(init?.signal)
      const page = Number(new URL(url).searchParams.get('page'))
      return { ok: true, status: 200, json: async () => ({ posts: pages[page] ?? [] }) }
    }

    const off = peerRelayInitFromEnv({})
    assert.equal(off.discover, null)
    // Watching the discovery topic is on unless switched off.
    assert.deepEqual(off.sightingTopics, ['todo._peer-discovery._p2p._pubsub'])
    assert.deepEqual(off.named, [])
    assert.equal(off.max, 8)
    assert.equal(off.recognise, true)
    assert.equal(peerRelayInitFromEnv({ RELAY_PEER_PROTOCOL: 'off' }).recognise, false)

    const init = peerRelayInitFromEnv(
      { RELAY_PEER_DISCOVERY: 'aleph', RELAY_PEER_MAX: '3', RELAY_PEERS: ` ${publicAddr(9)} , ` },
      { fetch },
    )
    assert.equal(init.max, 3)
    assert.deepEqual(init.named, [publicAddr(9)])
    // Another profile, a stale record and private addresses are not
    // candidates; of two records for one peer the one on the earlier page counts.
    assert.deepEqual(await init.discover({ signal: new AbortController().signal }), [
      { peerId: peer(1), multiaddrs: [publicAddr(1)] },
      { peerId: peer(5), multiaddrs: [publicAddr(5)] },
    ])
    assert.equal(requested.length, 5)
    assert.ok(requested.every((url) => url.startsWith('https://api.aleph.im/')))
    assert.ok(signals.every((signal) => signal instanceof AbortSignal), 'a request without a deadline')

    const stop = new AbortController()
    stop.abort()
    await assert.rejects(init.discover({ signal: stop.signal }))
  })

  it('sets the pubsub bounds only when asked to', async () => {
    const { gossipsubBoundsFromEnv } = await import('../dist/index.js')
    assert.deepEqual(gossipsubBoundsFromEnv({}), {})
    assert.deepEqual(gossipsubBoundsFromEnv({ RELAY_PUBSUB_MAX_SUBSCRIPTIONS: 'many' }), {})
    assert.deepEqual(
      gossipsubBoundsFromEnv({ RELAY_PUBSUB_MAX_SUBSCRIPTIONS: '7000', RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER: '2000000' }),
      { maxSubscriptions: 7000, maxTopicBytesPerPeer: 2000000 },
    )

    // On the gossipsub service the relay is configured with.
    const [{ createLibp2pConfig }, { createLibp2p }, { generateKeyPair }, { identify }] = await Promise.all([
      import('../dist/config/libp2p.js'),
      import('libp2p'),
      import('@libp2p/crypto/keys'),
      import('@libp2p/identify'),
    ])
    const limitsWith = async (env) => {
      const before = { ...process.env }
      Object.assign(process.env, env)
      try {
        const config = createLibp2pConfig(await generateKeyPair('Ed25519'), {})
        const node = await createLibp2p({ start: false, services: { identify: identify(), pubsub: config.services.pubsub } })
        return node.services.pubsub.decodeRpcLimits
      } finally {
        for (const key of Object.keys(env)) {
          if (before[key] === undefined) delete process.env[key]
          else process.env[key] = before[key]
        }
      }
    }
    const defaults = await limitsWith({})
    assert.equal(defaults.maxSubscriptions, 5000)
    assert.deepEqual(await limitsWith({ RELAY_PUBSUB_MAX_SUBSCRIPTIONS: '7000' }), { ...defaults, maxSubscriptions: 7000 })
  })

  it('watches from the start for subscriptions it cannot read, also when no database is closed for want of a follower', async () => {
    // What a peer sent before the watch began is not seen. The watch is also
    // what keeps a sync's slot from being handed back, and a topic from
    // being left, while what a connected peer follows is not known.
    const [{ createLibp2pConfig }, { createLibp2p }, { generateKeyPair }, { identify }, { trackUnreadableSubscriptions }] =
      await Promise.all([
        import('../dist/config/libp2p.js'),
        import('libp2p'),
        import('@libp2p/crypto/keys'),
        import('@libp2p/identify'),
        import('../dist/services/unreadable-subscriptions.js'),
      ])
    const limits = ['RELAY_HELD_OPEN_QUIET_MS', 'RELAY_HELD_OPEN_MAX']
    const before = Object.fromEntries(limits.map((key) => [key, process.env[key]]))
    for (const key of limits) delete process.env[key]
    try {
      const config = createLibp2pConfig(await generateKeyPair('Ed25519'), {})
      const node = await createLibp2p({ start: false, services: { identify: identify(), pubsub: config.services.pubsub } })
      const watch = node.services.pubsub[Symbol.for('orbitdb-relay.unreadable-subscriptions')]
      assert.ok(watch, 'no watch was installed with gossipsub')
      assert.equal(trackUnreadableSubscriptions(node.services.pubsub), watch)
    } finally {
      for (const key of limits) {
        if (before[key] !== undefined) process.env[key] = before[key]
      }
    }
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

describe('peer relays seen on a discovery topic', function () {
  this.timeout(20000)

  const TOPIC = 'todo._peer-discovery._p2p._pubsub'
  let peerRelayService
  let decodeDiscoveryRecord
  let isPublicDialAddress
  let PEER_RELAY_PROTOCOL
  let publicKeyToProtobuf
  let CID
  let base36
  let service
  /** Peers with their keys: a record has to carry its author's key. */
  let keyed

  const start = async (node, init) => {
    service = peerRelayService({ ...FAST, sightingTopics: [TOPIC], ...init })(node.components)
    await service.start()
    await service.afterStart()
    await service.maintain()
    return service
  }

  /** A record as `@libp2p/pubsub-peer-discovery` encodes it. */
  const encodeRecord = (publicKey, addrs) => {
    const field = (tag, bytes) => {
      const length = []
      let n = bytes.length
      do {
        length.push((n & 0x7f) | (n > 0x7f ? 0x80 : 0))
        n >>>= 7
      } while (n > 0)
      return [tag, ...length, ...bytes]
    }
    const parts = [field(0x0a, publicKey)]
    for (const addr of addrs) parts.push(field(0x12, addr))
    return Uint8Array.from(parts.flat())
  }

  /** What gossipsub hands on for a record on the topic. */
  const sighting = (node, author, addrs, { topic = TOPIC, type = 'signed', key = author.key, recordKey = author.key } = {}) => {
    const data = encodeRecord(publicKeyToProtobuf(recordKey), addrs.map((addr) => multiaddr(addr).bytes))
    node.components.pubsub.dispatchEvent(
      new CustomEvent('message', {
        detail: type === 'signed' ? { type, topic, data, from: { toString: () => author.id }, key } : { type, topic, data },
      }),
    )
  }

  const autoTlsName = (ip, id) => {
    return `${ip.replaceAll('.', '-').replaceAll(':', '-')}.${CID.createV1(0x72, keyed.digests.get(id)).toString(base36)}.libp2p.direct`
  }

  before(async () => {
    ;({ peerRelayService, decodeDiscoveryRecord, isPublicDialAddress, PEER_RELAY_PROTOCOL } = await import('../dist/index.js'))
    const [{ generateKeyPair, publicKeyToProtobuf: toProtobuf }, cid, bases] = await Promise.all([
      import('@libp2p/crypto/keys'),
      import('multiformats/cid'),
      import('multiformats/bases/base36'),
    ])
    publicKeyToProtobuf = toProtobuf
    CID = cid.CID
    base36 = bases.base36
    keyed = { peers: [], digests: new Map() }
    for (let n = 0; n < 6; n++) {
      const key = (await generateKeyPair('Ed25519')).publicKey
      const digest = key.toMultihash()
      const id = base58btc.encode(digest.bytes).slice(1)
      keyed.peers.push({ id, key })
      keyed.digests.set(id, digest)
    }
  })

  afterEach(async () => {
    await service?.beforeStop()
    await service?.stop()
    service = null
  })

  const relayAnswers = () => ['/meshsub/1.2.0', PEER_RELAY_PROTOCOL]

  it('dials a relay seen on the topic and keeps it when it announces the peer protocol', async () => {
    const node = createFakeNode(relayAnswers)
    await start(node, {})
    const [relay] = keyed.peers
    const addr = `/ip4/203.0.7.7/tcp/9091/p2p/${relay.id}`
    // As libp2p's address manager writes them: with this peer's id, and a private one beside it.
    sighting(node, relay, [addr, `/ip4/10.0.0.7/tcp/9091/p2p/${relay.id}`])
    assert.equal(service.stats().sighted, 1)
    await waitFor(() => service.stats().connected === 1, 'the sighted relay to be connected')
    assert.deepEqual(node.dialled, [{ id: relay.id, addrs: [addr] }])
    assert.equal(service.isKnownPeerRelay(relay.id), true)
    assert.deepEqual(node.tags.get(relay.id), ['orbitdb-relay-peer'])
  })

  it('adds the peer id to an address that has none', async () => {
    const node = createFakeNode(relayAnswers)
    await start(node, {})
    const [relay] = keyed.peers
    sighting(node, relay, ['/ip4/203.0.7.8/tcp/9091'])
    await waitFor(() => service.stats().connected === 1, 'the sighted relay to be connected')
    assert.deepEqual(node.dialled[0].addrs, [`/ip4/203.0.7.8/tcp/9091/p2p/${relay.id}`])
  })

  it('does not keep a sighted peer that is a circuit relay without the peer protocol', async () => {
    const node = createFakeNode(() => ['/meshsub/1.2.0', '/libp2p/circuit/relay/0.2.0/hop'])
    await start(node, {})
    const [kubo] = keyed.peers
    sighting(node, kubo, [`/ip4/203.0.7.9/tcp/4001/p2p/${kubo.id}`])
    await waitFor(() => node.closed.includes(kubo.id), 'the connection to be closed')
    assert.equal(service.stats().connected, 0)
    assert.equal(service.stats().backedOff, 1)
    assert.equal(service.isKnownPeerRelay(kubo.id), false)
  })

  it('takes no record that is unsigned, about somebody else, on another topic, its own, or without an address it may dial', async () => {
    const node = createFakeNode(relayAnswers)
    await start(node, {})
    const [a, b, c] = keyed.peers
    const addrOf = (p, n = 1) => `/ip4/203.0.7.${n}/tcp/9091/p2p/${p.id}`
    sighting(node, a, [addrOf(a)], { type: 'unsigned' })
    // Signed by b, but the record carries a's key: a claim about a.
    sighting(node, b, [addrOf(a)], { recordKey: a.key })
    sighting(node, a, [addrOf(a)], { topic: 'another-topic' })
    // An app: circuit and WebRTC addresses only.
    sighting(node, c, [
      `/ip4/203.0.7.5/tcp/443/p2p/${b.id}/p2p-circuit/p2p/${c.id}`,
      `/ip4/192.168.1.2/udp/9093/webrtc-direct/p2p/${c.id}`,
    ])
    // An address that names another peer than the author.
    sighting(node, a, [addrOf(b, 2)])
    // A host name.
    sighting(node, a, [`/dns4/relay.example/tcp/443/tls/ws/p2p/${a.id}`])
    await new Promise((resolve) => setTimeout(resolve, 30))
    assert.equal(service.stats().sighted, 0)
    assert.deepEqual(node.dialled, [])
  })

  it('reads a record only when it is well formed and small', async () => {
    const [a] = keyed.peers
    const key = publicKeyToProtobuf(a.key)
    const addr = multiaddr(`/ip4/203.0.7.1/tcp/9091/p2p/${a.id}`).bytes
    const record = decodeDiscoveryRecord(encodeRecord(key, [addr]))
    assert.deepEqual([...record.publicKey], [...key])
    assert.equal(record.addrs.length, 1)
    assert.equal(decodeDiscoveryRecord(new Uint8Array(0)), null, 'no key')
    assert.equal(decodeDiscoveryRecord(Uint8Array.from([0x0a, 0x40, 1, 2])), null, 'truncated')
    assert.equal(decodeDiscoveryRecord(Uint8Array.from([0x0b, 1])), null, 'unknown wire type')
    assert.equal(decodeDiscoveryRecord(new Uint8Array(9000)), null, 'too large')
    assert.equal(decodeDiscoveryRecord(encodeRecord(key, Array.from({ length: 33 }, () => addr))), null, 'too many addresses')
    assert.equal(decodeDiscoveryRecord('not bytes'), null)
  })

  it('keeps a bounded number of sighted relays and forgets one whose records stop', async () => {
    const { generateKeyPair } = await import('@libp2p/crypto/keys')
    // Nothing answers: the test is about what is kept, not about places.
    const node = createFakeNode(() => 'refuse')
    await start(node, { max: 0, sightingTtlMs: 200 })
    // The clock stands still while the records come in: making 260 keys takes
    // longer than 200 ms on a busy machine, and the first would have expired.
    const realNow = Date.now
    let now = realNow()
    Date.now = () => now
    try {
      for (let n = 0; n < 260; n++) {
        const key = (await generateKeyPair('Ed25519')).publicKey
        const id = base58btc.encode(key.toMultihash().bytes).slice(1)
        sighting(node, { id, key }, [`/ip4/203.0.${Math.floor(n / 200)}.${(n % 200) + 1}/tcp/9091/p2p/${id}`])
      }
      assert.equal(service.stats().sighted, 256)
      now += 200
      assert.equal(service.stats().sighted, 256, 'kept for the whole time')
      now += 1
      assert.equal(service.stats().sighted, 0)
    } finally {
      Date.now = realNow
    }
  })

  it('shares the places with the list, a relay on both counting as listed', async () => {
    const node = createFakeNode(() => ['/meshsub/1.2.0', '/libp2p/circuit/relay/0.2.0/hop'])
    const [listed, sightedOnly] = keyed.peers
    const listedAddr = `/ip4/203.0.7.20/tcp/9091/p2p/${listed.id}`
    await start(node, { max: 1, discover: async () => [{ peerId: listed.id, multiaddrs: [listedAddr] }] })
    // The listed relay took the only place before it was also seen.
    sighting(node, listed, [listedAddr])
    sighting(node, sightedOnly, [`/ip4/203.0.7.21/tcp/9091/p2p/${sightedOnly.id}`])
    await service.maintain()
    assert.equal(service.stats().connected, 1)
    assert.deepEqual(node.dialled.map((d) => d.id), [listed.id])
    // Listed, it keeps its place with the hop protocol alone, as relays before the peer protocol do.
    assert.equal(service.isKnownPeerRelay(listed.id), true)
  })

  it('watches nothing when no topic is given', async () => {
    const node = createFakeNode(relayAnswers)
    await start(node, { sightingTopics: [] })
    const [relay] = keyed.peers
    sighting(node, relay, [`/ip4/203.0.7.7/tcp/9091/p2p/${relay.id}`])
    assert.equal(service.stats().sighted, 0)
    assert.deepEqual(node.dialled, [])
  })

  it('dials an AutoTLS address only when its name is that IP and that peer', async () => {
    const [p, q] = keyed.peers
    const ok = (ip, name, id = p.id) => `/ip4/${ip}/tcp/38190/tls/sni/${name}/ws/p2p/${id}`
    assert.equal(isPublicDialAddress(ok('45.144.209.37', autoTlsName('45.144.209.37', p.id))), true)
    // As a deployed relay announces it (2026-12-15).
    assert.equal(
      isPublicDialAddress(
        '/ip4/45.144.209.37/tcp/38190/tls/sni/45-144-209-37.k51qzi5uqu5diog6k04bqtnwftnfwms5esdmpq85yigi528tm2oail1t27pieg.libp2p.direct/ws/p2p/12D3KooWGZJm5ck84TCFhFex8RDjPgCVJxZrA4fzu3m12bVo89DR',
      ),
      true,
    )
    assert.equal(
      isPublicDialAddress(`/ip6/2a01:4f8::1/tcp/443/tls/sni/${autoTlsName('2a01-4f8--1', p.id)}/ws/p2p/${p.id}`),
      true,
    )
    // another IP in the name than in the address
    assert.equal(isPublicDialAddress(ok('45.144.209.37', autoTlsName('45.144.209.38', p.id))), false)
    // another peer in the name than in the address
    assert.equal(isPublicDialAddress(ok('45.144.209.37', autoTlsName('45.144.209.37', q.id))), false)
    // a private IP, also when the name matches it
    assert.equal(isPublicDialAddress(ok('10.0.0.1', autoTlsName('10.0.0.1', p.id))), false)
    assert.equal(isPublicDialAddress(ok('127.0.0.1', autoTlsName('127.0.0.1', p.id))), false)
    // another domain, a longer name, a name alone
    assert.equal(isPublicDialAddress(ok('45.144.209.37', autoTlsName('45.144.209.37', p.id).replace('libp2p.direct', 'libp2p.example'))), false)
    assert.equal(isPublicDialAddress(ok('45.144.209.37', `x.${autoTlsName('45.144.209.37', p.id)}`)), false)
    assert.equal(isPublicDialAddress(`/dns4/${autoTlsName('45.144.209.37', p.id)}/tcp/443/tls/ws/p2p/${p.id}`), false)
    // not a TLS WebSocket after all
    assert.equal(isPublicDialAddress(`/ip4/45.144.209.37/tcp/443/tls/sni/${autoTlsName('45.144.209.37', p.id)}/p2p/${p.id}`), false)
  })

  it('reads no peer out of a name longer than a host name can be', async () => {
    // The name is what a peer announces, and the peer id in it is parsed.
    const [p] = keyed.peers
    const name = `45-144-209-37.k${'a'.repeat(100_000)}.libp2p.direct`
    const began = Date.now()
    assert.equal(isPublicDialAddress(`/ip4/45.144.209.37/tcp/38190/tls/sni/${name}/ws/p2p/${p.id}`), false)
    assert.ok(Date.now() - began < 2000, `took ${Date.now() - began} ms`)
  })

  it('reads RELAY_PEER_DISCOVERY as a list, with pubsub as the default', async () => {
    const { peerRelayDiscoveryFromEnv, peerRelayInitFromEnv, pubsubDiscoveryTopicsFromEnv } = await import('../dist/index.js')
    const sources = (value) => [...peerRelayDiscoveryFromEnv(value == null ? {} : { RELAY_PEER_DISCOVERY: value })].sort()
    assert.deepEqual(sources(undefined), ['pubsub'])
    assert.deepEqual(sources(''), ['pubsub'])
    assert.deepEqual(sources('aleph'), ['aleph'])
    assert.deepEqual(sources(' Pubsub , aleph '), ['aleph', 'pubsub'])
    assert.deepEqual(sources('off'), [])
    assert.deepEqual(sources('pubsub,off'), [])
    const warn = console.warn
    console.warn = () => {}
    try {
      assert.deepEqual(sources('dht,aleph'), ['aleph'])
    } finally {
      console.warn = warn
    }
    assert.deepEqual(pubsubDiscoveryTopicsFromEnv({}), [TOPIC])
    assert.deepEqual(pubsubDiscoveryTopicsFromEnv({ PUBSUB_TOPICS: 'a, b,' }), ['a', 'b'])
    assert.deepEqual(pubsubDiscoveryTopicsFromEnv({ VITE_PUBSUB_TOPICS: 'c' }), ['c'])
    assert.deepEqual(peerRelayInitFromEnv({ RELAY_PEER_DISCOVERY: 'aleph' }).sightingTopics, [])
    assert.deepEqual(peerRelayInitFromEnv({ PUBSUB_TOPICS: 'x' }).sightingTopics, ['x'])
    assert.equal(peerRelayInitFromEnv({}).sightingTtlMs, 600_000)
    assert.equal(peerRelayInitFromEnv({ RELAY_PEER_SIGHTING_TTL_MS: '5' }).sightingTtlMs, 600_000)
    assert.equal(peerRelayInitFromEnv({ RELAY_PEER_SIGHTING_TTL_MS: '120000' }).sightingTtlMs, 120_000)
  })
})

describe('a database a peer relay is subscribed to', function () {
  this.timeout(20000)

  const RELAY = peer(1)
  const APP = peer(2)
  const OPEN = fakeAddress('zdpuHeldOpenHere')
  const ON_DISK = fakeAddress('zdpuHeldOnDiskNotOpen')
  const UNKNOWN = fakeAddress('zdpuNotHeldHere')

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
    state = { synced: [], fetched: [], remembered: [], announced: [], checked: [] }
    const databaseService = {
      prefetchManifestForLogging: async () => {},
      getCachedDbName: () => undefined,
      rememberDatabasePeer: (topic, peerId) => void state.remembered.push([topic, peerId]),
      isHeldOpen: (topic) => topic === OPEN,
      holdsOnDisk: async (topic) => {
        state.checked.push(topic)
        await new Promise((resolve) => setTimeout(resolve, 20))
        return topic === OPEN || topic === ON_DISK
      },
      fetchManifestChain: async (topic) => {
        state.fetched.push(topic)
        return { held: true, blocks: [], dbName: null }
      },
      syncAllOrbitDBRecords: async (topic) => {
        state.synced.push(topic)
        await new Promise((resolve) => setTimeout(resolve, 30))
      },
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

  it('has its heads published also when an app had the same database queued already', async () => {
    announce(APP, ON_DISK)
    announce(RELAY, ON_DISK)
    await settle()
    assert.deepEqual(state.synced, [ON_DISK])
    assert.deepEqual(state.announced, [ON_DISK])
  })

  it('is looked up on disk once while a peer relay sends its subscriptions again', async () => {
    for (let round = 0; round < 50; round++) announce(RELAY, UNKNOWN)
    await settle()
    assert.deepEqual(state.checked, [UNKNOWN])
    // Later, it is looked up again.
    announce(RELAY, UNKNOWN)
    await settle()
    assert.deepEqual(state.checked, [UNKNOWN, UNKNOWN])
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

describe('peer relays between real libp2p nodes', function () {
  this.timeout(60000)

  let nodes = []

  /** A libp2p node on 127.0.0.1. `relay`: with a relay server and the peer relay service. */
  const createNode = async ({ relay = false, peerRelays } = {}) => {
    const [{ createLibp2p }, { tcp }, { noise }, { yamux }, { identify }, { gossipsub }, { circuitRelayServer }, index] =
      await Promise.all([
        import('libp2p'),
        import('@libp2p/tcp'),
        import('@chainsafe/libp2p-noise'),
        import('@chainsafe/libp2p-yamux'),
        import('@libp2p/identify'),
        import('@libp2p/gossipsub'),
        import('@libp2p/circuit-relay-v2'),
        import('../dist/index.js'),
      ])
    const node = await createLibp2p({
      addresses: { listen: ['/ip4/127.0.0.1/tcp/0'] },
      transports: [tcp()],
      connectionEncrypters: [noise()],
      streamMuxers: [yamux()],
      services: {
        identify: identify(),
        pubsub: gossipsub({ allowPublishToZeroTopicPeers: true }),
        ...(relay ? { relay: circuitRelayServer() } : {}),
        ...(peerRelays ? { peerRelays: index.peerRelayService(peerRelays) } : {}),
      },
    })
    nodes.push(node)
    return node
  }
  const entryOf = (node) => ({
    peerId: node.peerId.toString(),
    multiaddrs: node.getMultiaddrs().map(String),
  })

  afterEach(async () => {
    await Promise.all(nodes.map((node) => node.stop().catch(() => {})))
    nodes = []
  })

  it('keeps a listed relay, and leaves a listed peer alone that is connected as an app', async () => {
    let list = []
    const relay = await createNode({
      relay: true,
      peerRelays: {
        discover: async () => list,
        refreshMs: 0,
        maintainMs: 3_600_000,
        identifyTimeoutMs: 3000,
        // The nodes of this test are on 127.0.0.1.
        addressFilter: () => true,
      },
    })
    const service = relay.services.peerRelays
    const other = await createNode({ relay: true, peerRelays: {} })
    const app = await createNode()

    // The app is connected to the relay, as a browser is.
    await app.dial(relay.getMultiaddrs())
    await waitFor(() => relay.getConnections(app.peerId).length === 1, 'the app to be connected')
    assert.equal(await service.isPeerRelay(app.peerId), false)

    // The list names the app's peer id, an unknown peer and a relay.
    list = [entryOf(app), entryOf(other)]
    await service.maintain()
    await waitFor(() => service.stats().connected === 1, 'the listed relay to be kept')

    assert.equal(relay.getConnections(app.peerId).length, 1, 'the app lost its connection')
    assert.equal(app.getConnections(relay.peerId).length, 1)
    assert.equal(service.isKnownPeerRelay(app.peerId), false)
    assert.equal(service.isKnownPeerRelay(other.peerId), true)
    assert.equal(service.stats().backedOff, 1)
    assert.ok((await relay.peerStore.get(other.peerId)).tags.has(PEER_RELAY_TAG_NAME))
    // The relay that was dialled recognises the one that dialled it.
    await waitFor(() => other.services.peerRelays.isKnownPeerRelay(relay.peerId), 'recognition by the dialled relay')
  })

  it('hangs up on a listed peer it dialled itself that is not a relay, and dials a lost relay again', async () => {
    const other = await createNode({ relay: true, peerRelays: {} })
    const app = await createNode()
    const relay = await createNode({
      relay: true,
      peerRelays: {
        discover: async () => [entryOf(app), entryOf(other)],
        maintainMs: 3_600_000,
        redialDelayMs: 50,
        addressFilter: () => true,
      },
    })
    const service = relay.services.peerRelays
    await waitFor(() => service.stats().connected === 1 && service.stats().backedOff === 1, 'the list to be worked through')
    await waitFor(() => relay.getConnections(app.peerId).length === 0, 'the connection it opened to be closed')
    assert.equal(relay.getConnections(other.peerId).length, 1)

    // The relay goes and is dialled again.
    await other.hangUp(relay.peerId)
    await waitFor(() => relay.getConnections(other.peerId).length === 0, 'the connection to drop', 10000).catch(() => {})
    await waitFor(
      () => relay.getConnections(other.peerId).length === 1 && service.stats().connected === 1,
      'the redial',
      15000,
    )
  })
})
