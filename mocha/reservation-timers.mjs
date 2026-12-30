// A relay reservation lasts as long as the relay promised: from the last
// renewal, and for a browser that reloads under the same peer id from its new
// one. The relay service under test is the one the relay runs, from
// `createLibp2pConfig`, with short reservations.
import assert from 'node:assert/strict'

import { createLibp2p } from 'libp2p'
import { tcp } from '@libp2p/tcp'
import { identify } from '@libp2p/identify'
import { noise } from '@chainsafe/libp2p-noise'
import { yamux } from '@chainsafe/libp2p-yamux'
import { circuitRelayTransport } from '@libp2p/circuit-relay-v2'
import { generateKeyPair } from '@libp2p/crypto/keys'
import { multiaddr } from '@multiformats/multiaddr'
import { MemoryDatastore } from 'datastore-core'

const TTL = 2000
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const waitFor = async (check, ms = 10000) => {
  const until = Date.now() + ms
  while (Date.now() < until) {
    if (await check()) return true
    await wait(20)
  }
  return false
}
const node = (options) =>
  createLibp2p({
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    ...options,
    services: { identify: identify(), ...options.services },
  })

describe('relay reservation timers', function () {
  this.timeout(30000)

  let relayService
  let releaseReservationsOnDisconnect
  /** @type {Array<() => unknown>} */
  let cleanup

  before(async () => {
    const { createLibp2pConfig } = await import('../dist/config/libp2p.js')
    ;({ releaseReservationsOnDisconnect } = await import('../dist/services/client-limits.js'))
    const before = process.env.RELAY_CIRCUIT_RESERVATION_TTL_MS
    process.env.RELAY_CIRCUIT_RESERVATION_TTL_MS = String(TTL)
    try {
      relayService = createLibp2pConfig(await generateKeyPair('Ed25519'), new MemoryDatastore()).services.relay
    } finally {
      if (before === undefined) delete process.env.RELAY_CIRCUIT_RESERVATION_TTL_MS
      else process.env.RELAY_CIRCUIT_RESERVATION_TTL_MS = before
    }
  })

  beforeEach(() => {
    cleanup = []
  })
  afterEach(async () => {
    for (const step of cleanup.reverse()) await step()
  })

  const startRelayNode = async () => {
    const relay = await node({
      addresses: { listen: ['/ip4/127.0.0.1/tcp/0'] },
      transports: [tcp()],
      services: { relay: relayService },
    })
    cleanup.push(() => relay.stop())
    cleanup.push(releaseReservationsOnDisconnect(relay))
    const address = relay.getMultiaddrs()[0].toString()
    const reservations = relay.services.relay.reservations
    const startClient = async (privateKey) => {
      const client = await node({
        privateKey,
        addresses: { listen: [`${address}/p2p-circuit`] },
        transports: [tcp(), circuitRelayTransport()],
      })
      cleanup.push(() => client.stop())
      assert.ok(await waitFor(() => reservations.has(client.peerId)), 'reserved')
      return client
    }
    /** What the relay's service does with a peer's RESERVE, the first and each renewal. */
    const grant = (peer) => relay.services.relay.reservationStore.reserve(peer, multiaddr(address))
    return { relay, address, reservations, startClient, grant }
  }
  const newPeer = async (relayNode) => (await relayNode.startClient(await generateKeyPair('Ed25519'))).peerId

  /** How long after `since` the reservation went. */
  const lasted = async (reservations, peer, since) => {
    assert.ok(await waitFor(() => !reservations.has(peer), TTL * 3), 'the reservation ended')
    return Date.now() - since
  }
  const assertFullTime = (ms) =>
    assert.ok(ms > TTL - 100 && ms < TTL + 1000, `lasted ${ms} ms after the last grant, promised ${TTL}`)

  it('ends one that is not renewed', async () => {
    const relayNode = await startRelayNode()
    const since = Date.now()
    assertFullTime(await lasted(relayNode.reservations, await newPeer(relayNode), since))
  })

  it('keeps one for its whole time after each renewal, not only the first', async () => {
    const relayNode = await startRelayNode()
    const peer = await newPeer(relayNode)
    let since
    for (let renewal = 0; renewal < 4; renewal++) {
      await wait(TTL * 0.7)
      assert.ok(relayNode.reservations.has(peer), `there at renewal ${renewal + 1}`)
      since = Date.now()
      assert.equal(relayNode.grant(peer).status, 'OK')
    }
    assertFullTime(await lasted(relayNode.reservations, peer, since))
  })

  it('keeps the new one of a peer that reloads, also when the old one was renewed, and calls reach it', async () => {
    const { relay, address, reservations, startClient, grant } = await startRelayNode()
    const privateKey = await generateKeyPair('Ed25519')
    const first = await startClient(privateKey)
    await wait(200)
    grant(first.peerId)
    await wait(200)
    grant(first.peerId)
    const oldEnds = Date.now() + TTL
    await wait(TTL * 0.5)
    await first.stop()
    assert.ok(await waitFor(() => !reservations.has(first.peerId)), 'released on disconnect')

    const second = await startClient(privateKey)
    const since = Date.now()
    assert.ok(second.peerId.equals(first.peerId), 'the same peer id')
    assert.ok(since < oldEnds, 'back before the old reservation would have ended')

    await wait(oldEnds + 300 - Date.now())
    const caller = await node({ transports: [tcp(), circuitRelayTransport()] })
    cleanup.push(() => caller.stop())
    const connection = await caller.dial(multiaddr(`${address}/p2p-circuit/p2p/${second.peerId}`))
    assert.ok(connection.remotePeer.equals(second.peerId), 'reached through the relay')
    assert.equal(relay.getConnections(second.peerId).length, 1)

    assertFullTime(await lasted(reservations, second.peerId, since))
  })
})
