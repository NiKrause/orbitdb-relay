// A WebSocket whose other end is gone is closed, and frees its client's place.
// @libp2p/websockets before 10.1.29 ended an aborted connection with close code
// 1006, which may not be sent: the call threw, and the socket stayed open until
// the other end closed it, which a phone that fell asleep never does.
import assert from 'node:assert/strict'
import net from 'node:net'

import { createLibp2p } from 'libp2p'
import { webSockets } from '@libp2p/websockets'
import { ping } from '@libp2p/ping'
import { noise } from '@chainsafe/libp2p-noise'
import { yamux } from '@chainsafe/libp2p-yamux'
import { multiaddr } from '@multiformats/multiaddr'

const waitFor = async (check, ms) => {
  const until = Date.now() + ms
  while (Date.now() < until) {
    if (await check()) return true
    await new Promise((r) => setTimeout(r, 100))
  }
  return false
}

const node = (listen, connectionMonitor) =>
  createLibp2p({
    addresses: { listen },
    transports: [webSockets()],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    services: { ping: ping() },
    connectionMonitor,
    connectionGater: { denyDialMultiaddr: () => false },
  })

describe('a WebSocket whose other end is gone', function () {
  this.timeout(60000)

  let relay
  let limiter
  let port
  let openSockets
  const cleanup = []

  beforeEach(async () => {
    const limits = await import('../dist/services/client-limits.js')
    relay = await node(['/ip4/127.0.0.1/tcp/0/ws'], { enabled: true, pingInterval: 1000 })
    cleanup.push(() => relay.stop())
    limiter = limits.createClientLimiter({ perWindow: 100, windowMs: 1000, maxOpen: 64 })
    limits.guardWebSocketUpgrades(relay, limiter)
    const listener = relay.components.transportManager.getListeners()[0]
    port = Number(/\/tcp\/(\d+)\//.exec(relay.getMultiaddrs()[0].toString())[1])
    openSockets = () => new Promise((resolve) => listener.server.getConnections((_err, n) => resolve(n)))
  })

  afterEach(async () => {
    for (const stop of cleanup.splice(0).reverse()) await stop()
  })

  it('is closed when the app stops answering, and its place is free again', async () => {
    // Between the two, so that the app can fall silent with both sockets open.
    const pairs = []
    const between = net.createServer({ allowHalfOpen: true }, (app) => {
      const on = net.connect({ port, host: '127.0.0.1', allowHalfOpen: true })
      pairs.push([app, on])
      for (const socket of [app, on]) socket.on('error', () => {})
      app.pipe(on)
      on.pipe(app)
    })
    await new Promise((resolve) => between.listen(0, '127.0.0.1', resolve))
    cleanup.push(() => {
      for (const socket of pairs.flat()) socket.destroy()
      between.close()
    })
    const app = await node([], { enabled: false })
    cleanup.push(() => app.stop())
    await app.dial(multiaddr(`/ip4/127.0.0.1/tcp/${between.address().port}/ws`))
    assert.ok(await waitFor(() => relay.getConnections().length === 1, 5000))
    assert.equal(limiter.open('127.0.0.1'), 1)

    for (const [a, b] of pairs) {
      a.unpipe(b)
      b.unpipe(a)
      a.pause()
      b.pause()
    }
    assert.ok(await waitFor(() => relay.getConnections().length === 0, 30000), 'libp2p gives the connection up')
    assert.ok(await waitFor(async () => (await openSockets()) === 0, 2000), 'its socket is closed as well')
    assert.equal(limiter.open('127.0.0.1'), 0, 'its place is free')
  })

  it('is closed when it never says anything', async () => {
    const silent = net.connect(port, '127.0.0.1')
    silent.on('error', () => {})
    cleanup.push(() => silent.destroy())
    assert.ok(await waitFor(async () => (await openSockets()) === 1, 5000))
    assert.ok(await waitFor(async () => (await openSockets()) === 0, 20000), 'closed after the handshake timeout')
  })
})
