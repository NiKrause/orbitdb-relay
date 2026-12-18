import assert from 'node:assert/strict'

// The relay says which version it runs when a peer identifies it: libp2p identify's
// agentVersion is `orbitdb-relay/<version> node/<version>` (src/config/libp2p.ts,
// relayUserAgent). An app reads it from its peer store after identify, as below.

describe('the relay identifies itself with its version', function () {
  this.timeout(30000)

  /** @type {any[]} */
  const nodes = []
  afterEach(async () => {
    await Promise.all(nodes.splice(0).map((node) => node.stop().catch(() => {})))
  })

  it('names orbitdb-relay and its version in the agent version', async () => {
    const [{ relayUserAgent, createLibp2pConfig }, { RELAY_VERSION }, { generateKeyPair }] = await Promise.all([
      import('../dist/config/libp2p.js'),
      import('../dist/version.js'),
      import('@libp2p/crypto/keys'),
    ])
    assert.equal(relayUserAgent(), `orbitdb-relay/${RELAY_VERSION} node/${process.versions.node}`)
    const config = createLibp2pConfig(await generateKeyPair('Ed25519'), {})
    assert.deepEqual(config.nodeInfo, { userAgent: relayUserAgent() })
  })

  it('reaches a peer that identifies it: in the identify result and in its peer store', async () => {
    const [{ relayUserAgent }, { createLibp2p }, { tcp }, { noise }, { yamux }, { identify }, { toString }] = await Promise.all([
      import('../dist/config/libp2p.js'),
      import('libp2p'),
      import('@libp2p/tcp'),
      import('@chainsafe/libp2p-noise'),
      import('@chainsafe/libp2p-yamux'),
      import('@libp2p/identify'),
      import('uint8arrays/to-string'),
    ])
    const node = (/** @type {object} */ nodeInfo) =>
      createLibp2p({
        addresses: { listen: ['/ip4/127.0.0.1/tcp/0'] },
        transports: [tcp()],
        connectionEncrypters: [noise()],
        streamMuxers: [yamux()],
        services: { identify: identify() },
        ...nodeInfo,
      })
    // the relay's nodeInfo, as createLibp2pConfig sets it; the app with libp2p's own
    const relay = await node({ nodeInfo: { userAgent: relayUserAgent() } })
    const app = await node({})
    nodes.push(relay, app)

    // identify runs by itself on every new connection; the app hears it as peer:identify
    const identifies = (/** @type {any} */ node, /** @type {any} */ other) =>
      new Promise((resolve) => {
        node.addEventListener('peer:identify', (/** @type {any} */ event) => {
          if (event.detail.peerId.equals(other.peerId)) resolve(event.detail)
        })
      })
    const identified = identifies(app, relay)
    const relayIdentified = identifies(relay, app)
    await app.dial(relay.getMultiaddrs()[0])
    const result = await identified
    assert.equal(result.agentVersion, relayUserAgent())

    // and it is kept: the peer store's metadata AgentVersion, as bytes
    const peer = await app.peerStore.get(relay.peerId)
    assert.equal(toString(peer.metadata.get('AgentVersion')), relayUserAgent())
    // the other way round the relay sees libp2p's own, not ours
    await relayIdentified
    const appSeen = await relay.peerStore.get(app.peerId)
    assert.match(toString(appSeen.metadata.get('AgentVersion')), /^js-libp2p\//)
  })
})
