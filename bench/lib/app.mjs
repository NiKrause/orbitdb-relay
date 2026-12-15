/**
 * A synthetic app: one person with deContact's network stack, in Node.
 *
 * libp2p with WebSockets, Noise and Yamux, gossipsub, and pubsub discovery
 * every 5 s on the topic the relays forward (deContact's `src/config.js`),
 * Helia with bitswap, and OrbitDB. No DHT and no WebRTC: a browser reaches a
 * relay over (secure) WebSockets, and the bench measures the relay, not the
 * paths between apps. In the sandbox the gateways of the `harness` stack are
 * not reachable, so they fail at once.
 */
import { createLibp2p } from 'libp2p'
import { createHeliaLight } from 'helia'
import { withBitswap } from '@helia/bitswap'
import { withLibp2p } from '@helia/libp2p'
import { createOrbitDB } from '@orbitdb/core'
import { gossipsub } from '@libp2p/gossipsub'
import { noise } from '@chainsafe/libp2p-noise'
import { yamux } from '@chainsafe/libp2p-yamux'
import { identify } from '@libp2p/identify'
import { ping } from '@libp2p/ping'
import { pubsubPeerDiscovery } from '@libp2p/pubsub-peer-discovery'
import { webSockets } from '@libp2p/websockets'
import { withHTTP } from '@helia/http'
import { sha512 } from 'multiformats/hashes/sha2'
import * as dagCbor from '@ipld/dag-cbor'
import * as dagJson from '@ipld/dag-json'
import * as json from 'multiformats/codecs/json'
import { MemoryBlockstore } from 'blockstore-core'

export const DISCOVERY_TOPIC = 'todo._peer-discovery._p2p._pubsub'

/** The Helia stacks a synthetic app can have. */
export const STACKS = ['decontact', 'harness']

/**
 * @param {{ directory: string, stack?: 'decontact' | 'harness', discoveryTopics?: string[], discoveryIntervalMs?: number }} options
 *   `stack`: `decontact` is deContact's Helia, bitswap and nothing else
 *   (`src/lib/network/p2p-operations.js`). `harness` adds `withHTTP` (trustless
 *   gateways, delegated routing), as the clients of this repository's tests do
 *   (`mocha/lib/relay-replication-harness.mjs`). The two behave differently
 *   when several apps arrive at once; see bench/README.md.
 */
export async function createApp({ directory, stack = 'decontact', discoveryTopics = [DISCOVERY_TOPIC], discoveryIntervalMs = 5000 }) {
  if (!STACKS.includes(stack)) throw new Error(`unknown app stack ${stack}`)
  const libp2p = await createLibp2p({
    addresses: { listen: [] },
    transports: [webSockets()],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    peerDiscovery:
      discoveryTopics.length > 0
        ? [pubsubPeerDiscovery({ interval: discoveryIntervalMs, topics: discoveryTopics, listenOnly: false })]
        : [],
    connectionManager: { maxConnections: 16 },
    services: {
      identify: identify(),
      ping: ping(),
      pubsub: gossipsub({ allowPublishToZeroTopicPeers: true }),
    },
  })
  const blockstore = new MemoryBlockstore()
  const ipfs = await withLocalBitswapLedger(
    withLibp2p(
      (stack === 'harness' ? withHTTP : (helia) => helia)(
        createHeliaLight({ blockstore, codecs: [dagCbor, dagJson, json], hashers: [sha512] }),
      ),
      libp2p,
    ),
    blockstore,
  ).start()
  const orbitdb = await createOrbitDB({ ipfs, directory })
  return { libp2p, ipfs, orbitdb }
}

/**
 * `withBitswap`, answering peers from the local blockstore only.
 *
 * @helia/bitswap before 4.0.9 answers a want by reading Helia's networked
 * blockstore: a want for a block the app lacks becomes the app's own want,
 * with no deadline, and every block queued for that peer waits behind it.
 * 4.0.9 checks `has` first. This repository installs 4.0.6 (the relay works
 * around it the same way, src/services/orbitdb-replication-service.ts, #66);
 * deContact's browsers run 4.0.20. Without this, apps that arrive together
 * block each other: the relay asks every app for every book's blocks (#118).
 */
function withLocalBitswapLedger(helia, blockstore) {
  const addMixin = (mixin) =>
    helia.addMixin({
      ...mixin,
      start: (node) =>
        mixin.start(new Proxy(node, { get: (target, prop) => (prop === 'blockstore' ? blockstore : Reflect.get(target, prop)) })),
    })
  withBitswap(new Proxy(helia, { get: (target, prop) => (prop === 'addMixin' ? addMixin : Reflect.get(target, prop)) }))
  return helia
}

export async function stopApp(app) {
  for (const step of [() => app.orbitdb.stop(), () => app.ipfs.stop(), () => app.libp2p.stop()]) {
    try {
      await step()
    } catch {}
  }
}
