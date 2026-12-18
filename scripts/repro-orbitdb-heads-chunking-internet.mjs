#!/usr/bin/env node
/**
 * OrbitDB's heads exchange over the internet (orbitdb/orbitdb#1261).
 *
 * `repro-orbitdb-heads-chunking.mjs` shows the loss on loopback, with a reader
 * that is made slow. This script asks whether it happens on a real network
 * path, with nothing made slow:
 *
 *   1. Alice and Bob, both in this process, write into the same `events`
 *      database while apart. Alice takes Bob's entry with no network (its
 *      blocks are copied and joined): her log has two heads. Bob leaves.
 *   2. Alice and Carol each connect to a public relay (`--relay`, a multiaddr
 *      such as `/dns4/<host>/tcp/443/tls/ws/p2p/<id>`). Carol listens on
 *      `/p2p-circuit` only and Alice has no listener, so the one connection
 *      between them is a relayed circuit: every head goes from this machine to
 *      the relay and back over the internet.
 *   3. Alice sends Carol her heads, as OrbitDB does when it sees a peer
 *      subscribe. Carol reads them with plain OrbitDB 4.0.4 (or, with
 *      `--framed`, through the relay's framing), and logs every chunk.
 *
 * No pubsub runs: the nodes get a pubsub service that sends nothing, and the
 * subscription Alice reacts to is handed to her directly. So the relay never
 * learns the database's topic, does not open it, stores nothing of it, and
 * cannot deliver an entry to Carol by another path: what Carol holds came
 * through the heads exchange on the circuit, or not at all.
 *
 *   pnpm run build
 *   node scripts/repro-orbitdb-heads-chunking-internet.mjs --relay <multiaddr> \
 *     [--rounds N] [--heads N] [--pad BYTES] [--framed]
 *
 * `--heads N` gives Alice's log N heads (N writers, default 2). `--pad BYTES`
 * adds that many bytes to every entry, to try heads larger than one chunk.
 */
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { createLibp2p } from 'libp2p'
import { createHeliaLight } from 'helia'
import { withBitswap } from '@helia/bitswap'
import { withLibp2p } from '@helia/libp2p'
import { createOrbitDB, IPFSAccessController } from '@orbitdb/core'
import { noise } from '@chainsafe/libp2p-noise'
import { yamux } from '@chainsafe/libp2p-yamux'
import { identify } from '@libp2p/identify'
import { ping } from '@libp2p/ping'
import { circuitRelayTransport } from '@libp2p/circuit-relay-v2'
import { tcp } from '@libp2p/tcp'
import { webSockets } from '@libp2p/websockets'
import { multiaddr } from '@multiformats/multiaddr'
import { CID } from 'multiformats/cid'
import { sha512 } from 'multiformats/hashes/sha2'
import * as dagCbor from '@ipld/dag-cbor'
import * as dagJson from '@ipld/dag-json'
import * as json from 'multiformats/codecs/json'

const args = process.argv.slice(2)
const option = (name, fallback) => {
  const i = args.indexOf(name)
  return i >= 0 ? args[i + 1] : fallback
}
const relayAddr = option('--relay')
if (!relayAddr) {
  console.error('usage: --relay /dns4/<host>/tcp/443/tls/ws/p2p/<id> [--rounds N] [--heads N] [--pad BYTES] [--framed]')
  process.exit(2)
}
const rounds = Number(option('--rounds', 5))
const headCount = Number(option('--heads', 2))
const pad = Number(option('--pad', 200))
const framed = args.includes('--framed')
const SETTLE_MS = 20000

const framing = framed ? await import('../dist/services/orbitdb-heads-framing.js') : null

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const waitFor = async (check, timeoutMs, intervalMs = 200) => {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    if (await check()) return true
    await sleep(intervalMs)
  }
  return false
}

/** A pubsub that sends nothing: OrbitDB subscribes to it, and the events it reacts to are dispatched by hand. */
class SilentPubsub extends EventTarget {
  subscribe() {}
  unsubscribe() {}
  async publish() {
    return { recipients: [] }
  }
  getTopics() {
    return []
  }
  getSubscribers() {
    return []
  }
  getPeers() {
    return []
  }
}

const createNode = async (dir, listen) => {
  const pubsub = new SilentPubsub()
  const libp2p = await createLibp2p({
    addresses: { listen },
    transports: [tcp(), webSockets(), circuitRelayTransport()],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    services: { identify: identify(), ping: ping(), pubsub: () => pubsub },
  })
  const ipfs = await withBitswap(
    withLibp2p(createHeliaLight({ codecs: [dagCbor, dagJson, json], hashers: [sha512] }), libp2p),
  ).start()
  const orbitdb = await createOrbitDB({ ipfs, directory: dir })
  return { libp2p, ipfs, orbitdb, pubsub }
}

const stopNode = async (node) => {
  if (!node) return
  await node.orbitdb.stop().catch(() => {})
  await node.ipfs.stop().catch(() => {})
  await node.libp2p.stop().catch(() => {})
}

/** Tell `from`'s OrbitDB that `peer` subscribed to `address`: it then dials `peer` and sends its heads. */
const announceSubscription = (from, peer, address) =>
  from.pubsub.dispatchEvent(
    new CustomEvent('subscription-change', {
      detail: { peerId: peer.libp2p.peerId, subscriptions: [{ topic: address, subscribe: true }] },
    }),
  )

const isHeads = (protocols) => [protocols].flat().some((p) => String(p).startsWith('/orbitdb/heads/'))

/** Log every chunk read from a heads stream, with the peer and the path it came on. */
const tap = (stream, connection, chunks, side) => {
  const read = stream[Symbol.asyncIterator].bind(stream)
  const from = String(connection?.remotePeer ?? '?')
  const path = String(connection?.remoteAddr ?? '?').includes('/p2p-circuit') ? 'circuit' : 'direct'
  const t0 = Date.now()
  Object.defineProperty(stream, Symbol.asyncIterator, {
    configurable: true,
    value: async function* () {
      for await (const chunk of { [Symbol.asyncIterator]: read }) {
        chunks.push({ side, from: from.slice(-6), path, bytes: chunk.byteLength, ms: Date.now() - t0 })
        yield chunk
      }
    },
  })
  return framing ? framing.frameOrbitdbHeadsStream(stream) : stream
}

const tapHeadsOf = (node, chunks) => {
  const { libp2p } = node
  const handle = libp2p.handle.bind(libp2p)
  const dialProtocol = libp2p.dialProtocol.bind(libp2p)
  libp2p.handle = (protocols, handler, options) =>
    handle(
      protocols,
      isHeads(protocols) ? (stream, connection) => handler(tap(stream, connection, chunks, 'answered'), connection) : handler,
      options,
    )
  libp2p.dialProtocol = async (peer, protocols, options) => {
    const stream = await dialProtocol(peer, protocols, options)
    if (!isHeads(protocols)) return stream
    const connection = libp2p.getConnections(peer?.toString ? peer : undefined).find((c) => c.streams?.includes?.(stream))
      ?? libp2p.getConnections().find((c) => String(c.remotePeer) === String(peer))
    return tap(stream, connection, chunks, 'dialled')
  }
}

/** Copy the identity blocks Carol needs to verify the entries, so she fetches nothing over the network. */
const copyIdentityBlocks = async (from, to, entries) => {
  for (const hash of new Set(entries.map((e) => e.identity))) {
    const cid = CID.parse(hash)
    await to.ipfs.blockstore.put(cid, await from.ipfs.blockstore.get(cid))
  }
}

const openNamed = (node, name) =>
  node.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })

const round = async (root, n) => {
  const name = `heads-chunking-internet-${process.pid}-${n}-${Date.now()}`
  const writers = []
  let alice
  let carol
  try {
    // Alice and the other writers: each writes one entry on their own.
    alice = await createNode(join(root, `alice-${n}`), [])
    alice.db = await openNamed(alice, name)
    const aliceErrors = []
    alice.db.events.on('error', (error) => aliceErrors.push(error.message))
    const address = alice.db.address
    await alice.db.add({ from: 'writer-0', pad: 'x'.repeat(pad) })
    for (let w = 1; w < headCount; w++) {
      const writer = await createNode(join(root, `writer-${n}-${w}`), [])
      writers.push(writer)
      writer.db = await openNamed(writer, name)
      await writer.db.add({ from: `writer-${w}`, pad: 'x'.repeat(pad) })
      // Alice takes the writer's entry with no network: the blocks are copied
      // and joined, so only the exchange with Carol below goes over a wire.
      const [entry] = await writer.db.log.values()
      await alice.ipfs.blockstore.put(CID.parse(entry.hash), await writer.ipfs.blockstore.get(CID.parse(entry.hash)))
      await copyIdentityBlocks(writer, alice, [entry])
      await alice.db.log.joinEntry(entry)
    }
    for (const writer of writers.splice(0)) await stopNode(writer)
    const heads = await alice.db.log.heads()
    if (heads.length !== headCount) throw new Error(`Alice has ${heads.length} heads, not ${headCount}`)
    const headSizes = []
    for (const { hash } of heads) headSizes.push((await alice.db.log.storage.get(hash)).byteLength)

    // Carol: reachable only through the relay.
    carol = await createNode(join(root, `carol-${n}`), ['/p2p-circuit'])
    const chunks = []
    const errors = []
    tapHeadsOf(carol, chunks)
    await carol.libp2p.dial(multiaddr(relayAddr))
    if (!(await waitFor(() => carol.libp2p.getMultiaddrs().some((a) => a.toString().includes('/p2p-circuit')), 30000))) {
      throw new Error('Carol got no reservation on the relay')
    }
    carol.db = await openNamed(carol, name)
    if (carol.db.address !== address) throw new Error('Carol opened another address')
    carol.db.events.on('error', (error) => errors.push(error.message))
    await copyIdentityBlocks(alice, carol, await alice.db.log.values())

    const circuit = multiaddr(`${relayAddr}/p2p-circuit/p2p/${carol.libp2p.peerId}`)
    const connection = await alice.libp2p.dial(circuit)
    const pathToCarol = String(connection.remoteAddr).includes('/p2p-circuit') ? 'circuit' : 'direct'
    const rttMs = await alice.libp2p.services.ping.ping(multiaddr(relayAddr)).catch(() => null)
    const t0 = Date.now()
    announceSubscription(alice, carol, address)
    await waitFor(async () => (await carol.db.all()).length === headCount, SETTLE_MS)
    const entries = (await carol.db.all()).map((e) => e.value.from).sort()
    const result = {
      round: n,
      framed,
      pathToCarol,
      limited: connection.limits != null,
      rttToRelayMs: rttMs,
      headSizes,
      chunksCarolRead: chunks,
      carolEntries: entries.length,
      carolErrors: errors,
      aliceErrors,
      lost: headCount - entries.length,
      ms: Date.now() - t0,
    }
    console.log(JSON.stringify(result))
    return result
  } finally {
    for (const node of [alice, carol, ...writers]) await stopNode(node)
  }
}

const localOrbitDbDir = join(process.cwd(), 'orbitdb')
const root = await mkdtemp(join(tmpdir(), 'heads-chunking-internet-'))
const results = []
try {
  for (let n = 1; n <= rounds; n++) {
    try {
      results.push(await round(root, n))
    } catch (error) {
      console.log(JSON.stringify({ round: n, failed: error.message, stack: process.env.DEBUG_STACK ? error.stack : undefined }))
    }
  }
} finally {
  await rm(root, { recursive: true, force: true })
  await rm(localOrbitDbDir, { recursive: true, force: true })
}
const lost = results.reduce((sum, r) => sum + r.lost, 0)
const merged = results.filter((r) => r.chunksCarolRead.length < headCount).length
console.log(
  `${framed ? 'framed' : 'unframed'}, ${headCount} heads of ~${pad} B padding, over ${relayAddr.split('/')[2]}: ` +
    `${results.length} of ${rounds} rounds ran, ${merged} with fewer chunks than heads, ` +
    `${lost} of ${results.length * headCount} entries never reached Carol`,
)
process.exit(0)
