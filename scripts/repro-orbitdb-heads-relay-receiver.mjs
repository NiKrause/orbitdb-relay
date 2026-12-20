#!/usr/bin/env node
/**
 * Does a deployed relay take heads that plain OrbitDB cannot (orbitdb/orbitdb#1261)?
 *
 *   1. Alice and Bob write into the same `events` database while apart. Alice
 *      takes Bob's entry with no network (its blocks are copied and joined),
 *      so her log has two heads. Bob never connects to anything.
 *   2. Alice, with plain OrbitDB 4.0.4 and gossipsub, connects to the relay
 *      (`--relay`, a multiaddr). The relay sees her subscribe, opens the
 *      database and exchanges heads with her: her two heads go to the relay's
 *      own heads handler over the internet, unframed, as any app sends them.
 *      Alice writes nothing after that, so no pubsub message carries a head.
 *   3. Alice leaves. Carol, a new peer, connects to the relay and opens the
 *      address. What she gets can only have come from the relay. Carol reads
 *      heads through the relay's framing, so a head larger than one chunk
 *      fails on the relay's side or not at all, never on hers.
 *
 * `--pad BYTES` (default 300000) makes every entry that much larger: a head
 * over 256 KiB arrives in several chunks, which plain OrbitDB cannot decode.
 * The relay keeps the test database like any other it was sent.
 *
 *   pnpm run build
 *   node scripts/repro-orbitdb-heads-relay-receiver.mjs --relay <multiaddr> [--pad BYTES] [--rounds N]
 */
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { IPFSAccessController } from '@orbitdb/core'
import { multiaddr } from '@multiformats/multiaddr'
import { CID } from 'multiformats/cid'

import { createClient, stopClient } from '../mocha/lib/relay-replication-harness.mjs'

const args = process.argv.slice(2)
const option = (name, fallback) => {
  const i = args.indexOf(name)
  return i >= 0 ? args[i + 1] : fallback
}
const relayAddr = option('--relay')
if (!relayAddr) {
  console.error('usage: --relay /dns4/<host>/tcp/443/tls/ws/p2p/<id> [--pad BYTES] [--rounds N]')
  process.exit(2)
}
const pad = Number(option('--pad', 300000))
const rounds = Number(option('--rounds', 1))
const relayHost = relayAddr.split('/')[2]
const framing = await import('../dist/services/orbitdb-heads-framing.js')

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const waitFor = async (check, timeoutMs, intervalMs = 500) => {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    if (await check()) return true
    await sleep(intervalMs)
  }
  return false
}

/** Make a node read heads one at a time, with the relay's own framing (as heads-framing-peers.mjs does). */
const frameHeadsOf = (client) => {
  const { libp2p } = client
  const handle = libp2p.handle.bind(libp2p)
  const dialProtocol = libp2p.dialProtocol.bind(libp2p)
  libp2p.handle = (protocols, handler, options) => {
    const list = Array.isArray(protocols) ? protocols : [protocols]
    return Promise.all(list.map((p) => handle(p, framing.withOrbitdbHeadsFraming(p, handler), options)))
  }
  libp2p.dialProtocol = async (peer, protocols, options) =>
    framing.frameDialedOrbitdbHeadsStream(await dialProtocol(peer, protocols, options), Array.isArray(protocols) ? protocols : [protocols])
}

/** Log the chunks a node sends on heads streams, to see that the heads left as plain OrbitDB sends them. */
const countSentHeads = (client, sent) => {
  const { libp2p } = client
  const handle = libp2p.handle.bind(libp2p)
  const dialProtocol = libp2p.dialProtocol.bind(libp2p)
  const wrap = (stream) => {
    const send = stream.send.bind(stream)
    stream.send = (bytes) => {
      sent.push(bytes.byteLength)
      return send(bytes)
    }
    return stream
  }
  libp2p.handle = (protocols, handler, options) =>
    handle(protocols, String(protocols).startsWith('/orbitdb/heads/') ? (s, c) => handler(wrap(s), c) : handler, options)
  libp2p.dialProtocol = async (peer, protocols, options) => {
    const stream = await dialProtocol(peer, protocols, options)
    return [protocols].flat().some((p) => String(p).startsWith('/orbitdb/heads/')) ? wrap(stream) : stream
  }
}

const copyBlock = async (from, to, hash) => {
  const cid = CID.parse(hash)
  await to.ipfs.blockstore.put(cid, await from.ipfs.blockstore.get(cid))
}

const relayKnows = async (address) => {
  const url = `https://${relayHost}/pinning/databases?address=${encodeURIComponent(address)}`
  const res = await fetch(url).catch((error) => ({ status: `fetch failed: ${error.message}` }))
  return res.status === 200 ? (await res.json()).databases?.[0] ?? true : res.status
}

const round = async (root, n) => {
  const name = `heads-relay-receiver-${process.pid}-${n}-${Date.now()}`
  const open = (client) => client.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })
  let alice
  let bob
  let carol
  try {
    alice = await createClient(join(root, `alice-${n}`))
    bob = await createClient(join(root, `bob-${n}`))
    alice.db = await open(alice)
    bob.db = await open(bob)
    const address = alice.db.address
    const aliceErrors = []
    alice.db.events.on('error', (error) => aliceErrors.push(error.message))
    await alice.db.add({ from: 'Alice', pad: 'a'.repeat(pad) })
    await bob.db.add({ from: 'Bob', pad: 'b'.repeat(pad) })
    const [bobEntry] = await bob.db.log.values()
    await copyBlock(bob, alice, bobEntry.hash)
    await copyBlock(bob, alice, bobEntry.identity)
    await alice.db.log.joinEntry(bobEntry)
    await stopClient(bob)
    bob = null
    const heads = await alice.db.log.heads()
    if (heads.length !== 2) throw new Error(`Alice has ${heads.length} heads, not 2`)
    const headSizes = []
    for (const { hash } of heads) headSizes.push((await alice.db.log.storage.get(hash)).byteLength)

    // Alice brings both heads to the relay.
    const sent = []
    countSentHeads(alice, sent)
    const t0 = Date.now()
    await alice.libp2p.dial(multiaddr(relayAddr))
    // Both heads have left once Alice has sent two heads-sized chunks; give
    // the relay time to join them before she goes.
    await waitFor(() => sent.filter((b) => b >= Math.min(...headSizes)).length >= 2, 60000)
    const sentMs = Date.now() - t0
    await sleep(15000)
    const knownWhileAliceThere = await relayKnows(address)
    await stopClient(alice)
    alice = null

    // Carol comes after Alice has gone.
    carol = await createClient(join(root, `carol-${n}`))
    frameHeadsOf(carol)
    const carolErrors = []
    await carol.libp2p.dial(multiaddr(relayAddr))
    carol.db = await carol.orbitdb.open(address)
    carol.db.events.on('error', (error) => carolErrors.push(error.message))
    await waitFor(async () => (await carol.db.all()).length === 2, 90000)
    const entries = (await carol.db.all()).map((e) => e.value.from).sort()
    const result = {
      round: n,
      relay: relayHost,
      address,
      headSizes,
      aliceSentChunks: sent,
      aliceSentMs: sentMs,
      aliceErrors,
      relayKnows: knownWhileAliceThere,
      carolEntries: entries,
      carolErrors,
      relayHeld: entries.length,
    }
    console.log(JSON.stringify(result))
    return result
  } finally {
    for (const client of [alice, bob, carol]) if (client) await stopClient(client).catch(() => {})
  }
}

const localOrbitDbDir = join(process.cwd(), 'orbitdb')
const root = await mkdtemp(join(tmpdir(), 'heads-relay-receiver-'))
const results = []
try {
  for (let n = 1; n <= rounds; n++) {
    try {
      results.push(await round(root, n))
    } catch (error) {
      console.log(JSON.stringify({ round: n, failed: error.message }))
    }
  }
} finally {
  await rm(root, { recursive: true, force: true })
  await rm(localOrbitDbDir, { recursive: true, force: true })
}
const held = results.reduce((sum, r) => sum + r.relayHeld, 0)
console.log(`relay ${relayHost}, heads of ~${pad} B: ${results.length} of ${rounds} rounds ran, Carol got ${held} of ${results.length * 2} entries from the relay`)
process.exit(0)
