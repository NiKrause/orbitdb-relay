#!/usr/bin/env node
/**
 * How OrbitDB's heads exchange loses a head (orbitdb/orbitdb#1261).
 *
 * Plain OrbitDB on both sides, with no relay and no relay code in the stream:
 *
 *   1. Alice and Bob write into the same `events` database while apart.
 *   2. They meet, each takes the other's entry, and Alice's log has two heads.
 *   3. Bob leaves. Carol opens the database while she is connected to Alice
 *      only. Nobody writes after that, so pubsub delivers nothing: the heads
 *      exchange is the only way an entry reaches Carol.
 *
 * Carol logs the size of every chunk she reads from a `/orbitdb/heads/*`
 * stream, next to the sizes of the heads Alice sends, and the errors her
 * database emits. Then the script counts the entries Carol ends up with.
 *
 * With `--framed`, Carol's heads streams also go through the relay's framing
 * (`dist/services/orbitdb-heads-framing.js`, the fix), so the two runs can be
 * compared. Run `pnpm run build` first.
 *
 * With `--slow-reader MS`, Carol waits MS milliseconds before each read, as a
 * receiver does while `onSynced` is still busy with the previous head (the
 * relay checks access and verifies identities there). Heads that arrive in the
 * meantime are read as one chunk. Without it, on loopback, each head usually
 * arrives as a chunk of its own and nothing is lost.
 *
 *   node scripts/repro-orbitdb-heads-chunking.mjs [--framed] [--slow-reader MS] [--rounds N]
 */
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { IPFSAccessController } from '@orbitdb/core'

import { createClient, stopClient, waitFor } from '../mocha/lib/relay-replication-harness.mjs'

const args = process.argv.slice(2)
const framed = args.includes('--framed')
const roundsArg = args.indexOf('--rounds')
const rounds = roundsArg >= 0 ? Number(args[roundsArg + 1]) : 3
const slowArg = args.indexOf('--slow-reader')
const slowReaderMs = slowArg >= 0 ? Number(args[slowArg + 1]) : 0
const SETTLE_MS = 8000
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

const framing = framed ? await import('../dist/services/orbitdb-heads-framing.js') : null

const isHeads = (protocols) => [protocols].flat().some((protocol) => String(protocol).startsWith('/orbitdb/heads/'))

/** Log every chunk read from a heads stream, then hand it on unchanged. */
const tap = (stream, chunks, side) => {
  const read = stream[Symbol.asyncIterator].bind(stream)
  Object.defineProperty(stream, Symbol.asyncIterator, {
    configurable: true,
    value: async function* () {
      // A reader busy with the previous head (OrbitDB's `onSynced` joins it,
      // checks access and verifies identities) reads the next chunk later;
      // what arrived meanwhile waits in the stream's buffer.
      if (slowReaderMs > 0) await sleep(slowReaderMs)
      for await (const chunk of { [Symbol.asyncIterator]: read }) {
        chunks.push({ side, bytes: chunk.byteLength })
        yield chunk
        if (slowReaderMs > 0) await sleep(slowReaderMs)
      }
    },
  })
  return framing ? framing.frameOrbitdbHeadsStream(stream) : stream
}

/** Tap the heads streams Carol answers and the ones she dials. */
const tapHeadsOf = (client, chunks) => {
  const { libp2p } = client
  const handle = libp2p.handle.bind(libp2p)
  const dialProtocol = libp2p.dialProtocol.bind(libp2p)
  libp2p.handle = (protocols, handler, options) =>
    handle(
      protocols,
      isHeads(protocols) ? (stream, connection) => handler(tap(stream, chunks, 'answered'), connection) : handler,
      options,
    )
  libp2p.dialProtocol = async (peer, protocols, options) => {
    const stream = await dialProtocol(peer, protocols, options)
    return isHeads(protocols) ? tap(stream, chunks, 'dialled') : stream
  }
}

const peersOf = (client) => new Set(client.libp2p.getConnections().map((c) => c.remotePeer.toString()))

const round = async (root, n) => {
  let alice
  let bob
  let carol
  try {
    alice = await createClient(join(root, `alice-${n}`))
    bob = await createClient(join(root, `bob-${n}`))
    const name = `heads-chunking-${n}`
    const openNamed = (client) =>
      client.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })
    alice.db = await openNamed(alice)
    bob.db = await openNamed(bob)
    const address = alice.db.address
    await alice.db.add({ from: 'Alice', pad: 'a'.repeat(200) })
    await bob.db.add({ from: 'Bob', pad: 'b'.repeat(200) })

    await alice.libp2p.dial(bob.libp2p.getMultiaddrs()[0])
    await waitFor(async () => (await alice.db.all()).length === 2, 60000)
    await stopClient(bob)
    bob = null
    await waitFor(() => peersOf(alice).size === 0, 10000)

    const heads = await alice.db.log.heads()
    const headSizes = []
    for (const { hash } of heads) headSizes.push((await alice.db.log.storage.get(hash)).byteLength)

    carol = await createClient(join(root, `carol-${n}`))
    const chunks = []
    const errors = []
    tapHeadsOf(carol, chunks)
    await carol.libp2p.dial(alice.libp2p.getMultiaddrs()[0])
    carol.db = await carol.orbitdb.open(address)
    carol.db.events.on('error', (error) => errors.push(error.message))
    await waitFor(async () => (await carol.db.all()).length === 2, SETTLE_MS).catch(() => {})
    const entries = (await carol.db.all()).map((e) => e.value.from).sort()

    console.log(
      JSON.stringify({
        round: n,
        framed,
        slowReaderMs,
        aliceHeads: heads.length,
        headSizes,
        chunksCarolRead: chunks,
        carolEntries: entries,
        carolErrors: errors,
        lost: 2 - entries.length,
      }),
    )
    return 2 - entries.length
  } finally {
    for (const client of [alice, bob, carol]) if (client) await stopClient(client).catch(() => {})
  }
}

const localOrbitDbDir = join(process.cwd(), 'orbitdb')
const root = await mkdtemp(join(tmpdir(), 'heads-chunking-'))
let lost = 0
try {
  for (let n = 1; n <= rounds; n++) lost += await round(root, n)
} finally {
  await rm(root, { recursive: true, force: true })
  await rm(localOrbitDbDir, { recursive: true, force: true })
}
console.log(`${framed ? 'framed' : 'unframed'}: ${lost} of ${rounds * 2} entries never reached Carol`)
process.exit(0)
