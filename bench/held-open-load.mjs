#!/usr/bin/env node
/**
 * Closing databases nobody follows, under load (deContact #281, way 1):
 * the real relay (`dist/cli.js`) with `RELAY_HELD_OPEN_QUIET_MS` set, and
 * about 1,000 books from synthetic apps (bench/lib/app.mjs) in this process.
 *
 *   node bench/held-open-load.mjs [--books 1000] [--per-app 25] [--quiet-ms 5000] [--rounds 3]
 *
 * The steps, each measured:
 *
 *   1. load       every app opens its books, writes one entry into each, and
 *                 connects; the relay holds every book open
 *   2. open       everybody connected: the relay's memory, open files and
 *                 subscriptions, and that nothing is closed while followed
 *   3. change     Bob is offline; Alice writes into Bob's book
 *   4. closed     everybody offline: how long until every book is closed, and
 *                 the relay's memory, open files and subscriptions then
 *   5. back       Bob, who wrote into his book while offline, comes back and
 *                 writes nothing more: he gets Alice's change, and the relay
 *                 gets his entry by the heads exchange
 *   6. return     every app comes back at once: how long until the relay holds
 *                 all 1,000 closed books open again
 *   7. churn      every app, in rounds: leaves, writes into each of its books
 *                 while offline, comes back at a random moment around the
 *                 quiet time (so books are being closed as apps arrive), may
 *                 write while connected, stays a little, leaves. At the end
 *                 every app connects and stays, and every entry written is
 *                 asked of the relay (`POST /pinning/has-entry`) until all
 *                 are there or none has come for 120 s.
 *
 * The relay's memory and open files come from /proc/<pid>; its own counts
 * from `GET /pinning/stats` (`heldOpen`). The relay runs with the limits per
 * client IP raised, since every app comes from 127.0.0.1.
 */
import { spawn } from 'node:child_process'
import { openSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { setTimeout as delay } from 'node:timers/promises'
import { multiaddr } from '@multiformats/multiaddr'
import { IPFSAccessController } from '@orbitdb/core'
import { createApp, stopApp } from './lib/app.mjs'

const { values: options } = parseArgs({
  options: {
    books: { type: 'string', default: '1000' },
    'per-app': { type: 'string', default: '25' },
    'quiet-ms': { type: 'string', default: '5000' },
    rounds: { type: 'string', default: '3' },
    out: { type: 'string', default: '' },
  },
})
const BOOKS = Number(options.books)
const PER_APP = Number(options['per-app'])
const QUIET_MS = Number(options['quiet-ms'])
const ROUNDS = Number(options.rounds)

const port = 33000 + 10 * Math.floor(Math.random() * 300)
const http = `http://127.0.0.1:${port}`
const root = await mkdtemp(join(tmpdir(), 'held-open-load-'))
const here = dirname(fileURLToPath(import.meta.url))
const results = { books: BOOKS, perApp: PER_APP, quietMs: QUIET_MS, rounds: ROUNDS, steps: {} }
const startedAt = Date.now()
const log = (...args) => console.log(`[${((Date.now() - startedAt) / 1000).toFixed(1).padStart(7)} s]`, ...args)

const relay = spawn(process.execPath, [join(here, '..', 'dist', 'cli.js')], {
  cwd: root,
  stdio: process.env.LOAD_RELAY_LOG
    ? ['ignore', openSync(process.env.LOAD_RELAY_LOG, 'w'), openSync(process.env.LOAD_RELAY_LOG, 'a')]
    : 'ignore',
  env: {
    ...process.env,
    DATASTORE_PATH: join(root, 'relay'),
    METRICS_PORT: String(port),
    RELAY_TCP_PORT: String(port + 1),
    RELAY_WS_PORT: String(port + 2),
    RELAY_LISTEN_IPV4: '127.0.0.1',
    RELAY_DISABLE_IPV6: 'true',
    RELAY_DISABLE_BOOTSTRAP: 'true',
    RELAY_DISABLE_WEBRTC: 'true',
    RELAY_DISABLE_QUIC: 'true',
    disableAutoTLS: '1',
    RELAY_WS_MAX_OPEN_PER_IP: '100000',
    RELAY_WS_NEW_PER_SECOND_PER_IP: '100000',
    RELAY_HTTP_REQUESTS_PER_10S_PER_IP: '1000000',
    RELAY_HTTP_MAX_OPEN_PER_IP: '1000',
    RELAY_HELD_OPEN_QUIET_MS: String(QUIET_MS),
  },
})
process.on('exit', () => relay.kill('SIGKILL'))

const json = async (path, init) => await fetch(`${http}${path}`, init).then((r) => r.json())
const stats = async () => (await json('/pinning/stats')).heldOpen
/** The relay process as the system sees it. */
const usage = () => {
  const status = readFileSync(`/proc/${relay.pid}/status`, 'utf8')
  const rssKb = Number(/VmRSS:\s+(\d+)/.exec(status)?.[1] ?? 0)
  return { rssMb: Math.round(rssKb / 1024), openFiles: readdirSync(`/proc/${relay.pid}/fd`).length }
}
/** The relay's V8 heap in use, from its own `/metrics` (loopback may read it). */
const heapMb = async () => {
  const text = await fetch(`${http}/metrics`).then((r) => r.text()).catch(() => '')
  const value = Number(/^nodejs_heap_size_used_bytes\s+([0-9.e+]+)/m.exec(text)?.[1] ?? NaN)
  return Number.isFinite(value) ? Math.round(value / 1e6) : null
}
const snapshot = async () => ({ ...usage(), heapMb: await heapMb(), ...(await stats()) })
const waitFor = async (predicate, timeoutMs, label, intervalMs = 500) => {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await predicate()) return
    await delay(intervalMs)
  }
  throw new Error(`timed out after ${timeoutMs} ms: ${label}`)
}
const hasEntry = async (address, hash) =>
  (
    await json('/pinning/has-entry', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ dbAddress: address, entryHash: hash }),
    })
  ).hasEntry === true

const apps = []
const openBook = async (app, name) => {
  const db = await app.orbitdb.open(name, { type: 'events', AccessController: IPFSAccessController({ write: ['*'] }) })
  db.events.on('error', () => {})
  return db
}
let relayAddr
const connect = async (app) => await app.libp2p.dial(multiaddr(relayAddr))
const leave = async (app) => {
  await app.libp2p.hangUp(multiaddr(`/p2p/${relayAddr.split('/p2p/')[1]}`)).catch(() => {})
}

try {
  let peerId = null
  for (let i = 0; i < 300 && peerId == null; i++) {
    if (relay.exitCode != null) throw new Error(`relay exited with ${relay.exitCode}`)
    peerId = await json('/health').then((h) => h.peerId).catch(() => null)
    if (peerId == null) await delay(200)
  }
  if (peerId == null) throw new Error('relay did not come up')
  relayAddr = `/ip4/127.0.0.1/tcp/${port + 2}/ws/p2p/${peerId}`
  log(`relay ${peerId}, ${BOOKS} books from ${Math.ceil(BOOKS / PER_APP)} apps, quiet time ${QUIET_MS} ms`)
  results.steps.idle = usage()

  // 1. load. Bob is app 0; his first book is "Bob's book".
  let t = Date.now()
  let made = 0
  for (let index = 0; made < BOOKS; index++) {
    const app = await createApp({ directory: join(root, `app-${index}`), discoveryTopics: [] })
    app.books = []
    for (let count = 0; count < PER_APP && made < BOOKS; count++, made++) {
      const db = await openBook(app, `book-${made}`)
      db.written = [(await db.add({ book: made, n: 0 }))]
      app.books.push(db)
    }
    apps.push(app)
    await connect(app)
    await waitFor(async () => (await stats()).open >= made, 180_000, `relay holds ${made} books`)
    if (apps.length % 8 === 0) log(`load: ${made} books held open`)
  }
  const bob = apps[0]
  const book = bob.books[0]
  results.steps.load = { seconds: (Date.now() - t) / 1000 }
  log(`load: ${made} books held open in ${results.steps.load.seconds} s`)

  // 2. open
  await delay(QUIET_MS * 2)
  results.steps.open = await snapshot()
  log('open, everybody connected:', results.steps.open)
  if (results.steps.open.open !== BOOKS) throw new Error('a followed book was closed')

  // 3. change: Alice, through the relay alone, writes into Bob's book.
  const alice = await createApp({ directory: join(root, 'alice'), discoveryTopics: [] })
  await connect(alice)
  alice.db = await alice.orbitdb.open(book.address)
  alice.db.events.on('error', () => {})
  await waitFor(async () => (await alice.db.all()).length === 1, 60_000, 'Alice has Bob’s book')
  await leave(bob)
  const change = await alice.db.add({ from: 'Alice', card: 2 })
  await waitFor(async () => await hasEntry(book.address, change), 60_000, 'relay has Alice’s change')
  log('change: Alice wrote into Bob’s book; the relay has it')

  // 4. closed
  t = Date.now()
  await leave(alice)
  for (const app of apps) await leave(app)
  await waitFor(async () => (await stats()).open === 0, 300_000, 'every book closed', 250)
  results.steps.closed = { secondsAfterLastLeft: (Date.now() - t) / 1000, ...(await snapshot()) }
  log('closed, nobody connected:', results.steps.closed)
  if (!(await hasEntry(book.address, change))) throw new Error('Alice’s change is not on the relay’s disk')

  // 5. back: Bob wrote while offline and writes nothing more.
  const offline = await book.add({ from: 'Bob', written: 'while offline' })
  book.written.push(offline)
  t = Date.now()
  await connect(bob)
  await waitFor(
    async () => (await book.all()).some((entry) => entry.hash === change),
    120_000,
    'Bob has Alice’s change',
    100,
  )
  const bobGotChangeMs = Date.now() - t
  await waitFor(async () => await hasEntry(book.address, offline), 120_000, 'relay has Bob’s offline entry', 100)
  results.steps.back = {
    bobGotChangeMs,
    relayGotBobsEntryMs: Date.now() - t,
    ...(await snapshot()),
  }
  log('back: Bob has Alice’s change, the relay has Bob’s entry:', results.steps.back)
  await waitFor(async () => (await stats()).open >= PER_APP, 120_000, 'Bob’s books open again', 100)
  results.steps.back.bobsBooksOpenAgainMs = Date.now() - t
  await leave(bob)
  await waitFor(async () => (await stats()).open === 0, 120_000, 'closed again', 250)

  // 6. return: everybody at once.
  t = Date.now()
  await Promise.all(apps.map((app) => connect(app)))
  let lastLog = 0
  await waitFor(
    async () => {
      const open = (await stats()).open
      if (Date.now() - lastLog > 30_000) {
        lastLog = Date.now()
        log(`return: ${open} books open again`)
      }
      return open === BOOKS
    },
    1_800_000,
    'every book open again',
    1000,
  )
  results.steps.return = { seconds: (Date.now() - t) / 1000, ...(await snapshot()) }
  log('return, every book open again:', results.steps.return)

  // 7. churn
  t = Date.now()
  const before = await stats()
  const roundsOf = async (app) => {
    for (let round = 0; round < ROUNDS; round++) {
      await leave(app)
      for (const db of app.books) db.written.push(await db.add({ round, offline: true }))
      // Around the quiet time: some arrive before their books are closed,
      // some while they are being closed, some after.
      await delay(QUIET_MS * (0.6 + Math.random() * 0.8))
      await connect(app)
      if (Math.random() < 0.5) {
        for (const db of app.books.slice(0, 3)) db.written.push(await db.add({ round, online: true }))
      }
      await delay(500 + Math.random() * 1500)
    }
    // At the end every app connects once more and stays, so that whatever
    // the relay still needs comes with the heads exchange.
    await connect(app)
  }
  await Promise.all(apps.map((app) => roundsOf(app)))
  const writtenTotal = apps.reduce((sum, app) => sum + app.books.reduce((n, db) => n + db.written.length, 0), 0)
  log(`churn: ${ROUNDS} rounds done, ${writtenTotal} entries written in all; checking the relay`)
  const doneAt = Date.now()
  // Asked once per entry until it is there; an entry the relay has stays had.
  let missing = apps.flatMap((app) => app.books.flatMap((db) => db.written.map((hash) => ({ address: db.address, hash }))))
  let progressAt = Date.now()
  while (missing.length > 0 && Date.now() - progressAt < 120_000) {
    const still = []
    for (const entry of missing) if (!(await hasEntry(entry.address, entry.hash))) still.push(entry)
    if (still.length < missing.length) progressAt = Date.now()
    missing = still
    if (missing.length === 0) break
    log(`churn: ${missing.length} entries not on the relay yet`)
    await delay(5000)
  }
  const after = await stats()
  results.steps.churn = {
    seconds: (Date.now() - t) / 1000,
    secondsToAllEntriesAfterLastRound: missing.length === 0 ? (Date.now() - doneAt) / 1000 : null,
    entriesWritten: writtenTotal,
    entriesMissing: missing.length,
    closes: after.closedQuiet - before.closedQuiet,
    reopens: after.reopened - before.reopened,
    ...(await snapshot()),
  }
  log('churn:', results.steps.churn)
  if (missing.length > 0) log('missing (first 10):', missing.slice(0, 10))
} catch (error) {
  results.error = error?.message || String(error)
  console.error(error)
  process.exitCode = 1
} finally {
  results.seconds = (Date.now() - startedAt) / 1000
  console.log(JSON.stringify(results, null, 2))
  if (options.out) writeFileSync(options.out, JSON.stringify(results, null, 2))
  await Promise.all(apps.map((app) => stopApp(app)))
  relay.kill('SIGTERM')
  await delay(1000)
  await rm(root, { recursive: true, force: true }).catch(() => {})
  process.exit()
}
