/**
 * A load generator: many synthetic apps in one process, driven over IPC by
 * the bench runner (`run-local.mjs`, later the Aleph workflow).
 *
 * Every app is a person of its own (own peer id, own OrbitDB identity) with a
 * book: an `events` database of cards of about `entryBytes` each. Commands:
 *
 * - `online {count, relay, entries, entryBytes}`: start `count` apps, dial
 *   the relay, open the book, write `entries` entries, wait until the relay
 *   has synced it (`GET /pinning/databases?address=`). The apps stay online.
 * - `offline {}`: stop every online app (the people close the tab).
 * - `read {addresses, entries, relay}`: one fresh app per address dials the
 *   relay alone and opens the book; time until it has all entries.
 * - `follow {addresses, perApp, relay}`: one fresh app for every `perApp`
 *   addresses dials the relay alone and opens those books, as an app opens a
 *   person's own book and the books of their contacts. The apps stay online
 *   until `offline`, so the relay counts the books as followed.
 * - `stats {}`: this process's memory and CPU.
 */
import { mkdir, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { multiaddr } from '@multiformats/multiaddr'
import { createApp, stopApp, DISCOVERY_TOPIC } from './lib/app.mjs'

const options = JSON.parse(process.env.BENCH_GENERATOR || '{}')
const root = options.directory
await mkdir(root, { recursive: true })
let next = 0
const online = []
/** Connections of online apps that closed while the app stayed online. */
let disconnects = 0
/** Records on the discovery topic that reached the online apps, all apps together. */
let discoveryMessages = 0
/** OrbitDB `error` events (a failed head exchange, eg a reset stream); unhandled they end the process. */
const dbErrors = {}
const countError = (error) => {
  const name = error?.name || 'Error'
  dbErrors[name] = (dbErrors[name] ?? 0) + 1
}

const elapsed = (t0) => Date.now() - t0

async function waitFor(check, timeoutMs, intervalMs = 250) {
  const t0 = Date.now()
  while (Date.now() - t0 < timeoutMs) {
    if (await check()) return true
    await delay(intervalMs)
  }
  return false
}

/**
 * Whether the relay holds the book's entries, not only a record that it
 * opened the book (the record exists from the open on). After an update event
 * the record names the last entry and leaves the count out.
 */
/** Whether the relay holds this entry of the book (`POST /pinning/has-entry`). */
async function relayHasEntry(http, address, hash) {
  try {
    const res = await fetch(`${http}/pinning/has-entry`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ dbAddress: address, entryHash: hash }),
    })
    return res.ok && (await res.json())?.hasEntry === true
  } catch {
    return false
  }
}

async function relaySynced(http, address) {
  try {
    const res = await fetch(`${http}/pinning/databases?address=${encodeURIComponent(address)}`)
    if (!res.ok) return false
    const record = (await res.json())?.databases?.[0]
    return (record?.entryCount ?? 0) > 0 || record?.lastRecord != null
  } catch {
    return false
  }
}

async function oneOnline({ relay, http, entries, entryBytes, timeoutMs }) {
  const id = `${options.name}-${next++}`
  const directory = join(root, id)
  const t0 = Date.now()
  const app = await createApp({ directory, stack: options.stack, discoveryIntervalMs: options.discoveryIntervalMs ?? 5000 })
  app.directory = directory
  app.libp2p.services.pubsub.addEventListener('message', (event) => {
    if (event.detail?.topic === DISCOVERY_TOPIC && !app.stopping) discoveryMessages++
  })
  app.libp2p.addEventListener('connection:close', () => {
    if (!app.stopping) disconnects++
  })
  const tDial = Date.now()
  await app.libp2p.dial(multiaddr(relay))
  const dialMs = elapsed(tDial)
  app.db = await app.orbitdb.open(`book-${id}`, { type: 'events' })
  app.db.events.on('error', countError)
  const hashes = []
  for (let i = 0; i < entries; i++) {
    hashes.push(await app.db.add({ person: id, version: i + 1, note: 'x'.repeat(Math.max(0, entryBytes - 60)) }))
  }
  const tWritten = Date.now()
  // Synced once the relay holds the book and its first and last entry: the
  // relay walks the log from the head back, so the first entry comes last.
  // An app that leaves before that takes the rest of its book with it.
  const first = hashes[0]
  const last = hashes.at(-1)
  const synced = await waitFor(
    async () =>
      (await relaySynced(http, app.db.address)) &&
      (entries < 2 || ((await relayHasEntry(http, app.db.address, last)) && (await relayHasEntry(http, app.db.address, first)))),
    timeoutMs,
    500,
  )
  online.push(app)
  return { address: app.db.address, dialMs, syncMs: synced ? elapsed(tWritten) : null, totalMs: elapsed(t0) }
}

async function oneRead({ relay, address, entries, timeoutMs }) {
  const directory = join(root, `reader-${next++}`)
  const app = await createApp({ directory, stack: options.stack, discoveryTopics: [] })
  try {
    const t0 = Date.now()
    await app.libp2p.dial(multiaddr(relay))
    const db = await app.orbitdb.open(address)
    db.events.on('error', countError)
    let count = 0
    const ok = await waitFor(async () => (count = (await db.all()).length) >= entries, timeoutMs, 200)
    return { address, readMs: ok ? elapsed(t0) : null, entries: count }
  } finally {
    await stopApp(app)
    await rm(directory, { recursive: true, force: true })
  }
}

async function oneFollower({ relay, addresses, timeoutMs }) {
  const directory = join(root, `follower-${next++}`)
  const app = await createApp({ directory, stack: options.stack, discoveryTopics: [] })
  app.directory = directory
  app.libp2p.addEventListener('connection:close', () => {
    if (!app.stopping) disconnects++
  })
  online.push(app)
  const t0 = Date.now()
  await app.libp2p.dial(multiaddr(relay))
  let opened = 0
  // Opening reads the manifest from the relay (bitswap) and subscribes to
  // the book's topic: from then on the relay counts the book as followed.
  await Promise.all(
    addresses.map(async (address) => {
      const db = await Promise.race([app.orbitdb.open(address), delay(timeoutMs).then(() => null)])
      if (db == null) return
      db.events.on('error', countError)
      opened++
    }),
  )
  return { opened, openMs: elapsed(t0) }
}

/** Runs `task(i)` for i < count, at most `parallel` at a time. */
async function pool(count, parallel, task) {
  const results = new Array(count)
  let i = 0
  const worker = async () => {
    while (i < count) {
      const mine = i++
      try {
        results[mine] = await task(mine)
      } catch (error) {
        results[mine] = { error: String(error?.message || error) }
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(parallel, count) }, worker))
  return results
}

const commands = {
  online: async ({ count, relay, http, entries = 1, entryBytes = 1024, parallel = 8, timeoutMs = 120000 }) =>
    await pool(count, parallel, () =>
      // Dialling, opening and writing have no deadline of their own.
      Promise.race([
        oneOnline({ relay, http, entries, entryBytes, timeoutMs }),
        delay(timeoutMs + 30000).then(() => ({ error: `app not online after ${timeoutMs + 30000} ms` })),
      ]),
    ),
  offline: async () => {
    const apps = online.splice(0)
    for (const app of apps) app.stopping = true
    await pool(apps.length, 16, async (i) => {
      await stopApp(apps[i])
      if (!options.keepDirectories) await rm(apps[i].directory, { recursive: true, force: true })
    })
    return { stopped: apps.length }
  },
  follow: async ({ addresses, perApp = 25, relay, parallel = 8, timeoutMs = 120000 }) => {
    const chunks = []
    for (let i = 0; i < addresses.length; i += perApp) chunks.push(addresses.slice(i, i + perApp))
    return await pool(chunks.length, parallel, (i) => oneFollower({ relay, addresses: chunks[i], timeoutMs }))
  },
  read: async ({ addresses, relay, entries, parallel = 4, timeoutMs = 120000 }) =>
    await pool(addresses.length, parallel, (i) => oneRead({ relay, address: addresses[i], entries, timeoutMs })),
  stats: async () => ({
    online: online.length,
    connectedToRelay: online.filter((app) => app.libp2p.getConnections().length > 0).length,
    disconnects,
    dbErrors,
    discoveryMessages,
    memory: process.memoryUsage(),
    cpu: process.cpuUsage(),
  }),
}

process.on('message', async ({ id, command, args }) => {
  try {
    process.send({ id, result: await commands[command](args ?? {}) })
  } catch (error) {
    process.send({ id, error: error?.stack || String(error) })
  }
})
process.send({ ready: true })
