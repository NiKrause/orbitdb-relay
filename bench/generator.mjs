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
 * - `stats {}`: this process's memory and CPU.
 */
import { mkdir, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { multiaddr } from '@multiformats/multiaddr'
import { createApp, stopApp } from './lib/app.mjs'

const options = JSON.parse(process.env.BENCH_GENERATOR || '{}')
const root = options.directory
await mkdir(root, { recursive: true })
let next = 0
const online = []

const elapsed = (t0) => Date.now() - t0

async function waitFor(check, timeoutMs, intervalMs = 250) {
  const t0 = Date.now()
  while (Date.now() - t0 < timeoutMs) {
    if (await check()) return true
    await delay(intervalMs)
  }
  return false
}

async function relaySynced(http, address) {
  try {
    const res = await fetch(`${http}/pinning/databases?address=${encodeURIComponent(address)}`)
    return res.ok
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
  const tDial = Date.now()
  await app.libp2p.dial(multiaddr(relay))
  const dialMs = elapsed(tDial)
  app.db = await app.orbitdb.open(`book-${id}`, { type: 'events' })
  for (let i = 0; i < entries; i++) {
    await app.db.add({ person: id, version: i + 1, note: 'x'.repeat(Math.max(0, entryBytes - 60)) })
  }
  const tWritten = Date.now()
  const synced = await waitFor(() => relaySynced(http, app.db.address), timeoutMs, 500)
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
    let count = 0
    const ok = await waitFor(async () => (count = (await db.all()).length) >= entries, timeoutMs, 200)
    return { address, readMs: ok ? elapsed(t0) : null, entries: count }
  } finally {
    await stopApp(app)
    await rm(directory, { recursive: true, force: true })
  }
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
    await pool(count, parallel, () => oneOnline({ relay, http, entries, entryBytes, timeoutMs })),
  offline: async () => {
    const apps = online.splice(0)
    await pool(apps.length, 16, async (i) => {
      await stopApp(apps[i])
      if (!options.keepDirectories) await rm(apps[i].directory, { recursive: true, force: true })
    })
    return { stopped: apps.length }
  },
  read: async ({ addresses, relay, entries, parallel = 4, timeoutMs = 120000 }) =>
    await pool(addresses.length, parallel, (i) => oneRead({ relay, address: addresses[i], entries, timeoutMs })),
  stats: async () => ({ online: online.length, memory: process.memoryUsage(), cpu: process.cpuUsage() }),
}

process.on('message', async ({ id, command, args }) => {
  try {
    process.send({ id, result: await commands[command](args ?? {}) })
  } catch (error) {
    process.send({ id, error: error?.stack || String(error) })
  }
})
process.send({ ready: true })
