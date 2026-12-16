#!/usr/bin/env node
/**
 * Apps that open their books at the same moment, against the real relay.
 *
 *   node bench/repro-concurrent-arrivals.mjs [apps=10] [parallel|sequential] [decontact|harness]
 *
 * Starts `dist/cli.js` on 127.0.0.1, starts the apps in this process (each its
 * own libp2p, Helia and OrbitDB, bench/lib/app.mjs), each dials the relay,
 * opens a book and writes one entry. Then it reports every second for 30 s:
 * how many books the relay has synced (`GET /pinning/databases?address=`),
 * how many book topics it subscribed to, and its sync queue
 * (`/pinning/stats` → `syncQueue`).
 *
 * A book counts as synced once the relay holds its entry, not when it has
 * merely opened the book. At the end the writers go offline and fresh apps
 * read every book through the relay alone: what the relay holds, not what its
 * sync history says. Results and what they showed: bench/README.md.
 */
import { spawn } from 'node:child_process'
import { openSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { setTimeout as delay } from 'node:timers/promises'
import { multiaddr } from '@multiformats/multiaddr'
import { CID } from 'multiformats/cid'
import { createApp } from './lib/app.mjs'

const [count = 10, mode = 'parallel', stack = 'decontact'] = process.argv.slice(2)
const port = 32000 + 10 * Math.floor(Math.random() * 300)
const http = `http://127.0.0.1:${port}`
const root = await mkdtemp(join(tmpdir(), 'relay-repro-'))
const here = dirname(fileURLToPath(import.meta.url))

const relay = spawn(process.execPath, [join(here, '..', 'dist', 'cli.js')], {
  cwd: root,
  // REPRO_RELAY_LOG=<file> keeps the relay's output (with DEBUG / ENABLE_SYNC_LOGS).
  stdio: process.env.REPRO_RELAY_LOG ? ['ignore', openSync(process.env.REPRO_RELAY_LOG, 'w'), openSync(process.env.REPRO_RELAY_LOG, 'a')] : 'ignore',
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
  },
})
const apps = []
const errors = []
// Whatever happens, the relay goes with this process.
process.on('exit', () => relay.kill('SIGKILL'))
setTimeout(() => process.exit(2), 240_000).unref()
try {
  let peerId = null
  for (let i = 0; i < 300 && peerId == null; i++) {
    if (relay.exitCode != null) throw new Error(`relay exited with ${relay.exitCode} (port in use?)`)
    peerId = await fetch(`${http}/health`).then((r) => r.json()).then((h) => h.peerId).catch(() => null)
    if (peerId == null) await delay(200)
  }
  if (peerId == null) throw new Error('relay did not come up')
  const start = async (i) => {
    const app = await createApp({ directory: join(root, `app-${i}`), stack })
    if (process.env.REPRO_TRACE_GETS) {
      // Who asks for a block this app does not have?
      const get = app.ipfs.blockstore.get.bind(app.ipfs.blockstore)
      app.ipfs.blockstore.get = async function (cid, options) {
        if (!(await app.ipfs.blockstore.has(cid))) {
          const stack = new Error().stack.split('\n').slice(2, 14).map((l) => l.trim()).join(' <- ')
          console.log(`app ${i} missing ${cid}: ${stack}`)
        }
        return await get(cid, options)
      }
    }
    await app.libp2p.dial(multiaddr(`/ip4/127.0.0.1/tcp/${port + 2}/ws/p2p/${peerId}`))
    app.db = await app.orbitdb.open(`book-${i}`, { type: 'events' })
    // OrbitDB emits a failed head exchange as `error`; unhandled it ends the process.
    app.db.events.on('error', (error) => errors.push(error?.name ?? String(error)))
    await app.db.add({ person: i })
    return app
  }
  if (mode === 'sequential') for (let i = 0; i < Number(count); i++) apps.push(await start(i))
  else apps.push(...(await Promise.all(Array.from({ length: Number(count) }, (_, i) => start(i)))))
  console.log(`${count} apps, ${mode}, stack ${stack}`)
  if (process.env.REPRO_VERBOSE) {
    for (const [i, app] of apps.entries()) {
      const manifest = CID.parse(app.db.address.replace('/orbitdb/', '')).toString()
      console.log(`app ${i} peer ${app.libp2p.peerId} manifest ${manifest} identity ${app.orbitdb.identity.hash}`)
    }
  }
  for (let t = 0; t <= 30; t++) {
    let synced = 0
    for (const app of apps) {
      // Synced once the relay holds the entry, not when it merely opened the book.
      const held = await fetch(`${http}/pinning/databases?address=${encodeURIComponent(app.db.address)}`)
        .then((r) => (r.ok ? r.json() : null))
        .catch(() => null)
      // After an update event the record names the last entry and leaves the count out.
      const record = held?.databases?.[0]
      if ((record?.entryCount ?? 0) > 0 || record?.lastRecord != null) synced++
    }
    const stats = await fetch(`${http}/pinning/stats`).then((r) => r.json())
    const subscribed = apps.filter((app) => app.libp2p.services.pubsub.getSubscribers(app.db.address).length > 0).length
    const q = stats.syncQueue ?? {}
    console.log(
      `${String(t).padStart(2)} s  synced ${synced}/${count}  relay subscribed ${subscribed}/${count}  ` +
        `queue active ${q.active} waiting ${q.waiting} oldest ${q.activeTopics?.[0]?.runningMs ?? 0} ms  ` +
        `app errors ${errors.length}`,
    )
    if (synced === Number(count)) break
    await delay(1000)
  }
  // Does the relay hold the books, whatever its sync history says? The writers
  // go offline; a fresh app that reaches the relay alone reads each book.
  for (const app of apps) await app.libp2p.stop().catch(() => {})
  let readable = 0
  for (const [i, writer] of apps.entries()) {
    const reader = await createApp({ directory: join(root, `reader-${i}`), stack, discoveryTopics: [] })
    await reader.libp2p.dial(multiaddr(`/ip4/127.0.0.1/tcp/${port + 2}/ws/p2p/${peerId}`))
    try {
      // Opening needs the manifest: from the relay or not at all.
      const db = await Promise.race([
        reader.orbitdb.open(writer.db.address),
        delay(10_000).then(() => Promise.reject(new Error('manifest not found in 10 s'))),
      ])
      db.events.on('error', () => {})
      for (let t = 0; t < 40 && (await db.all()).length === 0; t++) await delay(250)
      if ((await db.all()).length > 0) readable++
    } catch {}
    await reader.libp2p.stop().catch(() => {})
  }
  console.log(`writers offline: ${readable}/${count} books readable through the relay alone (10 s to open, 10 s to read)`)
} finally {
  // The apps are not stopped one by one: OrbitDB's sync throws stream resets
  // as they go, and the process ends here anyway.
  relay.kill('SIGKILL')
  await rm(root, { recursive: true, force: true })
}
process.exit(0)
