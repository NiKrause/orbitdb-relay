#!/usr/bin/env node
/**
 * The local stage of the relay benchmark (NiKrause/orbitdb-relay#117).
 *
 * Starts the real relay (`dist/cli.js`) pinned to `--cores` CPUs with
 * `taskset`, starts `--generators` load generators on the other CPUs, runs a
 * scenario step by step and writes every sample and every step to JSONL.
 *
 *   node bench/run-local.mjs --scenario connections --cores 1 --steps 25,50,100,200
 *   node bench/run-local.mjs --scenario books --cores 1 --steps 100,500,1000 --entries 20
 *
 * `--app-stack decontact` (the default) gives the synthetic apps deContact's
 * Helia, bitswap alone; `--app-stack harness` adds withHTTP as the tests of
 * this repository do (bench/lib/app.mjs).
 *
 * Scenarios:
 *   connections  S1: apps that stay online, one book of one entry each.
 *                A step is the number of apps online; it holds `--hold` s.
 *   books        S2: apps that write a book of `--entries` entries through the
 *                relay and go offline. A step is the number of books the relay
 *                holds. Each step reads `--read-sample` books with fresh apps;
 *                after the last step the relay restarts and is read again.
 */
import { spawn, fork, execFileSync } from 'node:child_process'
import { mkdir, mkdtemp, rm, appendFile } from 'node:fs/promises'
import { availableParallelism, cpus as cpuList, totalmem, tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { setTimeout as delay } from 'node:timers/promises'
import { sampleRelay, startCollector } from './lib/collector.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const { values: args } = parseArgs({
  options: {
    scenario: { type: 'string', default: 'connections' },
    'app-stack': { type: 'string', default: 'decontact' },
    cores: { type: 'string', default: '1' },
    'memory-mib': { type: 'string', default: '2048' },
    steps: { type: 'string', default: '25,50,100' },
    generators: { type: 'string', default: '' },
    entries: { type: 'string', default: '1' },
    'entry-bytes': { type: 'string', default: '1024' },
    hold: { type: 'string', default: '60' },
    'read-sample': { type: 'string', default: '5' },
    'quiet-ms': { type: 'string', default: '' },
    'follow-per-app': { type: 'string', default: '25' },
    'return-timeout': { type: 'string', default: '3600' },
    parallel: { type: 'string', default: '8' },
    port: { type: 'string', default: '31090' },
    out: { type: 'string', default: join(here, 'results') },
  },
})

const cores = Number(args.cores)
const cpus = availableParallelism()
if (cores >= cpus) throw new Error(`--cores ${cores} leaves no CPU for the generators (${cpus} here)`)
const relayCpus = `0-${cores - 1}`
const generatorCpus = `${cores}-${cpus - 1}`
const generatorCount = Number(args.generators || cpus - cores)
const steps = args.steps.split(',').map(Number)
const entries = Number(args.entries)
const entryBytes = Number(args['entry-bytes'])
const quietMs = Number(args['quiet-ms'] || 0)
const port = Number(args.port)
const http = `http://127.0.0.1:${port}`
const relayWs = (peerId) => `/ip4/127.0.0.1/tcp/${port + 2}/ws/p2p/${peerId}`

const runId = `${new Date().toISOString().replace(/[:.]/g, '-')}-${args.scenario}-${cores}cpu-${args['app-stack']}`
await mkdir(args.out, { recursive: true })
const outFile = join(args.out, `${runId}.jsonl`)
const record = async (kind, data) => await appendFile(outFile, JSON.stringify({ kind, ...data }) + '\n')
const root = await mkdtemp(join(tmpdir(), 'relay-bench-'))

// ---------------------------------------------------------------- the relay

let relay = null
async function startRelay() {
  const env = {
    ...process.env,
    DATASTORE_PATH: join(root, 'relay'),
    RELAY_TCP_PORT: String(port + 1),
    RELAY_WS_PORT: String(port + 2),
    RELAY_WEBRTC_PORT: String(port + 3),
    RELAY_QUIC_PORT: String(port + 4),
    METRICS_PORT: String(port),
    RELAY_LISTEN_IPV4: '127.0.0.1',
    RELAY_DISABLE_IPV6: 'true',
    RELAY_DISABLE_BOOTSTRAP: 'true',
    RELAY_DISABLE_WEBRTC: 'true',
    RELAY_DISABLE_QUIC: 'true',
    disableAutoTLS: '1',
    // Every synthetic app comes from 127.0.0.1: the limits per client IP
    // would measure themselves. The limits for all clients stay.
    RELAY_WS_MAX_OPEN_PER_IP: '100000',
    RELAY_WS_NEW_PER_SECOND_PER_IP: '100000',
    RELAY_INBOUND_CONNECTION_THRESHOLD: '100000',
    RELAY_MAX_CONNECTIONS: process.env.RELAY_MAX_CONNECTIONS || '1024',
  }
  // Closing databases nobody connected follows (0.12.2): off unless --quiet-ms.
  if (args['quiet-ms']) env.RELAY_HELD_OPEN_QUIET_MS = args['quiet-ms']
  const heapMiB = Math.floor(Number(args['memory-mib']) * 0.75)
  const child = spawn(
    'taskset',
    ['-c', relayCpus, process.execPath, `--max-old-space-size=${heapMiB}`, join(here, '..', 'dist', 'cli.js')],
    { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] },
  )
  const logFile = join(args.out, `${runId}.relay.log`)
  child.stdout.on('data', (d) => appendFile(logFile, d).catch(() => {}))
  child.stderr.on('data', (d) => appendFile(logFile, d).catch(() => {}))
  child.on('exit', (code, signal) => appendFile(logFile, `[bench] relay ${child.pid} exited: code ${code}, signal ${signal}\n`).catch(() => {}))
  const t0 = Date.now()
  let health = null
  while (Date.now() - t0 < 60000) {
    health = await fetch(`${http}/health`).then((r) => r.json()).catch(() => null)
    if (health?.peerId) break
    if (child.exitCode != null) throw new Error(`relay exited with ${child.exitCode}, see ${logFile}`)
    await delay(200)
  }
  if (!health?.peerId) throw new Error('relay did not come up within 60 s')
  relay = { child, pid: child.pid, peerId: health.peerId, startMs: Date.now() - t0 }
  return relay
}

async function stopRelay() {
  // This relay's child, not whichever `relay` is current once the timer fires:
  // a restart would otherwise kill the new relay 30 s after stopping the old.
  const child = relay?.child
  if (!child || child.exitCode != null || child.signalCode != null) return
  const exited = new Promise((resolve) => child.once('exit', resolve))
  child.kill('SIGTERM')
  const timeout = new AbortController()
  await Promise.race([exited, delay(30000, null, { signal: timeout.signal }).then(() => child.kill('SIGKILL'), () => {})])
  timeout.abort()
  await exited
}

// ----------------------------------------------------------- the generators

async function startGenerator(index) {
  const child = fork(join(here, 'generator.mjs'), [], {
    env: {
      ...process.env,
      BENCH_GENERATOR: JSON.stringify({ name: `g${index}`, directory: join(root, `g${index}`), stack: args['app-stack'] }),
    },
    stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    execPath: 'taskset',
    execArgv: ['-c', generatorCpus, process.execPath],
  })
  const pending = new Map()
  let nextId = 0
  await new Promise((resolve, reject) => {
    child.once('exit', (code) => reject(new Error(`generator ${index} exited with ${code}`)))
    child.on('message', (message) => {
      if (message.ready) return resolve()
      const call = pending.get(message.id)
      pending.delete(message.id)
      if (message.error) call?.reject(new Error(message.error))
      else call?.resolve(message.result)
    })
  })
  const call = (command, a) =>
    new Promise((resolve, reject) => {
      const id = nextId++
      pending.set(id, { resolve, reject })
      child.send({ id, command, args: a })
    })
  return { call, kill: () => child.kill('SIGKILL') }
}

/** Splits `count` over the generators and runs `command` on each. */
async function spread(generators, count, command, a) {
  const shares = generators.map((_, i) => Math.floor(count / generators.length) + (i < count % generators.length ? 1 : 0))
  const results = await Promise.all(generators.map((g, i) => (shares[i] > 0 ? g.call(command, { ...a, count: shares[i] }) : [])))
  return results.flat()
}

// ------------------------------------------------------------------ figures

const percentile = (values, p) => {
  const sorted = values.filter((v) => v != null).sort((a, b) => a - b)
  if (sorted.length === 0) return null
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]
}
const median = (values) => percentile(values, 50)
const round = (v, digits = 1) => (v == null || Number.isNaN(v) ? null : Number(v.toFixed(digits)))

// ---------------------------------------------------------------- scenarios

const samples = []
async function holdAndMeasure(seconds) {
  const from = Date.now()
  await delay(seconds * 1000)
  const window = samples.filter((s) => s.t >= from && s.cpuPercent != null)
  const last = samples.at(-1)
  return {
    cpuPercentMedian: round(median(window.map((s) => s.cpuPercent))),
    cpuPercentP95: round(percentile(window.map((s) => s.cpuPercent), 95)),
    rssMiB: round(last?.rssMiB),
    hwmMiB: round(last?.hwmMiB),
    connections: last?.connections,
    openDatabases: last?.openDatabases,
    syncedDatabases: last?.syncedDatabases,
    failedSyncs: last?.failedSyncs,
    diskMiB: round(datastoreMiB(), 1),
    fds: last?.fds,
    heldOpen: last?.heldOpen,
    closedNow: last?.closedNow,
    reopened: last?.reopened,
  }
}

/** The relay's datastore on disk (`du`): the storage tracker reports late or not at all. */
function datastoreMiB() {
  try {
    return Number(execFileSync('du', ['-sk', join(root, 'relay')], { encoding: 'utf8' }).split('\t')[0]) / 1024
  } catch {
    return null
  }
}

/**
 * Followers come back for `addresses`, all at once, `--follow-per-app` books
 * to an app. How long until the relay holds every one of them open.
 */
async function returnOf(generators, addresses, label) {
  const perApp = Number(args['follow-per-app'])
  const heldOpenNow = async () => (await fetch(`${http}/pinning/stats`).then((r) => r.json()).catch(() => null))?.pins?.heldOpen ?? 0
  // every book of the run is among `addresses`: the target is all of them open
  const before = await heldOpenNow()
  const target = addresses.length
  const t0 = Date.now()
  const shares = generators.map((_, i) => addresses.filter((_, j) => j % generators.length === i))
  const following = Promise.all(generators.map((g, i) => g.call('follow', { addresses: shares[i], perApp, relay: relayWs(relay.peerId) }))).then((r) => r.flat())
  const reached = {}
  let open = before
  let lastChange = Date.now()
  while (Date.now() - t0 < Number(args['return-timeout']) * 1000) {
    const now = await heldOpenNow()
    if (now !== open) lastChange = Date.now()
    open = now
    // nothing opened for two minutes: what is left does not open
    if (Date.now() - lastChange > 120000) break
    for (const share of [0.5, 0.9, 1]) {
      if (reached[share] == null && open >= Math.ceil(share * target)) reached[share] = Date.now() - t0
    }
    if (open >= target) break
    await delay(500)
  }
  const followers = await following
  const measured = await holdAndMeasure(10)
  const step = {
    step: label,
    books: addresses.length,
    followers: followers.length,
    opened: followers.reduce((sum, f) => sum + (f.opened ?? 0), 0),
    followerErrors: followers.filter((f) => f.error).length,
    openMsP50: median(followers.map((f) => f.openMs)),
    openMsMax: percentile(followers.map((f) => f.openMs), 100),
    heldOpenBefore: before,
    heldOpenAfter: open,
    allOpenMs: reached[1] ?? null,
    halfOpenMs: reached[0.5] ?? null,
    ninetyOpenMs: reached[0.9] ?? null,
    ...measured,
  }
  await Promise.all(generators.map((g) => g.call('offline')))
  return step
}

function writeFigures(results) {
  const failed = results.filter((r) => r.error || r.syncMs == null)
  return {
    apps: results.length,
    failed: failed.length,
    firstError: failed.find((r) => r.error)?.error?.slice(0, 200) ?? null,
    dialMsP50: median(results.map((r) => r.dialMs)),
    dialMsP95: percentile(results.map((r) => r.dialMs), 95),
    syncMsP50: median(results.map((r) => r.syncMs)),
    syncMsP95: percentile(results.map((r) => r.syncMs), 95),
    syncMsP99: percentile(results.map((r) => r.syncMs), 99),
  }
}

async function readCheck(generators, addresses) {
  if (addresses.length === 0) return null
  const sample = Array.from({ length: Math.min(Number(args['read-sample']), addresses.length) }, () =>
    addresses[Math.floor(Math.random() * addresses.length)],
  )
  const results = await generators[0].call('read', { addresses: sample, relay: relayWs(relay.peerId), entries })
  return {
    reads: results.length,
    complete: results.filter((r) => r.readMs != null).length,
    readMsP50: median(results.map((r) => r.readMs)),
    readMsMax: percentile(results.map((r) => r.readMs), 100),
  }
}

async function connections(generators) {
  let online = 0
  for (const target of steps) {
    const t0 = Date.now()
    const results = await spread(generators, target - online, 'online', {
      relay: relayWs(relay.peerId), http, entries, entryBytes, parallel: Number(args.parallel), timeoutMs: 30000,
    })
    online = target
    const before = await Promise.all(generators.map((g) => g.call('stats')))
    const holdStarted = Date.now()
    const measured = await holdAndMeasure(Number(args.hold))
    const apps = await Promise.all(generators.map((g) => g.call('stats')))
    const sum = (list, key) => list.reduce((total, a) => total + (a[key] ?? 0), 0)
    const appsOnline = sum(apps, 'online')
    // discovery records one app received per second during the hold
    const discoveryPerAppPerSecond =
      appsOnline > 0 ? (sum(apps, 'discoveryMessages') - sum(before, 'discoveryMessages')) / appsOnline / ((Date.now() - holdStarted) / 1000) : null
    const step = {
      step: target,
      rampMs: Date.now() - t0,
      ...writeFigures(results),
      ...measured,
      appsConnected: apps.reduce((sum, a) => sum + a.connectedToRelay, 0),
      appDisconnects: apps.reduce((sum, a) => sum + a.disconnects, 0),
      appDbErrors: apps.reduce((sum, a) => sum + Object.values(a.dbErrors).reduce((x, y) => x + y, 0), 0),
      generatorRssMiB: round(apps.reduce((total, a) => total + a.memory.rss, 0) / 2 ** 20),
      discoveryPerAppPerSecond: round(discoveryPerAppPerSecond, 2),
    }
    await record('step', step)
    console.log(JSON.stringify(step))
  }
  await Promise.all(generators.map((g) => g.call('offline')))
}

async function books(generators) {
  let held = 0
  const addresses = []
  for (const target of steps) {
    const t0 = Date.now()
    const results = []
    const batch = Math.max(generators.length * Number(args.parallel), 1) * 4
    while (held < target) {
      const count = Math.min(batch, target - held)
      // A writer stays until the relay has its whole book, however long the
      // sync queue is: one that left early would leave the relay half a book.
      const written = await spread(generators, count, 'online', {
        relay: relayWs(relay.peerId), http, entries, entryBytes, parallel: Number(args.parallel), timeoutMs: 300000,
      })
      await Promise.all(generators.map((g) => g.call('offline')))
      results.push(...written)
      addresses.push(...written.filter((r) => r.address).map((r) => r.address))
      held += count
    }
    const step = {
      step: target,
      rampMs: Date.now() - t0,
      ...writeFigures(results),
      // with closing on, long enough for the books of the writers who left to close
      ...(await holdAndMeasure(quietMs ? Math.max(Number(args.hold), quietMs / 1000 + 20) : Math.min(Number(args.hold), 20))),
      ...(await readCheck(generators, addresses)),
    }
    await record('step', step)
    console.log(JSON.stringify(step))
  }
  const log = async (step) => {
    await record('step', step)
    console.log(JSON.stringify(step))
  }
  // With closing on, every book is closed by now: everybody comes back.
  if (quietMs) {
    await log(await returnOf(generators, addresses, 'return'))
    await log({ step: 'closed-again', ...(await holdAndMeasure(quietMs / 1000 + 20)) })
  }
  // A restart with everything on disk, then everybody comes back.
  await stopRelay()
  await startRelay()
  await log({ step: 'restart', startMs: relay.startMs, ...(await holdAndMeasure(20)) })
  await log(await returnOf(generators, addresses, 'return-after-restart'))
  await log({ step: 'read-after-restart', ...(await readCheck(generators, addresses)) })
}

// ---------------------------------------------------------------------- run

let collector = null
let generators = []
try {
  await startRelay()
  await record('run', {
    runId, scenario: args.scenario, appStack: args['app-stack'], cores, memoryMiB: Number(args['memory-mib']), steps, entries, entryBytes, quietMs, followPerApp: Number(args['follow-per-app']),
    generators: generatorCount, cpus, relayPeerId: relay.peerId, relayStartMs: relay.startMs, node: process.version,
    cpuModel: cpuList()[0]?.model ?? null, cpuMHz: cpuList()[0]?.speed || null, machineMemoryMiB: Math.round(totalmem() / 2 ** 20),
  })
  console.log(`run ${runId}: relay ${relay.peerId} on CPUs ${relayCpus}, ${generatorCount} generators on ${generatorCpus}`)
  const target = { get pid() { return relay.pid }, http }
  collector = startCollector(target, {
    intervalMs: 2000,
    onSample: (s) => {
      samples.push(s)
      record('sample', s).catch(() => {})
    },
  })
  generators = await Promise.all(Array.from({ length: generatorCount }, (_, i) => startGenerator(i)))
  if (args.scenario === 'connections') await connections(generators)
  else if (args.scenario === 'books') await books(generators)
  else throw new Error(`unknown scenario ${args.scenario}`)
  console.log(`written ${outFile}`)
} finally {
  await collector?.stop()
  for (const g of generators) g.kill()
  await stopRelay()
  await rm(root, { recursive: true, force: true })
}
process.exit(0)
