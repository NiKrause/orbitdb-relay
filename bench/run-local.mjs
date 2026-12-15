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
import { spawn, fork } from 'node:child_process'
import { mkdir, mkdtemp, rm, appendFile } from 'node:fs/promises'
import { availableParallelism, tmpdir } from 'node:os'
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
  const heapMiB = Math.floor(Number(args['memory-mib']) * 0.75)
  const child = spawn(
    'taskset',
    ['-c', relayCpus, process.execPath, `--max-old-space-size=${heapMiB}`, join(here, '..', 'dist', 'cli.js')],
    { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] },
  )
  const logFile = join(args.out, `${runId}.relay.log`)
  child.stdout.on('data', (d) => appendFile(logFile, d).catch(() => {}))
  child.stderr.on('data', (d) => appendFile(logFile, d).catch(() => {}))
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
  if (!relay || relay.child.exitCode != null) return
  const exited = new Promise((resolve) => relay.child.once('exit', resolve))
  relay.child.kill('SIGTERM')
  await Promise.race([exited, delay(30000).then(() => relay.child.kill('SIGKILL'))])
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
    diskMiB: round(last?.diskMiB, 2),
    fds: last?.fds,
  }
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
      const written = await spread(generators, count, 'online', {
        relay: relayWs(relay.peerId), http, entries, entryBytes, parallel: Number(args.parallel), timeoutMs: 30000,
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
      ...(await holdAndMeasure(Math.min(Number(args.hold), 20))),
      ...(await readCheck(generators, addresses)),
    }
    await record('step', step)
    console.log(JSON.stringify(step))
  }
  // A restart with everything on disk.
  await stopRelay()
  await startRelay()
  const restart = { step: 'restart', startMs: relay.startMs, ...(await holdAndMeasure(20)), ...(await readCheck(generators, addresses)) }
  await record('step', restart)
  console.log(JSON.stringify(restart))
}

// ---------------------------------------------------------------------- run

let collector = null
let generators = []
try {
  await startRelay()
  await record('run', {
    runId, scenario: args.scenario, appStack: args['app-stack'], cores, memoryMiB: Number(args['memory-mib']), steps, entries, entryBytes,
    generators: generatorCount, cpus, relayPeerId: relay.peerId, relayStartMs: relay.startMs, node: process.version,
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
