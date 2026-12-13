import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

/**
 * What `startRelay()` gives its caller, and what a promise rejection nobody
 * handled does to the relay's process (services/unhandled-rejection-guard.ts).
 * The relay runs in a child process, because the second is about the process.
 */

const fixture = fileURLToPath(new URL('./fixtures/relay-process.mjs', import.meta.url))

const runRelayProcess = async (storageDir, env = {}) => {
  // Away from the ports other local suites use (4411-4451, 29300-29323, 31001-32000).
  const port = 33001 + Math.floor(Math.random() * 900) * 2
  const child = spawn(process.execPath, [fixture, storageDir, String(port)], {
    env: { ...process.env, ENABLE_GENERAL_LOGS: '0', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stdout = ''
  let stderr = ''
  child.stdout.on('data', (chunk) => (stdout += chunk))
  child.stderr.on('data', (chunk) => (stderr += chunk))
  const code = await new Promise((resolve) => child.on('close', resolve))
  const line = stdout.split('\n').find((l) => l.startsWith('REPORT '))
  return { code, stdout, stderr, report: line ? JSON.parse(line.slice('REPORT '.length)) : null }
}

describe('a relay started with startRelay()', function () {
  this.timeout(120000)

  let tempRoot

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'relay-runtime-'))
  })

  after(async () => {
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('hands out libp2p, Helia and OrbitDB, and outlives an unhandled rejection', async () => {
    const { code, stderr, report } = await runRelayProcess(join(tempRoot, 'log'))
    assert.equal(code, 0, stderr)
    assert.deepEqual(
      { ...report, peerId: typeof report.peerId },
      {
        peerId: 'string',
        heliaOnSameNode: true,
        orbitdbIdentity: 'string',
        orbitdbOnSameNode: true,
        handlesOwnProtocol: true,
        aliveAfterRejection: true,
        orbitdbAfterStop: null,
        ipfsAfterStop: null,
      },
    )
    assert.match(stderr, /Unhandled promise rejection, relay keeps running: Error: left unhandled on purpose/)
  })

  it("keeps Node's default with RELAY_UNHANDLED_REJECTIONS=exit", async () => {
    const { code, stderr, report } = await runRelayProcess(join(tempRoot, 'exit'), {
      RELAY_UNHANDLED_REJECTIONS: 'exit',
    })
    assert.notEqual(code, 0)
    assert.equal(report, null)
    assert.match(stderr, /left unhandled on purpose/)
  })
})

describe('the unhandled rejection reporter', () => {
  let createUnhandledRejectionReporter
  let guardUnhandledRejections
  let unhandledRejectionModeFromEnv

  before(async () => {
    ;({ createUnhandledRejectionReporter, guardUnhandledRejections, unhandledRejectionModeFromEnv } = await import(
      '../dist/services/unhandled-rejection-guard.js'
    ))
  })

  it('counts every rejection and logs at most one line per interval', () => {
    const lines = []
    let counted = 0
    let at = 1_000_000
    const report = createUnhandledRejectionReporter({
      write: (line) => lines.push(line),
      now: () => at,
      intervalMs: 60_000,
      count: () => counted++,
    })

    report(new Error('first'))
    report(new Error('second'))
    report('third')
    assert.equal(counted, 3)
    assert.equal(lines.length, 1)
    assert.match(lines[0], /relay keeps running: Error: first/)

    at += 61_000
    report(new Error('fourth'))
    assert.equal(counted, 4)
    assert.equal(lines.length, 2)
    assert.match(lines[1], /\(\+2 more in the last 61s\): Error: fourth/)
  })

  it('survives a reason that cannot be printed and a counter that throws', () => {
    const report = createUnhandledRejectionReporter({
      write: () => {},
      count: () => {
        throw new Error('no registry')
      },
    })
    const unprintable = { toString() { throw new Error('no') } }
    assert.doesNotThrow(() => report(unprintable))
  })

  it('adds one listener and removes it again', () => {
    const listeners = new Set()
    const target = { on: (_, l) => listeners.add(l), off: (_, l) => listeners.delete(l) }
    const seen = []
    const stop = guardUnhandledRejections((reason) => seen.push(reason), target)
    assert.equal(listeners.size, 1)
    for (const listener of listeners) listener('reason')
    assert.deepEqual(seen, ['reason'])
    stop()
    assert.equal(listeners.size, 0)
  })

  it('keeps its count when libp2p clears the metrics registry', async () => {
    const { incUnhandledRejection } = await import('../dist/services/metrics.js')
    const { register } = (await import('prom-client')).default
    const value = async () =>
      (await register.getSingleMetric('relay_unhandled_rejections_total')?.get())?.values?.[0]?.value ?? 0
    const before = await value()
    incUnhandledRejection()
    // what @libp2p/prometheus-metrics does while libp2p starts
    register.clear()
    incUnhandledRejection()
    assert.equal(await value(), before + 2)
  })

  it('logs unless the environment asks for exit', () => {
    assert.equal(unhandledRejectionModeFromEnv({}), 'log')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: 'log' }), 'log')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: 'exit' }), 'exit')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: ' Throw ' }), 'exit')
  })
})
