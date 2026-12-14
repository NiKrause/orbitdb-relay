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

const runRelayProcess = async (storageDir, env = {}, mode = '') => {
  // Away from the ports other local suites use (4411-4451, 29300-29323, 31001-32000).
  const port = 33001 + Math.floor(Math.random() * 900) * 2
  const child = spawn(process.execPath, [fixture, storageDir, String(port), mode], {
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
        listenersBeforeStart: 0,
        listenersWhileRunning: 1,
        listenersAfterStop: 0,
      },
    )
    assert.match(stderr, /Unhandled promise rejection, relay keeps running: Error: left unhandled on purpose/)
  })

  it('leaves no listener behind when it cannot start', async () => {
    const { code, stderr, report } = await runRelayProcess(join(tempRoot, 'a-file'), {}, 'fail')
    assert.equal(code, 0, stderr)
    assert.deepEqual(report, { failed: true, listenersBeforeStart: 0, listenersAfterFailedStart: 0 })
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

  it('reports a count taken before libp2p clears the metrics registry, with no rejection after', async () => {
    const { incUnhandledRejection, MetricsServer } = await import('../dist/services/metrics.js')
    const { register } = (await import('prom-client')).default
    const scraped = async () => {
      const text = await new MetricsServer().getMetrics()
      const line = text.split('\n').find((l) => l.startsWith('relay_unhandled_rejections_total '))
      return line ? Number(line.split(' ')[1]) : null
    }
    const before = (await scraped()) ?? 0
    incUnhandledRejection()
    // what @libp2p/prometheus-metrics does while libp2p starts
    register.clear()
    assert.equal(await scraped(), before + 1)
  })

  it('shares one listener between several relays in a process', () => {
    const listeners = new Set()
    const target = { on: (_, l) => listeners.add(l), off: (_, l) => listeners.delete(l) }
    const seen = []
    const stopFirst = guardUnhandledRejections((reason) => seen.push(reason), target)
    const stopSecond = guardUnhandledRejections((reason) => seen.push(`again: ${reason}`), target)
    assert.equal(listeners.size, 1)
    for (const listener of listeners) listener('reason')
    assert.deepEqual(seen, ['reason'])
    stopFirst()
    stopFirst()
    assert.equal(listeners.size, 1, 'the second relay still runs')
    stopSecond()
    assert.equal(listeners.size, 0)
  })

  it('starts counting the suppressed lines afresh after each line it writes', () => {
    const lines = []
    let at = 0
    const report = createUnhandledRejectionReporter({ write: (line) => lines.push(line), now: () => at, intervalMs: 1000, count: () => {} })
    report(new Error('a'))
    report(new Error('b'))
    at += 1500
    report(new Error('c'))
    at += 1500
    report(new Error('d'))
    assert.equal(lines.length, 3)
    assert.match(lines[1], /\(\+1 more in the last 2s\): Error: c/)
    assert.doesNotMatch(lines[2], /more in the last/)
  })

  it('logs unless the environment asks for exit', () => {
    assert.equal(unhandledRejectionModeFromEnv({}), 'log')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: 'log' }), 'log')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: 'exit' }), 'exit')
    assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: ' Exit ' }), 'exit')
    // only `exit` ends the process; anything else keeps the relay running
    for (const value of ['throw', 'off', 'false', '0', 'yes']) {
      assert.equal(unhandledRejectionModeFromEnv({ RELAY_UNHANDLED_REJECTIONS: value }), 'log', value)
    }
  })
})
