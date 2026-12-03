/**
 * A WebSocket frame `ws` refuses to parse must close that one connection and
 * leave the relay running.
 *
 * `ws` reports such a frame by emitting `'error'` on the `WebSocket`, a Node
 * EventEmitter, and `@libp2p/websockets` never listens for it, so Node used to
 * rethrow and the process exited — two unauthenticated bytes took the relay
 * down for everybody (`src/services/websocket-error-guard.ts`).
 *
 * The relay runs here as a **child process**, so the test sees exactly what the
 * VM saw: without the guard the child dies with code 1 and `/health` stops
 * answering, which is the failure this test asserts against.
 */
import assert from 'node:assert/strict'
import net from 'node:net'
import crypto from 'node:crypto'
import { spawn } from 'node:child_process'
import { EventEmitter } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const ATTACKER = '203.0.113.66'

/** Ports apart from the ranges the other mocha suites pick from, and from each other. */
const WS_PORT = 30500 + Math.floor(Math.random() * 400)
const TCP_PORT = WS_PORT + 1000
const METRICS_PORT = WS_PORT + 2000

/** FIN, binary, zero-length payload, MASK **not** set: illegal from a client. */
const UNMASKED_FRAME = Buffer.from([0x82, 0x00])

/** FIN, binary, zero-length payload, masked with a zero key: what a client may send. */
const MASKED_FRAME = Buffer.from([0x82, 0x80, 0x00, 0x00, 0x00, 0x00])

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function get(path, headers = {}) {
  try {
    const res = await fetch(`http://127.0.0.1:${METRICS_PORT}${path}`, { headers })
    return { status: res.status, body: await res.text() }
  } catch {
    return { status: 0, body: '' }
  }
}

/** A raw upgrade, so the frame can be malformed in a way no WebSocket client would send. */
async function rawUpgrade() {
  const socket = net.connect(WS_PORT, '127.0.0.1')
  await new Promise((resolve, reject) => {
    socket.once('connect', resolve)
    socket.once('error', reject)
  })
  socket.write(
    [
      'GET / HTTP/1.1',
      `Host: 127.0.0.1:${WS_PORT}`,
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Key: ${crypto.randomBytes(16).toString('base64')}`,
      'Sec-WebSocket-Version: 13',
      `X-Forwarded-For: ${ATTACKER}`,
      '',
      '',
    ].join('\r\n'),
  )
  const response = await new Promise((resolve, reject) => {
    socket.once('data', (chunk) => resolve(chunk.toString('latin1')))
    socket.once('error', reject)
  })
  return { socket, status: Number(response.split(' ')[1]) }
}

describe('inbound WebSocket frame errors', function () {
  this.timeout(180000)

  let child
  let storageRoot
  let output = ''

  before(async () => {
    storageRoot = await mkdtemp(join(tmpdir(), 'relay-ws-frame-errors-'))
    child = spawn(process.execPath, ['dist/cli.js', '--test'], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        DATASTORE_PATH: join(storageRoot, 'relay'),
        RELAY_TCP_PORT: String(TCP_PORT),
        RELAY_WS_PORT: String(WS_PORT),
        RELAY_WEBRTC_PORT: '0',
        RELAY_DISABLE_WEBRTC: '1',
        RELAY_DISABLE_QUIC: '1',
        RELAY_DISABLE_IPV6: '1',
        RELAY_DISABLE_BOOTSTRAP: '1',
        RELAY_LISTEN_IPV4: '127.0.0.1',
        // The per-client limiter would answer the flood below with 429 before
        // any frame reached ws; this test is about the frame, not the limiter
        // (mocha/client-limits.mjs covers that).
        RELAY_WS_NEW_PER_SECOND_PER_IP: '1000',
        RELAY_WS_MAX_OPEN_PER_IP: '1000',
        METRICS_PORT: String(METRICS_PORT),
        METRICS_HOST: '127.0.0.1',
        disableAutoTLS: '1',
        RELAY_ATTEST_BRIDGE: 'off',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (chunk) => {
      output += chunk
    })
    child.stderr.on('data', (chunk) => {
      output += chunk
    })

    const until = Date.now() + 120000
    while (Date.now() < until) {
      if (child.exitCode != null) break
      if ((await get('/health')).status === 200) return
      await sleep(250)
    }
    assert.fail(`relay did not come up on ${METRICS_PORT}:\n${output}`)
  })

  after(async () => {
    if (child != null && child.exitCode == null) {
      child.kill('SIGKILL')
      await new Promise((resolve) => child.once('exit', resolve))
    }
    if (storageRoot != null) await rm(storageRoot, { recursive: true, force: true })
  })

  it('closes the connection that sent an unmasked frame and keeps serving', async () => {
    const { socket, status } = await rawUpgrade()
    assert.equal(status, 101, 'the raw handshake is a real WebSocket upgrade')

    const ended = new Promise((resolve) => {
      socket.once('close', () => resolve('close'))
      socket.once('end', () => resolve('end'))
    })
    socket.write(UNMASKED_FRAME)

    assert.ok(
      await Promise.race([ended, sleep(10000).then(() => false)]),
      'the relay closed the offending connection',
    )
    socket.destroy()
    await sleep(250)

    // The point of the test: it was one connection, not the process.
    assert.equal(child.exitCode, null, `the relay exited (${child.exitCode}):\n${output}`)
    assert.equal((await get('/health')).status, 200, 'the relay still serves /health')
  })

  it('counts the refusal and logs it once, without flooding the log', async () => {
    const before = (output.match(/WebSocket frame refused/g) ?? []).length

    for (let i = 0; i < 25; i++) {
      const { socket, status } = await rawUpgrade()
      assert.equal(status, 101)
      socket.write(UNMASKED_FRAME)
      await sleep(20)
      socket.destroy()
    }
    await sleep(500)

    assert.equal(child.exitCode, null, `the relay exited under a flood (${child.exitCode}):\n${output}`)
    assert.equal(
      (output.match(/WebSocket frame refused/g) ?? []).length,
      before,
      'a flood inside the interval adds no further log lines',
    )

    const { status, body } = await get('/metrics')
    assert.equal(status, 200, 'loopback reads /metrics')
    const counted = body
      .split('\n')
      .filter((line) => line.startsWith('relay_websocket_protocol_errors_total{'))
      .filter((line) => line.includes('WS_ERR_EXPECTED_MASK'))
    assert.equal(counted.length, 1, `no counter for the refusals:\n${counted.join('\n')}`)
    assert.ok(Number(counted[0].split(' ').at(-1)) >= 26, `every refusal is counted: ${counted[0]}`)
  })

  it('leaves a well-formed masked frame to libp2p', async () => {
    const { socket, status } = await rawUpgrade()
    try {
      assert.equal(status, 101)
      // A legal frame is no protocol error: it reaches the libp2p upgrader,
      // which fails the handshake on its own terms and not through 'error'.
      socket.write(MASKED_FRAME)
      await sleep(500)
      assert.equal(child.exitCode, null, `the relay exited (${child.exitCode}):\n${output}`)
      assert.equal((await get('/health')).status, 200)
    } finally {
      socket.destroy()
    }
  })

  describe('the guard itself', function () {
    let guard

    before(async () => {
      guard = await import('../dist/services/websocket-error-guard.js')
    })

    it('reports every refusal and writes at most one line per interval', () => {
      const lines = []
      const codes = []
      let now = 0
      const report = guard.createWebSocketErrorReporter({
        write: (line) => lines.push(line),
        count: (code) => codes.push(code),
        now: () => now,
        intervalMs: 60000,
      })

      report({ code: 'WS_ERR_EXPECTED_MASK', message: 'MASK must be set', from: ATTACKER })
      assert.equal(lines.length, 1)
      assert.match(lines[0], /WS_ERR_EXPECTED_MASK/)
      assert.match(lines[0], new RegExp(ATTACKER))

      for (let i = 0; i < 500; i++) {
        now += 100
        report({ code: 'WS_ERR_EXPECTED_MASK', message: 'MASK must be set', from: ATTACKER })
      }
      assert.equal(lines.length, 1, 'a flood inside the interval writes nothing more')
      assert.equal(codes.length, 501, 'every refusal is counted all the same')

      now += 60000
      report({ code: 'WS_ERR_INVALID_OPCODE', message: 'invalid opcode 3', from: ATTACKER })
      assert.equal(lines.length, 2)
      assert.match(lines[1], /\+500 more in the last \d+s/, 'the line carries what it stands for')
    })

    it('handles the error once per socket and ends a socket left open', () => {
      const socket = new EventEmitter()
      socket.readyState = 1
      let terminated = 0
      socket.terminate = () => {
        terminated++
        socket.readyState = 3
      }
      const seen = []
      const report = (r) => seen.push(r)

      assert.equal(guard.attachWebSocketErrorGuard(socket, ATTACKER, report), true)
      assert.equal(guard.attachWebSocketErrorGuard(socket, ATTACKER, report), false, 'guarded once')

      const err = new RangeError('Invalid WebSocket frame: MASK must be set')
      err.code = 'WS_ERR_EXPECTED_MASK'
      // Would throw out of emit() with no listener: that is the crash.
      socket.emit('error', err)
      assert.deepEqual(seen, [
        { code: 'WS_ERR_EXPECTED_MASK', message: 'Invalid WebSocket frame: MASK must be set', from: ATTACKER },
      ])
      assert.equal(terminated, 1, 'a socket the error left open is ended')
    })

    it('leaves a socket ws is already closing to finish its 1002 handshake', () => {
      const socket = new EventEmitter()
      socket.readyState = 2 // CLOSING, as ws sets it before it emits a frame error
      let terminated = 0
      socket.terminate = () => {
        terminated++
      }
      guard.attachWebSocketErrorGuard(socket, ATTACKER, () => {})
      const err = new RangeError('Invalid WebSocket frame: MASK must be set')
      err.code = 'WS_ERR_EXPECTED_MASK'
      socket.emit('error', err)
      assert.equal(terminated, 0)
    })
  })
})
