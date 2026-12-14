/**
 * A whole relay in a process of its own, for `mocha/relay-runtime.mjs`: reports
 * the handles `startRelay()` returns, leaves one promise rejection unhandled,
 * and says whether it is still running afterwards.
 */
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'

// mocha's glob (`mocha/**/*.mjs`) loads this file too; it only acts as a program
if (process.argv[1] === fileURLToPath(import.meta.url)) await main()

async function main() {
  const [storageDir, port, mode] = process.argv.slice(2)

  Object.assign(process.env, {
    RELAY_TCP_PORT: port,
    RELAY_WS_PORT: String(Number(port) + 1),
    RELAY_DISABLE_QUIC: '1',
    RELAY_DISABLE_WEBRTC: '1',
    RELAY_DISABLE_IPV6: '1',
    RELAY_DISABLE_BOOTSTRAP: '1',
    RELAY_LISTEN_IPV4: '127.0.0.1',
    METRICS_PORT: '0',
    disableAutoTLS: '1',
  })

  const { startRelay } = await import('../../dist/index.js')
  const listeners = () => process.listenerCount('unhandledRejection')
  const listenersBeforeStart = listeners()

  if (mode === 'fail') {
    // a storage directory that is a file: the relay cannot start
    const { writeFile } = await import('node:fs/promises')
    await writeFile(storageDir, 'not a directory')
    const error = await startRelay({ storageDir }).then(() => null, (e) => e)
    console.log(`REPORT ${JSON.stringify({ failed: error != null, listenersBeforeStart, listenersAfterFailedStart: listeners() })}`)
    process.exit(0)
  }

  const runtime = await startRelay({ storageDir })
  const listenersWhileRunning = listeners()

  await runtime.libp2p.handle('/relay-runtime-test/1.0.0', () => {})
  const report = {
    peerId: runtime.libp2p.peerId.toString(),
    heliaOnSameNode: runtime.ipfs?.libp2p?.peerId?.toString() === runtime.libp2p.peerId.toString(),
    orbitdbIdentity: typeof runtime.orbitdb?.identity?.id,
    orbitdbOnSameNode: runtime.orbitdb?.ipfs === runtime.ipfs,
    handlesOwnProtocol: runtime.libp2p.getProtocols().includes('/relay-runtime-test/1.0.0'),
  }

  Promise.reject(new Error('left unhandled on purpose'))
  await delay(500)

  await runtime.stop()
  console.log(`REPORT ${JSON.stringify({ ...report, aliveAfterRejection: true, orbitdbAfterStop: runtime.orbitdb, ipfsAfterStop: runtime.ipfs, listenersBeforeStart, listenersWhileRunning, listenersAfterStop: listeners() })}`)
  process.exit(0)
}
