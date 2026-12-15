/**
 * A relay service node in a process of its own, driven over IPC.
 *
 * Two relays cannot share a process: OrbitDB keeps its identity keystore in
 * `./orbitdb/identities` of the working directory and locks it. A test that
 * needs two relays forks this file once per relay, each with its own working
 * directory (`forkRelay`), and asks it questions.
 *
 * Mocha loads every file under `mocha/`, this one included; it does nothing
 * unless it was forked by `forkRelay`.
 */
import { fork } from 'node:child_process'
import { mkdir } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'

const isChild = process.env.RELAY_CHILD === '1' && typeof process.send === 'function'

if (isChild) {
  const [{ createRelayServiceNode, closeRelayServiceNode }, { CID }, { base58btc }, { multiaddr }] = await Promise.all([
    import('./relay-replication-harness.mjs'),
    import('multiformats/cid'),
    import('multiformats/bases/base58'),
    import('@multiformats/multiaddr'),
  ])
  const options = JSON.parse(process.env.RELAY_CHILD_OPTIONS)
  // A function does not survive JSON: `addressFilter: 'any'` lets the peer
  // relay service dial the 127.0.0.1 addresses of a test.
  if (options.peerRelays?.addressFilter === 'any') options.peerRelays.addressFilter = () => true
  const relay = await createRelayServiceNode(options)
  const service = () => relay.libp2p.services.orbitdbReplication.databaseService

  const commands = {
    dial: async ({ addr }) => void (await relay.libp2p.dial(multiaddr(addr))),
    /** Everything a test asks about one database, in one answer. */
    state: async ({ address }) => {
      const db = service().pinnedOpenDatabases.get(address)
      return {
        holdsOpen: db != null,
        entries: db != null ? (await db.all()).length : 0,
        hasManifest: await relay.storage.blockstore.has(CID.parse(address.replace('/orbitdb/', ''), base58btc)),
        holdsOnDisk: typeof service().holdsOnDisk === 'function' ? await service().holdsOnDisk(address) : null,
        syncOperations: service().pinningSyncOperations,
        syncedDatabases: service().pinnedDatabasesByAddress.size,
        subscribers: relay.libp2p.services.pubsub.getSubscribers(address).map(String),
        connections: relay.libp2p.getConnections().map((connection) => connection.remotePeer.toString()),
      }
    },
    connections: async () => relay.libp2p.getConnections().map((connection) => connection.remotePeer.toString()),
    /** What the peer relay service says about itself. */
    peerRelays: async () => relay.libp2p.services.peerRelays?.stats() ?? null,
    stop: async () => {
      await closeRelayServiceNode(relay)
    },
  }

  process.on('message', async ({ id, command, args }) => {
    try {
      const result = await commands[command](args ?? {})
      process.send({ id, result })
    } catch (error) {
      process.send({ id, error: error?.stack || String(error) })
    }
    if (command === 'stop') process.exit(0)
  })
  process.send({ ready: true, peerId: relay.libp2p.peerId.toString() })
}

/**
 * Start a relay service node in its own process.
 *
 * @param {{ storageDir: string, wsPort: number, tcpPort: number, peerRelays?: object }} options
 * as `createRelayServiceNode` takes them; they must survive JSON.
 */
export async function forkRelay(options) {
  await mkdir(options.storageDir, { recursive: true })
  const child = fork(fileURLToPath(import.meta.url), [], {
    cwd: options.storageDir,
    env: { ...process.env, RELAY_CHILD: '1', RELAY_CHILD_OPTIONS: JSON.stringify(options) },
    stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
  })
  const pending = new Map()
  let nextId = 0
  const ready = new Promise((resolve, reject) => {
    child.once('exit', (code) => reject(new Error(`relay process exited with ${code} before it was ready`)))
    child.on('message', (message) => {
      if (message.ready) return resolve(message)
      const call = pending.get(message.id)
      pending.delete(message.id)
      if (message.error) call?.reject(new Error(message.error))
      else call?.resolve(message.result)
    })
  })
  const { peerId } = await ready
  const call = (command, args) =>
    new Promise((resolve, reject) => {
      const id = nextId++
      pending.set(id, { resolve, reject })
      child.send({ id, command, args })
    })
  return {
    peerId,
    addr: `/ip4/127.0.0.1/tcp/${options.wsPort}/ws`,
    dial: async (addr) => await call('dial', { addr }),
    state: async (address) => await call('state', { address }),
    peerRelays: async () => await call('peerRelays'),
    connections: async () => await call('connections'),
    stop: async () => {
      if (child.exitCode != null) return
      const exited = new Promise((resolve) => child.once('exit', resolve))
      await call('stop').catch(() => {})
      await exited
    },
  }
}
