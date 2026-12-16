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
import { readdirSync } from 'node:fs'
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
        // A sync or a heads exchange is working on it right now.
        busy: service().syncInFlight.has(address) || service().busyDatabases?.has(address) === true,
        // How long ago the relay last used it, while it holds it open.
        unusedForMs: db != null ? Date.now() - (service().heldOpenLastUsedAt?.get(address) ?? 0) : null,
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
    /**
     * Sync databases by address, a few at a time and not through the topic
     * sync queue: how a test puts many databases on a relay quickly.
     */
    sync: async ({ addresses, concurrency = 8 }) => {
      const waiting = [...addresses]
      const worker = async () => {
        for (let address = waiting.shift(); address != null; address = waiting.shift()) {
          await service().syncAllOrbitDBRecords(address)
        }
      }
      await Promise.all(Array.from({ length: concurrency }, worker))
    },
    /** Look at the held-open databases now, not at the next tick of the timer. */
    sweep: async () => {
      await relay.libp2p.services.orbitdbReplication.sweepHeldOpenDatabases()
    },
    /**
     * Close one database as the sweep would, whatever its quiet time. With
     * `wait: false` the answer comes while the close is still running;
     * `ignoreFollowers` closes it although somebody follows it; `slowCloseMs`
     * makes the close itself take that long.
     */
    close: async ({ address, wait = true, ignoreFollowers = false, slowCloseMs = 0 }) => {
      if (slowCloseMs > 0) {
        // A close that takes its time, as one with much to write does. OrbitDB
        // hands out this instance until the close has finished.
        const db = service().pinnedOpenDatabases.get(address)
        const close = db.close
        db.close = async () => {
          await new Promise((resolve) => setTimeout(resolve, slowCloseMs))
          return await close()
        }
      }
      const subscribers = () => relay.libp2p.services.pubsub.getSubscribers(address).length > 0
      const closing = service().closeUnfollowedDatabase(address, 'quiet', ignoreFollowers ? () => false : subscribers)
      if (wait) return await closing
      closing.catch(() => {})
      return null
    },
    /** What the relay process costs right now, and what it holds open. */
    usage: async () => {
      globalThis.gc?.()
      globalThis.gc?.()
      let openFiles = null
      try {
        openFiles = readdirSync('/proc/self/fd').length
      } catch {
        // no /proc: not measured
      }
      const memory = process.memoryUsage()
      const stats = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers().getStats()
      return {
        openFiles,
        heapUsed: memory.heapUsed,
        rss: memory.rss,
        collected: typeof globalThis.gc === 'function',
        heldOpen: service().pinnedOpenDatabases.size,
        subscriptions: relay.libp2p.services.pubsub.getTopics().filter((topic) => topic.startsWith('/orbitdb/')).length,
        stats: stats.heldOpen,
        syncsQueuedOrRunning: stats.syncQueue.waiting + stats.syncQueue.active,
      }
    },
    /** Whether the relay has this entry on its disk, asked without opening anything. */
    hasBlock: async ({ hash }) => await relay.storage.blockstore.has(CID.parse(hash, base58btc)),
    /** `POST /pinning/has-entry`, asked of the handler the HTTP route calls. */
    hasEntry: async ({ address, hash }) =>
      await relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers().hasEntry(address, hash),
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
 * @param {{ storageDir: string, wsPort: number, tcpPort: number, peerRelays?: object, heldOpen?: object }} options
 * as `createRelayServiceNode` takes them; they must survive JSON.
 */
export async function forkRelay(options) {
  await mkdir(options.storageDir, { recursive: true })
  const child = fork(fileURLToPath(import.meta.url), [], {
    cwd: options.storageDir,
    env: { ...process.env, RELAY_CHILD: '1', RELAY_CHILD_OPTIONS: JSON.stringify(options) },
    // So that `usage` reads the heap after a collection, not before one.
    execArgv: [...process.execArgv, '--expose-gc'],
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
    sync: async (addresses, concurrency) => await call('sync', { addresses, concurrency }),
    sweep: async () => await call('sweep'),
    close: async (address, options) => await call('close', { address, ...options }),
    usage: async () => await call('usage'),
    hasBlock: async (hash) => await call('hasBlock', { hash }),
    hasEntry: async (address, hash) => await call('hasEntry', { address, hash }),
    stop: async () => {
      if (child.exitCode != null) return
      const exited = new Promise((resolve) => child.once('exit', resolve))
      await call('stop').catch(() => {})
      await exited
    },
  }
}
