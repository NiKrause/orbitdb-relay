import { createLibp2p } from 'libp2p'
import type { Libp2p } from '@libp2p/interface'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'
import { privateKeyFromProtobuf } from '@libp2p/crypto/keys'
import { join } from 'node:path'

import { createLibp2pConfig } from './config/libp2p.js'
import {
  createClientLimiter,
  guardWebSocketUpgrades,
  releaseReservationsOnDisconnect,
  webSocketLimitsFromEnv,
} from './services/client-limits.js'
import { guardWebSocketProtocolErrors } from './services/websocket-error-guard.js'
import {
  guardUnhandledRejections,
  unhandledRejectionModeFromEnv,
  type UnhandledRejectionMode,
} from './services/unhandled-rejection-guard.js'
import { initializeStorage } from './services/storage.js'
import { MetricsServer } from './services/metrics.js'
import { orbitdbReplicationService, type OrbitdbReplicationServiceApi } from './services/orbitdb-replication-service.js'
import { connectivityDebugProtocolsService, type ConnectivityDebugProtocolsServiceInit } from './services/connectivity-debug-protocols-service.js'
import { attestBridgeService } from './services/attest-bridge-service.js'
import { peerRelayService, type PeerRelayServiceApi, type PeerRelayServiceInit } from './services/peer-relays.js'
import { peerRelayInitFromEnv } from './config/peer-relays-env.js'
import { setupEventHandlers } from './events/handlers.js'
import { loggingConfig } from './config/logging.js'
import { headsStreamLog, log } from './utils/logger.js'
import {
  createIdentifyPayloadWarner,
  summariseIdentifyPayload,
} from './services/identify-payload.js'
import { setIdentifyPayloadProvider } from './services/metrics.js'
import {
  loadAccessControllersFromEnv,
  type AccessControllerModule,
} from './access/configured-access-controllers.js'

export type RelayOptions = {
  testMode?: boolean
  /**
   * Access controllers to register besides the built-in ones. Added to those
   * named in RELAY_ACCESS_CONTROLLERS.
   */
  accessControllers?: AccessControllerModule[]
  storageDir?: string
  /**
   * Peer relays (`services/peer-relays.ts`). Each field given here replaces
   * what `RELAY_PEERS`, `RELAY_PEER_*` set.
   */
  peerRelays?: PeerRelayServiceInit
  /**
   * What a promise rejection nobody handled does to the process. `log`
   * (default): it is counted and logged and the relay keeps running. `exit`:
   * Node's default, the process ends. Without it RELAY_UNHANDLED_REJECTIONS
   * decides. The listener is on `process`, so it covers the embedding
   * application's rejections too, until `stop()`. `exit` adds no listener, so
   * while another relay in the same process runs with `log`, the process
   * keeps running.
   */
  unhandledRejections?: UnhandledRejectionMode
  debugProtocols?: ConnectivityDebugProtocolsServiceInit
  pinningHttp?: {
    enabled?: boolean
    fallbackMode?: 'pinned-only' | 'pinned-first-network-fallback'
    catTimeoutMs?: number
    syncTimeoutMs?: number
  }
}

export type RelayRuntime = {
  stop: () => Promise<void>
  /** The relay's libp2p node, started. For example to `handle()` a protocol of your own. */
  readonly libp2p: Libp2p
  /** The Helia node on top of it, or null once the relay stopped. */
  readonly ipfs: any | null
  /** The relay's OrbitDB instance, or null once the relay stopped. */
  readonly orbitdb: any | null
}

function readBooleanEnvVar(name: string): boolean | undefined {
  const raw = process.env[name]?.trim().toLowerCase()
  if (raw == null || raw === '') return undefined
  if (raw === '1' || raw === 'true') return true
  if (raw === '0' || raw === 'false') return false
  return undefined
}

function readNumberEnvVar(name: string): number | undefined {
  const raw = process.env[name]?.trim()
  if (raw == null || raw === '') return undefined
  const parsed = Number(raw)
  return Number.isFinite(parsed) ? parsed : undefined
}

function readDebugProtocolsFromEnv(): ConnectivityDebugProtocolsServiceInit | undefined {
  const echoEnabled = readBooleanEnvVar('RELAY_CONNECTIVITY_ECHO_ENABLED')
  const bulkEnabled = readBooleanEnvVar('RELAY_CONNECTIVITY_BULK_ENABLED')
  const maxFrameBytes = readNumberEnvVar('RELAY_CONNECTIVITY_BULK_MAX_FRAME_BYTES')
  const readTimeoutMs = readNumberEnvVar('RELAY_CONNECTIVITY_BULK_READ_TIMEOUT_MS')
  const idleTimeoutMs = readNumberEnvVar('RELAY_CONNECTIVITY_BULK_IDLE_TIMEOUT_MS')

  const echo =
    echoEnabled === undefined
      ? undefined
      : {
          enabled: echoEnabled,
        }

  const bulk =
    bulkEnabled === undefined &&
    maxFrameBytes === undefined &&
    readTimeoutMs === undefined &&
    idleTimeoutMs === undefined
      ? undefined
      : {
          enabled: bulkEnabled,
          maxFrameBytes,
          readTimeoutMs,
          idleTimeoutMs,
        }

  if (echo == null && bulk == null) return undefined
  return { ...(echo ? { echo } : {}), ...(bulk ? { bulk } : {}) }
}

function mergeDebugProtocolOptions(
  envOptions: ConnectivityDebugProtocolsServiceInit | undefined,
  runtimeOptions: ConnectivityDebugProtocolsServiceInit | undefined,
): ConnectivityDebugProtocolsServiceInit | undefined {
  const merged: ConnectivityDebugProtocolsServiceInit = {
    echo:
      envOptions?.echo || runtimeOptions?.echo
        ? {
            ...(envOptions?.echo ?? {}),
            ...(runtimeOptions?.echo ?? {}),
          }
        : undefined,
    bulk:
      envOptions?.bulk || runtimeOptions?.bulk
        ? {
            ...(envOptions?.bulk ?? {}),
            ...(runtimeOptions?.bulk ?? {}),
          }
        : undefined,
  }

  if (merged.echo == null && merged.bulk == null) return undefined
  return merged
}

function attachOrbitdbHeadsStreamLogging(libp2p: any) {
  if (!libp2p || libp2p.__orbitdbHeadsLoggingAttached) return

  const originalDialProtocol = libp2p.dialProtocol?.bind(libp2p)
  const originalHandle = libp2p.handle?.bind(libp2p)

  if (typeof originalDialProtocol === 'function') {
    libp2p.dialProtocol = async (peer: any, protocol: string, options: any) => {
      const isHeadsProtocol = typeof protocol === 'string' && protocol.startsWith('/orbitdb/heads/')
      const peerId = peer?.toString?.() || peer?.id?.toString?.() || 'unknown'

      if (isHeadsProtocol) {
        headsStreamLog('dial:start %s %s', peerId, protocol)
      }

      try {
        const stream = await originalDialProtocol(peer, protocol, options)
        if (isHeadsProtocol) {
          headsStreamLog('dial:connected %s %s', peerId, protocol)
        }
        return stream
      } catch (error: any) {
        if (isHeadsProtocol) {
          headsStreamLog('dial:error %s %s %s', peerId, protocol, error?.message || String(error))
        }
        throw error
      }
    }
  }

  if (typeof originalHandle === 'function') {
    libp2p.handle = async (protocol: string, handler: any, options: any) => {
      const isHeadsProtocol = typeof protocol === 'string' && protocol.startsWith('/orbitdb/heads/')
      if (!isHeadsProtocol) {
        return await originalHandle(protocol, handler, options)
      }

      headsStreamLog('handle:registered %s', protocol)
      // libp2p 3 calls a handler as `(stream, connection)`.
      const wrappedHandler = async (stream: any, connection: any) => {
        headsStreamLog(
          'handle:received %s %s',
          protocol,
          connection?.remotePeer?.toString?.() || 'unknown'
        )
        return await handler(stream, connection)
      }

      return await originalHandle(protocol, wrappedHandler, options)
    }
  }

  libp2p.__orbitdbHeadsLoggingAttached = true
}

/** `/pinning/stats` with the peer relay counts beside the rest. Counts only: no addresses, no peer ids. */
function pinningWithPeerRelays<T extends { getStats: () => Record<string, unknown> }>(
  handlers: T,
  peerRelays: PeerRelayServiceApi | undefined,
): T {
  if (peerRelays == null) return handlers
  return { ...handlers, getStats: () => ({ ...handlers.getStats(), peerRelays: peerRelays.stats() }) }
}

export async function startRelay(opts: RelayOptions = {}): Promise<RelayRuntime> {
  const isTestMode = Boolean(opts.testMode)
  const debugProtocols = mergeDebugProtocolOptions(readDebugProtocolsFromEnv(), opts.debugProtocols)
  const storageDir = opts.storageDir || process.env.DATASTORE_PATH || process.env.RELAY_DATASTORE_PATH || './orbitdb/relay'

  // load configured access controllers before touching storage: a module that is
  // missing or exports none stops the relay here, with the reason
  const accessControllers = [...(opts.accessControllers ?? []), ...(await loadAccessControllersFromEnv())]
  // From here on the relay handles input from peers; a rejection left unhandled
  // anywhere below is reported instead of ending the process
  // (services/unhandled-rejection-guard.ts).
  const stopGuardingRejections =
    (opts.unhandledRejections ?? unhandledRejectionModeFromEnv()) === 'log' ? guardUnhandledRejections() : () => {}
  try {
    const storage = await initializeStorage(storageDir)
    const { blockstore, datastore } = storage

    let privateKey = storage.privateKey
    const injectedPrivateKeyHex = process.env.RELAY_PRIV_KEY || (isTestMode ? process.env.TEST_PRIVATE_KEY : undefined)
    if (injectedPrivateKeyHex) {
      privateKey = privateKeyFromProtobuf(uint8ArrayFromString(injectedPrivateKeyHex, 'hex'))
    }

    const libp2p = await createLibp2p(
      createLibp2pConfig(privateKey, datastore, {
        orbitdbReplication: orbitdbReplicationService({
          datastore,
          blockstore,
          orbitdbDirectory: join(storageDir, 'orbitdb'),
          storageDirectory: storageDir,
          accessControllers,
        }),
        // Other relays this one stays connected to, and how it tells a relay
        // from an app. With nothing set it dials nobody.
        peerRelays: peerRelayService({ ...peerRelayInitFromEnv(), ...(opts.peerRelays ?? {}) }),
        ...(debugProtocols != null
          ? {
              connectivityDebugProtocols: connectivityDebugProtocolsService(debugProtocols),
            }
          : {}),
        // The attest relay as a libp2p protocol, handed to the attest relay
        // beside this one (relay-button's image runs it on 127.0.0.1:8787).
        ...(!['off', 'false', '0'].includes(String(process.env.RELAY_ATTEST_BRIDGE ?? '').toLowerCase())
          ? {
              attestBridge: attestBridgeService({ bridgeUrl: process.env.RELAY_ATTEST_BRIDGE_URL || undefined }),
            }
          : {}),
      }),
    )
    attachOrbitdbHeadsStreamLogging(libp2p as any)
    // Limits per client by its own IP, also behind the proxy (services/client-limits.ts).
    guardWebSocketUpgrades(libp2p as any, createClientLimiter(webSocketLimitsFromEnv()))
    // A frame ws refuses to parse must close that one connection, not the relay
    // (services/websocket-error-guard.ts). The guard reaches the listeners'
    // WebSocketServer; say so when a WebSocket listener exists that it did not,
    // because then an unmasked frame is again enough to stop the process.
    const guardedWebSocketListeners = guardWebSocketProtocolErrors(libp2p as any)
    if (guardedWebSocketListeners === 0 && libp2p.getMultiaddrs().some((ma) => ma.toString().includes('/ws'))) {
      console.warn(
        '⚠️  No WebSocket listener could be guarded against frame errors; an unparseable frame may stop the relay (services/websocket-error-guard.ts)',
      )
    }
    const stopReleasingReservations = releaseReservationsOnDisconnect(libp2p as any)
    const orbitdbReplication = (libp2p as any).services.orbitdbReplication as OrbitdbReplicationServiceApi
    const cleanupEventHandlers = await setupEventHandlers(libp2p as any)

    const metricsServer = new MetricsServer({
      getLibp2p: () => libp2p as any,
      pinning: pinningWithPeerRelays(
        orbitdbReplication.createPinningHttpHandlers(),
        (libp2p as any).services.peerRelays as PeerRelayServiceApi,
      ),
      getHelia: () => orbitdbReplication.ipfs ?? null,
      pinningHttp: {
        enabled: opts.pinningHttp?.enabled ?? true,
        fallbackMode: opts.pinningHttp?.fallbackMode ?? 'pinned-first-network-fallback',
        catTimeoutMs: opts.pinningHttp?.catTimeoutMs,
        syncTimeoutMs: opts.pinningHttp?.syncTimeoutMs,
      },
    })
    await metricsServer.start()
    metricsServer.attachAutoTlsFromLibp2p(libp2p as any)

    // Identify is dropped whole once it passes the client's maxMessageSize, so a
    // relay can lose `hop` from every peer's view without anything failing
    // locally (#50). Report the number rather than wait for the symptom. The
    // config keeps `/orbitdb/heads/*` out of identify, so they are not counted.
    const identifySummary = () =>
      summariseIdentifyPayload(libp2p as any, undefined, { excludeOrbitdbHeads: true })
    setIdentifyPayloadProvider(identifySummary)
    const warnIdentifyPayload = createIdentifyPayloadWarner((message, detail) => {
      console.warn(`⚠️  ${message}`, detail)
    })
    warnIdentifyPayload(identifySummary())
    const identifyPayloadTimer = setInterval(() => {
      try {
        warnIdentifyPayload(identifySummary())
      } catch {
        // observability must never take the relay down
      }
    }, 60_000)
    identifyPayloadTimer.unref?.()

    if (loggingConfig.enableGeneralLogs) {
      log('Relay PeerId: %s', libp2p.peerId.toString())
      log('p2p addr: %o', libp2p.getMultiaddrs().map((ma) => ma.toString()))
    }

    return {
      libp2p: libp2p as unknown as Libp2p,
      get ipfs() {
        return orbitdbReplication.ipfs ?? null
      },
      get orbitdb() {
        return orbitdbReplication.orbitdb ?? null
      },
      stop: async () => {
        try {
          clearInterval(identifyPayloadTimer)
          stopReleasingReservations()
          setIdentifyPayloadProvider(null)
          try {
            await cleanupEventHandlers?.()
          } catch {
            // ignore
          }
          try {
            await metricsServer.stop()
          } catch {
            // ignore
          }
          try {
            await libp2p.stop()
          } catch {
            // ignore
          }
          try {
            await datastore.close()
          } catch {
            // ignore
          }
          try {
            await blockstore.close()
          } catch {
            // ignore
          }
        } finally {
          // rejections during shutdown are still reported
          stopGuardingRejections()
        }
      },
    }
  } catch (error) {
    // a relay that did not start leaves no listener behind
    stopGuardingRejections()
    throw error
  }
}
