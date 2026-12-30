import http from 'http'
import https from 'https'
import os from 'os'
import client from 'prom-client'
import { logger } from '@libp2p/logger'
import type { OperatorJobs } from './operator-jobs.js'
import { base36 } from 'multiformats/bases/base36'
import { createPinningHttpRequestHandler } from '../http/pinning-http.js'
import { httpListenHostFromEnv } from '../config/http-exposure-env.js'
import {
  type OperatorAuthConfig,
  authorizeRoute,
  describeOperatorAuth,
  operatorAuthFromEnv,
  routeClassOf,
} from '../config/operator-auth-env.js'

const log = logger('le-space:relay')

let metricsInstance: MetricsServer | null = null
let defaultMetricsInitialized = false

type Libp2pLike = {
  peerId?: { toString: () => string; toCID?: () => { bytes: Uint8Array } }
  getMultiaddrs?: () => Array<{ toString: () => string }>
  getConnections?: () => unknown[]
}

/** Result of POST `/pinning/sync` (also embedded in JSON response with `dbAddress`). */
import type { IdentifyPayloadSummary } from './identify-payload.js'

export type PinningSyncResult = {
  ok: boolean
  error?: string
  /**
   * Set when the relay would not sync at all: its storage limit is reached,
   * or the operator removed this database. Answered 507 and 410.
   */
  refused?: 'storage-full' | 'database-removed'
  /** Relay observed at least one OrbitDB `update` while syncing this address. */
  receivedUpdate?: boolean
  /** True when no live `update` arrived and media CIDs were taken from `db.all()` instead. */
  fallbackScanUsed?: boolean
  /** Media CIDs extracted from updates and/or `db.all()` fallback (same field rules as update-driven pinning). */
  extractedMediaCids?: string[]
  /** Number of rows/entries visible in the relay's local snapshot after sync. */
  entryCount?: number | null
  /** Sanitized preview of the last row/entry visible in the relay's local snapshot after sync. */
  lastRecord?: Record<string, unknown> | null
  /** Where the relay local snapshot came from, e.g. `db.all()`, `iterator`, or update-event burst. */
  snapshotSource?: string
  /** True when this request waited on another in-flight sync for the same address. */
  coalesced?: boolean
}

/**
 * Result of {@link PinningHttpHandlers.hasEntry} for POST `/pinning/has-entry`.
 *
 * `hasEntry` is deliberately three-valued. `false` means the relay scanned its
 * local snapshot and the entry was not in it; `null` means the relay could not
 * answer — the database is not open, or it exposes neither `all()` nor
 * `iterator()`. Callers must not read `null` as "not replicated": the whole
 * point of this endpoint is that "I don't know" and "I don't have it" are
 * different answers, and `/pinning/sync` could express only the second.
 */
export type PinningHasEntryResult = {
  ok: boolean
  error?: string
  /** True/false when the snapshot could be scanned, null when it could not. */
  hasEntry: boolean | null
  /** Rows/entries scanned, or null when no scan was possible. */
  entryCount?: number | null
  /** How the answer was produced, e.g. `db.all()`, `iterator`, `database-not-open`. */
  source?: string
}

/** Result of {@link PinningHttpHandlers.streamPinnedCid} for GET `/ipfs/...`. */
export type StreamPinnedCidResult =
  | { ok: true; contentType?: string; chunks: AsyncIterable<Uint8Array> }
  | { ok: false; status: number; error: string }

/** One page of {@link PinningHttpHandlers.getInventoryDatabases} and friends. */
export type InventoryHttpPage = {
  records: Array<Record<string, unknown>>
  total: number
  nextCursor: string | null
}

export type PinningHttpHandlers = {
  getStats: () => Record<string, unknown>
  /**
   * One page of the persistent storage inventory (S3).
   *
   * Null when no inventory is attached, which the HTTP layer answers as 503
   * rather than as an empty inventory: "we hold nothing" and "we cannot say
   * what we hold" are different answers and only one of them is safe to act on.
   */
  getInventoryDatabases?: (opts?: { cursor?: string; limit?: number }) => InventoryHttpPage | null
  getInventoryMedia?: (opts?: { cursor?: string; limit?: number }) => InventoryHttpPage | null
  /** When `address` is set, returns at most one entry (relay sync history only). */
  getDatabases: (opts?: { address?: string }) => { databases: Array<Record<string, unknown>>; total: number }
  syncDatabase: (dbAddress: string) => Promise<PinningSyncResult>
  /**
   * Answer whether one exact OrbitDB entry hash is in the relay's local
   * snapshot of a database.
   *
   * Optional so a host embedding an older handler set still type-checks; the
   * HTTP layer replies 501 when it is absent.
   */
  hasEntry?: (dbAddress: string, entryHash: string) => Promise<PinningHasEntryResult>
  /**
   * Stream bytes for a CID only if it is pinned in Helia and only from local storage
   * (`offline` / no network fetch). Optional `pathWithin` is a UnixFS path inside a directory CID.
   */
  streamPinnedCid?: (cidStr: string, pathWithin?: string) => Promise<StreamPinnedCidResult>
  /**
   * Operator removal and GC (S7), behind `/admin/*`. A function, because the
   * handler set outlives a restart of the replication service underneath it;
   * null while it is not running. The HTTP layer replies 501 when absent.
   */
  operatorJobs?: () => OperatorJobs | null
}

type MetricsServerOptions = {
  getLibp2p?: () => Libp2pLike | null
  pinning?: PinningHttpHandlers
  getHelia?: () => any | null
  pinningHttp?: {
    enabled?: boolean
    fallbackMode?: 'pinned-only' | 'pinned-first-network-fallback'
    catTimeoutMs?: number
    syncTimeoutMs?: number
  }
}

const syncCounter = new client.Counter({
  name: 'orbitdb_sync_total',
  help: 'Total number of OrbitDB synchronization operations',
  labelNames: ['type', 'status'],
})

const syncDurationHistogram = new client.Histogram({
  name: 'orbitdb_sync_duration_seconds',
  help: 'Duration of OrbitDB synchronization operations',
  labelNames: ['type'],
  buckets: [0.1, 0.5, 1, 2, 5, 10],
})

const relayInboundOrbitdbHeadsRejectCounter = new client.Counter({
  name: 'relay_inbound_rejected_missing_orbitdb_heads_total',
  help: 'Inbound connections closed after Identify because the remote advertised no /orbitdb/heads/* protocol',
})

/**
 * The three metrics above are created at import, and `@libp2p/prometheus-metrics`
 * calls `register.clear()` while libp2p starts, so they had silently vanished
 * from `/metrics` on every relay: `orbitdb_sync_total{status="failure"}` was
 * being counted and never exported. The objects survive the clear with their
 * values, so registering them again on a scrape restores them with nothing lost.
 */
const UNHANDLED_REJECTIONS = 'relay_unhandled_rejections_total'

let unhandledRejectionCounter: client.Counter<string> | null = null

const MODULE_METRICS: client.Metric<string>[] = [
  syncCounter,
  syncDurationHistogram,
  relayInboundOrbitdbHeadsRejectCounter,
]

function restoreModuleMetrics(): void {
  for (const metric of MODULE_METRICS) {
    const name = (metric as unknown as { name: string }).name
    if (client.register.getSingleMetric(name) == null) client.register.registerMetric(metric)
  }
  // Created on the first unhandled rejection, possibly before the clear.
  if (unhandledRejectionCounter != null && client.register.getSingleMetric(UNHANDLED_REJECTIONS) == null) {
    client.register.registerMetric(unhandledRejectionCounter)
  }
}

/** Incremented when `RELAY_REQUIRE_ORBITDB_HEADS_PROTOCOL` closes an inbound peer after Identify. */
export function incRelayInboundOrbitdbHeadsReject(): void {
  relayInboundOrbitdbHeadsRejectCounter.inc()
}

const WEBSOCKET_PROTOCOL_ERRORS = 'relay_websocket_protocol_errors_total'

/**
 * Registered on first use rather than at import, because
 * `@libp2p/prometheus-metrics` calls `register.clear()` while libp2p starts and
 * drops everything registered before that. A refused frame arrives long after,
 * so the counter registered here reaches `/metrics`.
 */
function webSocketProtocolErrorCounter(): client.Counter<string> {
  const existing = client.register.getSingleMetric(WEBSOCKET_PROTOCOL_ERRORS)
  if (existing != null) return existing as client.Counter<string>
  return new client.Counter({
    name: WEBSOCKET_PROTOCOL_ERRORS,
    help: 'Inbound WebSocket connections closed because the peer sent a frame ws refused to parse',
    labelNames: ['code'],
  })
}

/**
 * Incremented for every refused inbound WebSocket frame, logged or not, so a
 * flood stays countable while the log keeps to one line per minute
 * (`services/websocket-error-guard.ts`).
 */
export function incWebSocketProtocolError(code: string): void {
  webSocketProtocolErrorCounter().labels(code).inc()
}


/**
 * Incremented for every promise rejection nobody handled
 * (`services/unhandled-rejection-guard.ts`). The guard is on before libp2p
 * starts, so a rejection can be counted before `@libp2p/prometheus-metrics`
 * clears the registry: the counter is kept here and registered again whenever
 * it is missing from the registry, with its count.
 */
export function incUnhandledRejection(): void {
  unhandledRejectionCounter ??= new client.Counter({
    name: UNHANDLED_REJECTIONS,
    help: 'Promise rejections nobody handled; the relay logged them and kept running',
    registers: [],
  })
  if (client.register.getSingleMetric(UNHANDLED_REJECTIONS) == null) {
    client.register.registerMetric(unhandledRejectionCounter)
  }
  unhandledRejectionCounter.inc()
}

/**
 * Storage figures as Prometheus gauges (S3).
 *
 * The provider is the same cached snapshot `/pinning/stats` serves, so a scrape
 * costs nothing beyond reading it — a Prometheus instance polling every 15 s
 * must not make the relay walk its blockstore 4 times a minute.
 *
 * Registered lazily, for the same reason as
 * {@link webSocketProtocolErrorCounter}: `@libp2p/prometheus-metrics` calls
 * `register.clear()` while libp2p starts, and anything registered at import
 * time is gone by the first scrape.
 */
export type StorageMetricsSnapshot = {
  directories?: Record<string, { bytes?: number | null } | null> | null
  totalBytes?: number | null
  disk?: { totalBytes?: number | null; freeBytes?: number | null; availableBytes?: number | null } | null
  /** Values that are not finite numbers (an error string, say) are skipped. */
  pins?: Record<string, unknown> | null
  inventory?: Record<string, unknown> | null
  ageMs?: number | null
  durationMs?: number | null
}

let storageMetricsProvider: (() => StorageMetricsSnapshot | null) | null = null

/** Point the storage gauges at the relay's cached usage snapshot. */
export function setStorageMetricsProvider(provider: (() => StorageMetricsSnapshot | null) | null): void {
  storageMetricsProvider = provider
  if (provider != null) registerStorageGauges()
}

const HELD_OPEN_CLOSED = 'relay_held_open_closed_total'
const HELD_OPEN_REOPENED = 'relay_held_open_reopened_total'
const HELD_OPEN_DATABASES = 'relay_held_open_databases'

/**
 * A held-open database was closed because nobody connected follows it
 * (`reason`: `quiet`, its quiet time passed; `cap`, the cap was reached).
 * Registered on first use, as {@link webSocketProtocolErrorCounter} is.
 */
export function incHeldOpenClosed(reason: string): void {
  const existing = client.register.getSingleMetric(HELD_OPEN_CLOSED) as client.Counter<string> | undefined
  const counter =
    existing ??
    new client.Counter({
      name: HELD_OPEN_CLOSED,
      help: 'Held-open databases closed because nobody connected follows them; they stay on disk',
      labelNames: ['reason'],
    })
  counter.labels(reason).inc()
}

/** A database closed for want of a follower was opened again. */
export function incHeldOpenReopened(): void {
  const existing = client.register.getSingleMetric(HELD_OPEN_REOPENED) as client.Counter<string> | undefined
  const counter =
    existing ??
    new client.Counter({
      name: HELD_OPEN_REOPENED,
      help: 'Databases opened again after they were closed for want of a follower',
    })
  counter.inc()
}

let heldOpenProvider: (() => number) | null = null

/**
 * Point `relay_held_open_databases` at the number of databases held open now.
 * Read on the scrape, unlike `relay_pins_total{class="heldOpen"}`, which comes
 * from the cached storage snapshot and can be minutes old.
 */
export function setHeldOpenProvider(provider: (() => number) | null): void {
  heldOpenProvider = provider
  if (provider != null) registerHeldOpenGauge()
}

function registerHeldOpenGauge(): void {
  if (client.register.getSingleMetric(HELD_OPEN_DATABASES) != null) return
  new client.Gauge({
    name: HELD_OPEN_DATABASES,
    help: 'Databases the relay holds open now',
    collect() {
      this.reset()
      try {
        const value = heldOpenProvider?.()
        if (typeof value === 'number' && Number.isFinite(value)) this.set(value)
      } catch {
        // left unset
      }
    },
  })
}

function storageSnapshot(): StorageMetricsSnapshot | null {
  try {
    return storageMetricsProvider?.() ?? null
  } catch {
    return null
  }
}

const STORAGE_GAUGES = 'relay_storage_bytes'

/**
 * A figure the relay could not measure is left unset rather than reported as
 * zero: "the blockstore is empty" and "we could not read the blockstore" must
 * not look the same on a dashboard that is about to decide a quota.
 */
function setOrSkip(gauge: client.Gauge<string>, labels: Record<string, string> | null, value: unknown): void {
  if (typeof value !== 'number' || !Number.isFinite(value)) return
  if (labels == null) gauge.set(value)
  else gauge.set(labels, value)
}

let storageGaugesRegistered = false

function registerStorageGauges(): void {
  if (storageGaugesRegistered && client.register.getSingleMetric(STORAGE_GAUGES) != null) return
  storageGaugesRegistered = true
  if (client.register.getSingleMetric(STORAGE_GAUGES) != null) return

  new client.Gauge({
    name: STORAGE_GAUGES,
    help: 'Bytes on disk per relay storage directory, from the cached storage snapshot',
    labelNames: ['directory'],
    collect() {
      // Cleared first: a gauge keeps whatever was last set for a label, so a
      // directory that stopped being measurable would otherwise report its
      // last known size forever, as if it were current.
      this.reset()
      const snapshot = storageSnapshot()
      if (snapshot == null) return
      for (const [name, usage] of Object.entries(snapshot.directories ?? {})) {
        setOrSkip(this, { directory: name }, usage?.bytes)
      }
      setOrSkip(this, { directory: 'total' }, snapshot.totalBytes)
    },
  })

  new client.Gauge({
    name: 'relay_disk_bytes',
    help: 'Filesystem totals for the relay storage directory (total, free, available to an unprivileged writer)',
    labelNames: ['kind'],
    collect() {
      this.reset()
      const disk = storageSnapshot()?.disk
      if (disk == null) return
      setOrSkip(this, { kind: 'total' }, disk.totalBytes)
      setOrSkip(this, { kind: 'free' }, disk.freeBytes)
      setOrSkip(this, { kind: 'available' }, disk.availableBytes)
    },
  })

  new client.Gauge({
    name: 'relay_pins_total',
    help: 'Pin counts by class: sync history, held open, inventory records, Helia pins. They disagree by design (see pinCounts)',
    labelNames: ['class'],
    collect() {
      this.reset()
      const pins = storageSnapshot()?.pins
      if (pins == null) return
      for (const [name, value] of Object.entries(pins)) {
        setOrSkip(this, { class: name }, value)
      }
    },
  })

  new client.Gauge({
    name: 'relay_storage_inventory_total',
    help: 'Records in the persistent storage inventory, by kind',
    labelNames: ['kind'],
    collect() {
      this.reset()
      const inventory = storageSnapshot()?.inventory
      if (inventory == null) return
      for (const [name, value] of Object.entries(inventory)) {
        setOrSkip(this, { kind: name }, value)
      }
    },
  })

  // A timestamp rather than an age, so `time() - this` keeps rising on its own
  // once measurement stops. An age gauge would freeze at its last value, which
  // is the one case it exists to make visible.
  new client.Gauge({
    name: 'relay_storage_snapshot_timestamp_seconds',
    help: 'When the cached storage snapshot was taken. Alert on time() - this exceeding the refresh interval',
    collect() {
      const snapshot = storageSnapshot()
      const age = snapshot?.ageMs
      if (typeof age !== 'number' || !Number.isFinite(age)) return
      this.set((Date.now() - age) / 1000)
    },
  })

  new client.Gauge({
    name: 'relay_storage_measure_duration_seconds',
    help: 'What taking the last storage snapshot cost. The figure S4 needs to judge whether this is affordable on a 2 GB VM',
    collect() {
      const duration = storageSnapshot()?.durationMs
      if (typeof duration === 'number' && Number.isFinite(duration)) this.set(duration / 1000)
    },
  })
}

const HOST_MEMORY_GAUGE = 'relay_host_memory_bytes'

/**
 * Memory and load of the machine the relay runs on, not of the relay process
 * (that is `process_resident_memory_bytes`). On a 2 GB VM the question "is the
 * box full" is about the host: the page cache, Caddy and the bootstrap refresher
 * share it. Read from the kernel on every scrape — three cheap calls, no walk.
 *
 * `available` is `os.freemem()`, which libuv reads from `MemAvailable` on Linux:
 * memory a new allocation can get without swapping, page cache included. That is
 * the figure to alert on; `MemFree` alone looks alarming on any healthy Linux box.
 */
function registerHostGauges(): void {
  if (client.register.getSingleMetric(HOST_MEMORY_GAUGE) != null) return

  new client.Gauge({
    name: HOST_MEMORY_GAUGE,
    help: 'Memory of the host the relay runs on (total, available = MemAvailable on Linux)',
    labelNames: ['kind'],
    collect() {
      this.reset()
      setOrSkip(this, { kind: 'total' }, os.totalmem())
      setOrSkip(this, { kind: 'available' }, os.freemem())
    },
  })

  new client.Gauge({
    name: 'relay_host_load_average',
    help: 'Load average of the host over 1, 5 and 15 minutes; compare with relay_host_cpus',
    labelNames: ['period'],
    collect() {
      this.reset()
      const [one, five, fifteen] = os.loadavg()
      setOrSkip(this, { period: '1m' }, one)
      setOrSkip(this, { period: '5m' }, five)
      setOrSkip(this, { period: '15m' }, fifteen)
    },
  })

  new client.Gauge({
    name: 'relay_host_cpus',
    help: 'CPUs available to the relay, the scale for relay_host_load_average',
    collect() {
      const cpus = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length
      setOrSkip(this, null, cpus)
    },
  })
}

/**
 * Identify payload size, exported so the 8 KiB cliff in #50 is visible before
 * it is reached. The provider is set by the relay once libp2p exists; until
 * then the gauges report zero rather than guessing.
 */
let identifyPayloadProvider: (() => IdentifyPayloadSummary) | null = null

/** Point the identify gauges at a live libp2p node. */
export function setIdentifyPayloadProvider(provider: (() => IdentifyPayloadSummary) | null): void {
  identifyPayloadProvider = provider
}

const identifyGaugeValue = (pick: (summary: IdentifyPayloadSummary) => number): number => {
  try {
    const summary = identifyPayloadProvider?.()
    return summary ? pick(summary) : 0
  } catch {
    return 0
  }
}

new client.Gauge({
  name: 'relay_identify_payload_bytes',
  help: 'Estimated size of this relay\'s identify response. Clients drop the whole message above their maxMessageSize (8192 by default)',
  collect() {
    this.set(identifyGaugeValue((s) => s.estimatedBytes))
  },
})

new client.Gauge({
  name: 'relay_identify_payload_limit_bytes',
  help: 'The client-side identify limit this relay is measured against',
  collect() {
    this.set(identifyGaugeValue((s) => s.limitBytes))
  },
})

new client.Gauge({
  name: 'relay_identify_protocols_total',
  help: 'Protocols the registrar announces through identify',
  collect() {
    this.set(identifyGaugeValue((s) => s.protocolCount))
  },
})

new client.Gauge({
  name: 'relay_identify_orbitdb_heads_protocols_total',
  help: 'The /orbitdb/heads/* subset of announced protocols — one per open database (#51)',
  collect() {
    this.set(identifyGaugeValue((s) => s.orbitdbHeadsProtocolCount))
  },
})

function isPublicAddress(addr: string): boolean {
  if (!addr) return false
  if (addr.includes('/ip4/127.')) return false
  if (addr.includes('/ip4/10.')) return false
  if (addr.includes('/ip4/192.168.')) return false
  const m = addr.match(/\/ip4\/172\.(\d+)\./)
  if (m) {
    const octet = Number(m[1])
    if (octet >= 16 && octet <= 31) return false
  }
  if (addr.includes('/ip6/::1')) return false
  if (addr.includes('/ip6/fc') || addr.includes('/ip6/fd')) return false
  return true
}

function prioritizeAddresses(addrs: string[]): string[] {
  return [...addrs].sort((a, b) => {
    const aPublic = isPublicAddress(a)
    const bPublic = isPublicAddress(b)
    if (aPublic !== bPublic) return aPublic ? -1 : 1
    return a.localeCompare(b)
  })
}

/** `*.${zone}` is the AutoTLS wildcard; this helper derives the serving zone from the relay peer id. */
export function autoTlsServingZoneFromPeerId(peerId: Libp2pLike['peerId']): string | null {
  if (!peerId || typeof peerId.toCID !== 'function') return null
  try {
    const cid = peerId.toCID()
    if (!cid?.bytes) return null
    return `${base36.encode(cid.bytes)}.libp2p.direct`
  } catch {
    return null
  }
}

function readMetricsHttpsEnabled(): boolean {
  const v = process.env.METRICS_HTTPS_ENABLED?.trim().toLowerCase()
  return v === '1' || v === 'true'
}

function readMetricsHttpsPort(): number {
  const raw = process.env.METRICS_HTTPS_PORT?.trim()
  if (raw !== undefined && raw !== '') {
    const n = Number(raw)
    return Number.isFinite(n) ? n : 9443
  }
  return 9443
}
function readOptionalPortEnvVar(name: string): number | null {
  const raw = process.env[name]?.trim()
  if (!raw) return null
  const value = Number(raw)
  if (!Number.isFinite(value) || value < 1 || value > 65535) return null
  return value
}

function ipv6AutoTlsHost(ipv6: string, zone: string): string {
  let subdomain = ipv6.replace(/:/g, '-')
  if (subdomain.startsWith('-')) {
    subdomain = `0${subdomain}`
  }
  if (subdomain.endsWith('-')) {
    subdomain = `${subdomain}0`
  }
  return `${subdomain}.${zone}`
}

function metricsHttpsHost(autoTlsZone: string | null): string | null {
  const configuredHost = process.env.METRICS_HTTPS_PUBLIC_HOST?.trim()
  if (configuredHost) return configuredHost
  if (!autoTlsZone) return null

  const publicIpv4 = process.env.PUBLIC_IPV4?.trim()
  if (publicIpv4) {
    return `${publicIpv4.replace(/\./g, '-')}.${autoTlsZone}`
  }

  const publicIpv6 = process.env.PUBLIC_IPV6?.trim()
  if (publicIpv6) {
    return ipv6AutoTlsHost(publicIpv6, autoTlsZone)
  }

  return `metrics.${autoTlsZone}`
}

function metricsHttpsPayload(listening: boolean, tlsPort: number | null, autoTlsZone: string | null) {
  const enabled = readMetricsHttpsEnabled()
  const configuredPort = readMetricsHttpsPort()
  const internalPort = enabled ? (listening && tlsPort != null ? tlsPort : configuredPort) : null
  const externalPort = enabled ? (readOptionalPortEnvVar('EXTERNAL_METRICS_HTTPS_PORT') ?? internalPort) : null
  const host = enabled ? metricsHttpsHost(autoTlsZone) : null
  let exampleUrl: string | null = null
  if (enabled && host && externalPort != null) {
    exampleUrl = `https://${host}:${externalPort}/health`
  }
  let internalExampleUrl: string | null = null
  if (enabled && host && internalPort != null) {
    internalExampleUrl = `https://${host}:${internalPort}/health`
  }
  return {
    enabled,
    listening,
    port: internalPort,
    internalPort,
    externalPort,
    host,
    exampleUrl,
    internalExampleUrl,
  }
}

/** `*` or comma-separated exact origins (scheme+host+port). See `METRICS_CORS_ORIGIN`. */
type CorsOriginConfig = '*' | string[]

function readCorsOriginConfig(): CorsOriginConfig {
  const raw = process.env.METRICS_CORS_ORIGIN?.trim()
  if (!raw || raw === '*') return '*'
  const list = raw
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean)
  return list.length > 0 ? list : '*'
}

/**
 * Cross-origin browser access (dashboards, dev servers). Sets headers for preflight and responses.
 * `METRICS_CORS_ORIGIN=*` (default) allows any origin. Use a comma-separated allowlist for production.
 */
function applyCorsHeaders(req: http.IncomingMessage, res: http.ServerResponse, config: CorsOriginConfig) {
  const requestOrigin = req.headers.origin
  let allowOrigin: string | undefined
  if (config === '*') {
    allowOrigin = '*'
  } else if (requestOrigin && config.includes(requestOrigin)) {
    allowOrigin = requestOrigin
    res.setHeader('Vary', 'Origin')
  }

  if (allowOrigin) {
    res.setHeader('Access-Control-Allow-Origin', allowOrigin)
  }

  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS, HEAD')
  res.setHeader(
    'Access-Control-Allow-Headers',
    process.env.METRICS_CORS_ALLOW_HEADERS?.trim() || 'Content-Type, Authorization',
  )
  res.setHeader('Access-Control-Max-Age', process.env.METRICS_CORS_MAX_AGE?.trim() || '86400')
}

export class MetricsServer {
  server: http.Server | null
  tlsServer: https.Server | null
  startPromise: Promise<http.Server | null> | null
  tlsStartPromise: Promise<https.Server | null> | null
  private tlsApplyChain: Promise<void>
  private detachAutoTls: (() => void) | null
  options: MetricsServerOptions

  constructor(options: MetricsServerOptions = {}) {
    this.server = null
    this.tlsServer = null
    this.startPromise = null
    this.tlsStartPromise = null
    this.tlsApplyChain = Promise.resolve()
    this.detachAutoTls = null
    this.options = options

    if (!metricsInstance) {
      metricsInstance = this
    }

    if (options.getLibp2p) {
      metricsInstance.options.getLibp2p = options.getLibp2p
    }
    if (options.pinning) {
      metricsInstance.options.pinning = options.pinning
    }

    return metricsInstance
  }

  async getMetrics() {
    // `register.clear()` during libp2p start drops whatever was registered
    // before it, so the storage gauges are (re-)registered here, on the scrape
    // itself, rather than once at wiring time.
    if (storageMetricsProvider != null) registerStorageGauges()
    if (heldOpenProvider != null) registerHeldOpenGauge()
    restoreModuleMetrics()
    registerHostGauges()
    return await client.register.metrics()
  }

  private getLibp2p(): Libp2pLike | null {
    try {
      return this.options.getLibp2p?.() || null
    } catch {
      return null
    }
  }

  private ensureDefaultMetrics() {
    if (!defaultMetricsInitialized && !client.register.getSingleMetric('process_cpu_user_seconds_total')) {
      client.collectDefaultMetrics()
      defaultMetricsInitialized = true
    }
  }

  /**
   * When `METRICS_HTTPS_ENABLED` is set, subscribe to libp2p AutoTLS `certificate:*` events and reuse PEM material
   * for a second listener (see `METRICS_HTTPS_PORT`). Call after `start()`.
   */
  attachAutoTlsFromLibp2p(libp2p: {
    addEventListener: (type: string, fn: (ev: Event) => void) => void
    removeEventListener: (type: string, fn: (ev: Event) => void) => void
    services?: { autoTLS?: { certificate?: { key?: string; cert?: string } } }
  }): void {
    if (this.detachAutoTls) {
      this.detachAutoTls()
      this.detachAutoTls = null
    }

    const onCert = (ev: Event) => {
      const detail = (ev as CustomEvent<{ key?: string; cert?: string }>).detail
      if (detail?.key && detail?.cert) {
        this.applyAutoTlsPem({ key: detail.key, cert: detail.cert })
      }
    }

    libp2p.addEventListener('certificate:provision', onCert)
    libp2p.addEventListener('certificate:renew', onCert)

    this.detachAutoTls = () => {
      libp2p.removeEventListener('certificate:provision', onCert)
      libp2p.removeEventListener('certificate:renew', onCert)
    }

    const existing = libp2p.services?.autoTLS?.certificate
    if (existing?.key && existing?.cert) {
      this.applyAutoTlsPem({ key: existing.key, cert: existing.cert })
    }
  }

  /** Serialized application of PEM material (listen or `setSecureContext` on renewal). */
  applyAutoTlsPem(tls: { key: string; cert: string }): void {
    if (!readMetricsHttpsEnabled()) return
    if (process.env.METRICS_DISABLED === 'true' || process.env.METRICS_DISABLED === '1') return

    this.tlsApplyChain = this.tlsApplyChain
      .then(async () => {
        this.ensureDefaultMetrics()
        const desiredPort = readMetricsHttpsPort()

        if (this.tlsServer) {
          this.tlsServer.setSecureContext(tls)
          log('Metrics HTTPS: TLS context updated (renewal)')
          return
        }

        if (this.tlsStartPromise) {
          await this.tlsStartPromise
          const bound = this.tlsServer as https.Server | null
          if (bound != null) {
            bound.setSecureContext(tls)
            log('Metrics HTTPS: TLS context updated after listen')
          }
          return
        }

        // Same routes over HTTPS, so the same gate. This listener is reachable
        // from outside by design (AutoTLS), which is exactly the case the
        // loopback default is there to cover.
        const handler = this.createMetricsRequestListener(operatorAuthFromEnv())

        const listen = (p: number): Promise<https.Server | null> =>
          new Promise((resolve) => {
            const server = https.createServer(tls, handler)
            server.on('error', (err: any) => {
              if (err?.code === 'EADDRINUSE' && p !== 0) {
                log(`Metrics HTTPS port ${p} in use; retrying on an ephemeral port`)
                listen(0).then(resolve)
                return
              }
              log('Metrics HTTPS server failed to start:', err?.message || err)
              resolve(null)
            })
            // All interfaces on purpose: this listener exists to be reached with
            // the AutoTLS certificate's public name, and it is opt-in. The route
            // switches (http-exposure-env.ts) still apply to it.
            server.listen(p, () => resolve(server))
          })

        this.tlsStartPromise = listen(Number.isFinite(desiredPort) ? desiredPort : 9443).then((srv) => {
          this.tlsServer = srv
          this.tlsStartPromise = null
          if (srv) {
            log('Metrics HTTPS listening (AutoTLS certificate)')
          }
          return srv
        })

        await this.tlsStartPromise
      })
      .catch((e: unknown) => {
        log('Metrics HTTPS error: %s', e instanceof Error ? e.message : String(e))
      })
  }

  private createMetricsRequestListener(operatorAuth: OperatorAuthConfig) {
    const corsConfig = readCorsOriginConfig()
    const pinningHandler = createPinningHttpRequestHandler({
      operatorAuth,
      getLibp2p: () => this.getLibp2p(),
      pinning: this.options.pinning,
      getHelia: this.options.getHelia,
      syncTimeoutMs:
        this.options.pinningHttp?.syncTimeoutMs ?? Number(process.env.RELAY_PINNING_SYNC_TIMEOUT_MS || 120_000),
      ipfsGateway: {
        enabled: this.options.pinningHttp?.enabled ?? true,
        fallbackMode: this.options.pinningHttp?.fallbackMode ?? 'pinned-first-network-fallback',
        catTimeoutMs:
          this.options.pinningHttp?.catTimeoutMs ?? Number(process.env.RELAY_IPFS_CAT_TIMEOUT_MS || 120_000),
      },
      cors: {
        origin: corsConfig,
        allowHeaders: (process.env.METRICS_CORS_ALLOW_HEADERS?.trim() || 'Content-Type, Authorization')
          .split(',')
          .map((value) => value.trim())
          .filter(Boolean),
        maxAgeSeconds: Number(process.env.METRICS_CORS_MAX_AGE?.trim() || '86400'),
      },
      getMetricsHttpsInfo: () => {
        const libp2p = this.getLibp2p()
        const tlsListening = Boolean(this.tlsServer?.listening)
        const tlsAddress = this.tlsServer?.address()
        const tlsPort =
          tlsListening && tlsAddress && typeof tlsAddress === 'object' && 'port' in tlsAddress
            ? (tlsAddress as { port: number }).port
            : null
        const zone = autoTlsServingZoneFromPeerId(libp2p?.peerId)
        return {
          autoTlsServingZone: zone,
          ...metricsHttpsPayload(tlsListening, tlsPort, zone),
        }
      },
    })

    return async (req: http.IncomingMessage, res: http.ServerResponse) => {
      try {
        const pathname = (req.url || '/').split('?')[0] || '/'
        if (pathname !== '/metrics') {
          await pinningHandler(req, res)
          if (res.writableEnded || res.destroyed) return
        }

        if (pathname === '/metrics') {
          // `/metrics` is served here rather than by the pinning handler, so
          // the operator gate has to be applied here too.
          const decision = authorizeRoute(
            routeClassOf(pathname),
            {
              remoteAddress: req.socket?.remoteAddress,
              authorization: req.headers.authorization,
              forwardedFor: req.headers['x-forwarded-for'],
            },
            operatorAuth,
          )
          if (!decision.allowed) {
            if (decision.challenge) res.setHeader('WWW-Authenticate', 'Bearer realm="orbitdb-relay"')
            res.statusCode = decision.status
            res.setHeader('Content-Type', 'application/json')
            res.end(JSON.stringify({ ok: false, code: decision.code, error: decision.message }))
            return
          }
          res.setHeader('Content-Type', client.register.contentType)
          res.end(await this.getMetrics())
          return
        }

        res.statusCode = 404
        res.end('Not found')
      } catch (error: any) {
        log('Metrics request failed: %s', error?.stack || error?.message || String(error))
        if (res.writableEnded || res.destroyed) return
        res.statusCode = 500
        res.setHeader('Content-Type', 'application/json')
        res.end(JSON.stringify({ error: 'Internal server error' }))
      }
    }
  }

  start(port: number | string = process.env.METRICS_PORT || 9090) {
    if (process.env.METRICS_DISABLED === 'true' || process.env.METRICS_DISABLED === '1') {
      log('Metrics server disabled (METRICS_DISABLED)')
      return null
    }

    if (this.server) return Promise.resolve(this.server)
    if (this.startPromise) return this.startPromise

    this.ensureDefaultMetrics()

    const desiredPort = typeof port === 'string' ? Number(port) : port
    // Loopback unless METRICS_HOST names another address: the routes are
    // unauthenticated, so a proxy in front decides what reaches them.
    const host = httpListenHostFromEnv()

    // Read once: the startup log below must describe the gate that is actually
    // enforced, and an EADDRINUSE retry recreates the listener.
    const operatorAuth = operatorAuthFromEnv()
    const createServer = () => http.createServer(this.createMetricsRequestListener(operatorAuth))

    const listen = (p: number): Promise<http.Server | null> =>
      new Promise((resolve) => {
        const server = createServer()
        server.on('error', (err: any) => {
          if (err?.code === 'EADDRINUSE' && p !== 0) {
            log(`Metrics port ${p} in use; retrying on an ephemeral port`)
            listen(0).then(resolve)
            return
          }
          log('Metrics server failed to start:', err?.message || err)
          resolve(null)
        })

        server.listen(p, host, () => resolve(server))
      })

    this.startPromise = listen(Number.isFinite(desiredPort) ? desiredPort : 9090).then((server) => {
      this.server = server
      this.startPromise = null
      // The gate's state belongs in the log: which routes answer whom is not
      // visible from the outside, and getting it wrong publishes the inventory.
      log(describeOperatorAuth(operatorAuth))
      return server
    })

    return this.startPromise
  }

  trackSync(type: string, status = 'success') {
    syncCounter.labels(type, status).inc()
  }

  startSyncTimer(type: string) {
    return syncDurationHistogram.startTimer({ type })
  }

  async stop() {
    if (this.startPromise) {
      await this.startPromise
    }
    if (this.tlsStartPromise) {
      await this.tlsStartPromise
    }

    if (this.detachAutoTls) {
      try {
        this.detachAutoTls()
      } catch {
        // ignore
      }
      this.detachAutoTls = null
    }

    if (this.tlsServer) {
      await new Promise<void>((resolve) => {
        this.tlsServer?.close(() => resolve())
      })
      this.tlsServer = null
    }

    if (!this.server) return

    await new Promise<void>((resolve) => {
      this.server?.close(() => resolve())
    })
    this.server = null
  }
}
