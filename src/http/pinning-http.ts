import http from 'http'
import https from 'https'
import { unixfs } from '@helia/unixfs'
import { CID } from 'multiformats/cid'

import { RELAY_VERSION } from '../version.js'
import { summariseRelayIdentifyPayload } from '../services/identify-payload.js'
import { type ClientLimiter, clientIp, createClientLimiter, httpLimitsFromEnv } from '../services/client-limits.js'
import { redactLastRecord } from '../config/pinning-exposure-env.js'
import { isCidText, isDatabaseAddress } from '../services/database-address.js'
import {
  DEFAULT_HTTP_HOST,
  type HttpRouteSwitches,
  httpRouteSwitchesFromEnv,
} from '../config/http-exposure-env.js'
import {
  type OperatorAuthConfig,
  authorizeRoute,
  operatorAuthFromEnv,
  routeClassOf,
} from '../config/operator-auth-env.js'
import type { PinningHttpHandlers } from '../services/metrics.js'
import { OperatorJobError, type OperatorCaller, type OperatorJobs } from '../services/operator-jobs.js'
import {
  enrichBrowserTransportCerthash,
  filterAnnounceAddresses,
  isDeployedMode,
  isPublicAddress,
} from '../config/announce-addresses.js'

// Re-exported: the certhash behaviour has a test that imports it from here.
export { enrichBrowserTransportCerthash }

export type Libp2pLike = {
  peerId?: { toString: () => string; toCID?: () => { bytes: Uint8Array } }
  getMultiaddrs?: () => Array<{ bytes?: Uint8Array; toString: () => string }>
  getConnections?: () => unknown[]
  getProtocols?: () => string[]
}

type HeliaLike = any

export type PinningHttpFallbackMode = 'pinned-only' | 'pinned-first-network-fallback'

export type PinningHttpRequestHandlerOptions = {
  getLibp2p?: () => Libp2pLike | null
  pinning?: PinningHttpHandlers
  getHelia?: () => HeliaLike | null
  /** Overrides {@link DEFAULT_SYNC_TIMEOUT_MS} for `POST /pinning/sync`. */
  syncTimeoutMs?: number
  ipfsGateway?: {
    enabled?: boolean
    fallbackMode?: PinningHttpFallbackMode
    catTimeoutMs?: number
  }
  cors?: {
    origin?: '*' | string[]
    allowHeaders?: string[]
    maxAgeSeconds?: number
  }
  getMetricsHttpsInfo?: () => Record<string, unknown> | null
  /** Per client, for the routes that do work on request; from the environment when not given. */
  clientLimiter?: ClientLimiter
  /**
   * Which routes are served; each one not given comes from the environment
   * ({@link httpRouteSwitchesFromEnv}). The full database listing is off by default.
   */
  routes?: Partial<HttpRouteSwitches>
  /** The operator gate; from the environment when not given. */
  operatorAuth?: OperatorAuthConfig
}

export type JsonErrorCode =
  | 'too_many_requests'
  | 'bad_request'
  | 'invalid_json'
  | 'missing_db_address'
  | 'missing_entry_hash'
  | 'invalid_entry_hash'
  | 'not_implemented'
  | 'database_not_found'
  | 'sync_failed'
  | 'sync_timeout'
  | 'invalid_cid'
  | 'invalid_path_encoding'
  | 'directory_path_required'
  | 'ipfs_unavailable'
  | 'content_not_found'
  | 'gateway_timeout'
  | 'internal_error'
  | 'route_disabled'
  | 'operator_route_local_only'
  | 'operator_auth_required'
  | 'operator_auth_invalid'
  | 'unknown_inventory'
  | 'inventory_unavailable'
  | 'storage_full'
  | 'database_removed'
  | 'invalid_address'
  | 'job_not_found'
  | 'operator_jobs_unavailable'

const MAX_JSON_BODY_BYTES = 16_384
const DEFAULT_CAT_TIMEOUT_MS = 120_000
/**
 * How long `POST /pinning/sync` waits before answering "still working".
 *
 * Without a bound the request simply hangs when a database cannot be synced,
 * and a caller cannot tell slow from stuck. `orbit-blog` had to work around
 * that with a 10 s client-side abort and a detached promise.
 */
const DEFAULT_SYNC_TIMEOUT_MS = 120_000

/** Sentinel for a sync that is still running when we stop waiting for it. */
const SYNC_TIMED_OUT = Symbol('sync_timed_out')

function pathnameOnly(urlValue: string | undefined): string {
  return (urlValue ?? '/').split('?')[0] || '/'
}

function firstSearchParam(reqUrl: string | undefined, names: string[]): string {
  const url = new URL(reqUrl || '/', 'http://pinning.local')
  for (const name of names) {
    const value = url.searchParams.get(name)
    if (value != null && value.trim() !== '') return value.trim()
  }
  return ''
}

/**
 * Read `cursor` and `limit` for an inventory listing.
 *
 * A bad `limit` is ignored rather than refused: the inventory clamps it to its
 * own maximum anyway, and an operator paging through records should not have a
 * request fail over a typo in a query string.
 */
function readInventoryPageParams(reqUrl: string | undefined): { cursor?: string; limit?: number } {
  const cursor = firstSearchParam(reqUrl, ['cursor'])
  const rawLimit = firstSearchParam(reqUrl, ['limit'])
  const limit = Number(rawLimit)
  return {
    ...(cursor !== '' ? { cursor } : {}),
    ...(rawLimit !== '' && Number.isFinite(limit) && limit > 0 ? { limit: Math.trunc(limit) } : {}),
  }
}

function prioritizeAddresses(addrs: string[]): string[] {
  return [...addrs].sort((a, b) => {
    const aPublic = isPublicAddress(a)
    const bPublic = isPublicAddress(b)
    if (aPublic !== bPublic) return aPublic ? -1 : 1
    return a.localeCompare(b)
  })
}

/**
 * Browsers can only dial webrtc-direct/webtransport addresses that carry the
 * listener's certificate hash — the /certhash/ component IS the connection's
 * authentication. The synthesized external announce addresses (appendAnnounce
 * from the guest configure script: public IP + mapped port) are certhash-less
 * strings that libp2p passes through verbatim whenever the webrtc listener
 * did not come up (observed on Aleph VMs: no webrtc listen addresses at all,
 * not even loopback). Advertising them poisons bootstrap registrations with
 * undialable addresses and trips the deploy pipeline's certhash verification.
 *
 * Enrich-or-drop: graft the certhash suffix from a real listener address of
 * the same transport onto bare entries; when no certhash exists anywhere,
 * drop the bare entries instead of advertising them.
 */
function applyCorsHeaders(req: http.IncomingMessage, res: http.ServerResponse, config: PinningHttpRequestHandlerOptions['cors']) {
  const originConfig = config?.origin ?? '*'
  const requestOrigin = req.headers.origin
  let allowOrigin: string | undefined
  if (originConfig === '*') {
    allowOrigin = '*'
  } else if (requestOrigin && originConfig.includes(requestOrigin)) {
    allowOrigin = requestOrigin
    res.setHeader('Vary', 'Origin')
  }
  if (allowOrigin) {
    res.setHeader('Access-Control-Allow-Origin', allowOrigin)
  }
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS, HEAD')
  res.setHeader(
    'Access-Control-Allow-Headers',
    (config?.allowHeaders && config.allowHeaders.length > 0
      ? config.allowHeaders.join(', ')
      : 'Content-Type, Authorization'),
  )
  res.setHeader('Access-Control-Max-Age', String(config?.maxAgeSeconds ?? 86400))
}

function sendJson(res: http.ServerResponse, status: number, body: Record<string, unknown>): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json')
  res.end(JSON.stringify(body))
}

function sendError(res: http.ServerResponse, status: number, code: JsonErrorCode, error: string): void {
  sendJson(res, status, { ok: false, code, error })
}

async function readJsonBody(req: http.IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = []
  let total = 0
  for await (const chunk of req) {
    const buf = chunk as Buffer
    total += buf.length
    if (total > MAX_JSON_BODY_BYTES) {
      throw new Error('body too large')
    }
    chunks.push(buf)
  }
  if (chunks.length === 0) return {}
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8')) as unknown
  } catch {
    const error = new Error('Invalid JSON body')
    ;(error as Error & { code?: string }).code = 'invalid_json'
    throw error
  }
}

type ParsedIpfsRequest =
  | { handled: false }
  | { handled: true; ok: false; status: number; code: JsonErrorCode; error: string }
  | { handled: true; ok: true; cidStr: string; pathWithin?: string }

function parseIpfsRequest(req: Pick<http.IncomingMessage, 'method' | 'url'>): ParsedIpfsRequest {
  if (req.method !== 'GET') return { handled: false }
  const pathname = pathnameOnly(req.url)
  if (!pathname.startsWith('/ipfs/')) return { handled: false }
  let parts: string[]
  try {
    parts = pathname
      .slice('/ipfs/'.length)
      .split('/')
      .filter((part) => part.length > 0)
      .map((part) => decodeURIComponent(part))
  } catch {
    return { handled: true, ok: false, status: 400, code: 'invalid_path_encoding', error: 'Invalid path encoding' }
  }
  if (parts.length === 0) {
    return { handled: true, ok: false, status: 400, code: 'bad_request', error: 'Missing CID' }
  }
  // Bounded before anything parses it: a longer text is no CID.
  if (!isCidText(parts[0])) {
    return { handled: true, ok: false, status: 400, code: 'invalid_cid', error: 'Invalid CID' }
  }
  return {
    handled: true,
    ok: true,
    cidStr: parts[0],
    pathWithin: parts.length > 1 ? parts.slice(1).join('/') : undefined,
  }
}

async function streamNetworkFallback(
  res: http.ServerResponse,
  helia: HeliaLike,
  parsed: Extract<ParsedIpfsRequest, { handled: true; ok: true }>,
  timeoutMs: number,
): Promise<void> {
  let cid: CID
  try {
    cid = CID.parse(parsed.cidStr)
  } catch {
    sendError(res, 400, 'invalid_cid', 'Invalid CID')
    return
  }
  const controller = new AbortController()
  const timeout = setTimeout(() => controller.abort(new Error('gateway timeout')), timeoutMs)
  const fsApi = unixfs(helia)
  const opts = {
    signal: controller.signal,
    ...(parsed.pathWithin ? { path: parsed.pathWithin } : {}),
  }
  try {
    const stat = await fsApi.stat(cid, opts)
    if (stat.type === 'directory') {
      sendError(res, 400, 'directory_path_required', 'Directory download is not supported; specify a file path under the CID')
      return
    }
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/octet-stream')
    res.setHeader('Cache-Control', 'private, no-store')
    for await (const chunk of fsApi.cat(cid, opts)) {
      if (!res.write(chunk)) {
        await new Promise<void>((resolve, reject) => {
          res.once('drain', resolve)
          res.once('error', reject)
        })
      }
    }
    res.end()
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    if (message.toLowerCase().includes('abort')) {
      sendError(res, 504, 'gateway_timeout', 'Timed out while fetching CID over libp2p')
      return
    }
    if ((error as { code?: string } | null)?.code === 'ERR_STORAGE_FULL' || message.includes('relay storage is full')) {
      if (!res.headersSent) {
        sendError(res, 507, 'storage_full', 'The relay storage is full; content not held here is not fetched')
      } else {
        res.destroy()
      }
      return
    }
    if (
      message.includes('ERR_NOT_FOUND') ||
      message.toLowerCase().includes('not found') ||
      message.toLowerCase().includes('missing block') ||
      message.toLowerCase().includes('no links named')
    ) {
      sendError(res, 404, 'content_not_found', 'Content not found on relay or network')
      return
    }
    if (!res.headersSent) {
      sendError(res, 502, 'internal_error', message)
    } else {
      try {
        res.destroy(error instanceof Error ? error : undefined)
      } catch {
        // ignore
      }
    }
  } finally {
    clearTimeout(timeout)
  }
}

/** The routes that do work on request: limited per client. */
export function doesWorkOnRequest(pathname: string): boolean {
  return pathname === '/pinning/sync' || pathname === '/pinning/has-entry' || pathname.startsWith('/ipfs/')
}

export function isManagedPinningHttpPath(pathname: string): boolean {
  return (
    pathname === '/health' ||
    pathname === '/multiaddrs' ||
    pathname === '/pinning/stats' ||
    pathname === '/pinning/databases' ||
    pathname === '/pinning/inventory/databases' ||
    pathname === '/pinning/inventory/media' ||
    pathname === '/pinning/sync' ||
    pathname === '/pinning/has-entry' ||
    pathname.startsWith('/ipfs/')
  )
}

function definedOnly<T extends object>(value: Partial<T> | undefined): Partial<T> {
  if (value == null) return {}
  return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined)) as Partial<T>
}

/**
 * Whether the request is for a route switched off on this relay.
 *
 * The full listing is recognised the way the handler reads its filter
 * ({@link firstSearchParam}): no non-empty `address` or `dbAddress` means
 * every database.
 */
function isDisabledRoute(
  pathname: string,
  req: Pick<http.IncomingMessage, 'method' | 'url'>,
  routes: HttpRouteSwitches,
  ipfsGatewayEnabled: boolean,
): boolean {
  if (pathname === '/pinning/databases' && req.method === 'GET') {
    return !routes.fullDatabaseListing && firstSearchParam(req.url, ['address', 'dbAddress']) === ''
  }
  if (pathname === '/pinning/sync') return !routes.sync
  if (pathname === '/pinning/has-entry') return !routes.hasEntry
  if (pathname.startsWith('/ipfs/')) return !ipfsGatewayEnabled
  return false
}

/**
 * Answer the request when the operator gate refuses it.
 *
 * @returns true when a refusal was sent and the caller must stop
 */
function applyOperatorGate(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  pathname: string,
  config: OperatorAuthConfig,
): boolean {
  const decision = authorizeRoute(
    routeClassOf(pathname, {
      addressFiltered: firstSearchParam(req.url, ['address', 'dbAddress']) !== '',
    }),
    {
      remoteAddress: req.socket?.remoteAddress,
      authorization: req.headers.authorization,
      forwardedFor: req.headers['x-forwarded-for'],
    },
    config,
  )
  if (decision.allowed) return false
  if (decision.challenge) res.setHeader('WWW-Authenticate', 'Bearer realm="orbitdb-relay"')
  sendError(res, decision.status, decision.code as JsonErrorCode, decision.message)
  return true
}

export function createPinningHttpRequestHandler(options: PinningHttpRequestHandlerOptions = {}) {
  const fallbackMode = options.ipfsGateway?.fallbackMode ?? 'pinned-first-network-fallback'
  const catTimeoutMs = Number.isFinite(options.ipfsGateway?.catTimeoutMs)
    ? Math.max(1, Math.trunc(options.ipfsGateway?.catTimeoutMs as number))
    : DEFAULT_CAT_TIMEOUT_MS
  const syncTimeoutMs = Number.isFinite(options.syncTimeoutMs)
    ? Math.max(1, Math.trunc(options.syncTimeoutMs as number))
    : DEFAULT_SYNC_TIMEOUT_MS

  const withSyncTimeout = async <T>(work: Promise<T>): Promise<T | typeof SYNC_TIMED_OUT> => {
    // The work outlives the race when it times out; keep its rejection handled.
    work.catch(() => {})
    let timer: ReturnType<typeof setTimeout> | undefined
    const expiry = new Promise<typeof SYNC_TIMED_OUT>((resolve) => {
      timer = setTimeout(() => resolve(SYNC_TIMED_OUT), syncTimeoutMs)
      timer.unref?.()
    })
    try {
      return await Promise.race([work, expiry])
    } finally {
      if (timer !== undefined) clearTimeout(timer)
    }
  }

  const clientLimiter = options.clientLimiter ?? createClientLimiter(httpLimitsFromEnv())
  const routes: HttpRouteSwitches = { ...httpRouteSwitchesFromEnv(), ...definedOnly(options.routes) }
  const operatorAuth = options.operatorAuth ?? operatorAuthFromEnv()
  const ipfsGatewayEnabled = routes.ipfsGateway && options.ipfsGateway?.enabled !== false

  return async (req: http.IncomingMessage, res: http.ServerResponse): Promise<void> => {
    applyCorsHeaders(req, res, options.cors)

    if (req.method === 'OPTIONS') {
      res.statusCode = 204
      res.end()
      return
    }

    const pathname = pathnameOnly(req.url)
    const pinning = options.pinning

    // A route this relay does not serve answers like one that does not exist,
    // before it can take a client's slot or do any work.
    if (isDisabledRoute(pathname, req, routes, ipfsGatewayEnabled)) {
      sendError(res, 404, 'route_disabled', 'This route is not served by this relay')
      return
    }

    // Operator data and admin actions are gated before the request can take a
    // client's slot or do any work. This runs after the disabled-route answer
    // above so a route this relay does not serve looks absent to everybody,
    // authenticated or not.
    const denial = applyOperatorGate(req, res, pathname, operatorAuth)
    if (denial) return

    // What makes the relay work – a sync, a lookup, content fetched over the
    // network – is limited per client, by its own IP behind the proxy too.
    if (doesWorkOnRequest(pathname)) {
      const slot = clientLimiter.acquire(clientIp(req.socket?.remoteAddress, req.headers['x-forwarded-for']))
      if (!slot) {
        res.setHeader('Retry-After', '10')
        sendError(res, 429, 'too_many_requests', 'Too many requests from this client; try again later')
        return
      }
      res.once('close', slot.release)
    }

    if (pathname === '/health' && req.method === 'GET') {
      const libp2p = options.getLibp2p?.() ?? null
      const connections = libp2p?.getConnections?.() || []
      const multiaddrs = (libp2p?.getMultiaddrs?.() || []).map((ma) => ma.toString())
      const metricsHttpsInfo = options.getMetricsHttpsInfo?.() ?? null
      sendJson(res, 200, {
        status: 'ok',
        version: RELAY_VERSION,
        peerId: libp2p?.peerId?.toString?.() || null,
        connections: { active: connections.length },
        multiaddrs: multiaddrs.length,
        // How close identify is to the size at which clients drop it whole (#50).
        identify: summariseRelayIdentifyPayload(libp2p),
        autoTlsServingZone:
          metricsHttpsInfo != null && 'autoTlsServingZone' in metricsHttpsInfo
            ? (metricsHttpsInfo.autoTlsServingZone as string | null)
            : null,
        metricsHttps: metricsHttpsInfo,
        timestamp: new Date().toISOString(),
      })
      return
    }

     if (pathname === '/multiaddrs' && req.method === 'GET') {
       const libp2p = options.getLibp2p?.() ?? null
       
       const allRaw = (libp2p?.getMultiaddrs?.() || []).map((ma) => ma.toString())
       // Exactly what the address manager announces, so this endpoint and the
       // peer-facing list cannot drift apart again (#48).
       const all = prioritizeAddresses(filterAnnounceAddresses(allRaw))
       
       const byTransport = {
         webrtc: all.filter((ma) => ma.includes('/webrtc')),
         tcp: all.filter((ma) => ma.includes('/tcp/') && !ma.includes('/ws')),
         websocket: all.filter((ma) => ma.includes('/ws')),
       }
       const metricsHttpsInfo = options.getMetricsHttpsInfo?.() ?? null
       sendJson(res, 200, {
         version: RELAY_VERSION,
         peerId: libp2p?.peerId?.toString?.() || null,
         all,
         byTransport,
         best: {
           webrtc: byTransport.webrtc[0] || null,
           websocket: byTransport.websocket[0] || null,
           tcp: byTransport.tcp[0] || null,
         },
         autoTlsServingZone:
           metricsHttpsInfo != null && 'autoTlsServingZone' in metricsHttpsInfo
             ? (metricsHttpsInfo.autoTlsServingZone as string | null)
             : null,
         metricsHttps: metricsHttpsInfo,
         timestamp: new Date().toISOString(),
         // Include mode info for debugging
         deployedMode: isDeployedMode,
       })
       return
     }

    if (pinning && pathname === '/pinning/stats' && req.method === 'GET') {
      sendJson(res, 200, pinning.getStats())
      return
    }

    if (pinning && pathname.startsWith('/pinning/inventory/') && req.method === 'GET') {
      const which = pathname.slice('/pinning/inventory/'.length)
      if (which !== 'databases' && which !== 'media') {
        sendError(res, 404, 'unknown_inventory', `Unknown inventory listing: ${which}`)
        return
      }
      const handler = which === 'databases' ? pinning.getInventoryDatabases : pinning.getInventoryMedia
      if (!handler) {
        // An older handler set, embedded by a host that predates S3. Same
        // contract as `/pinning/has-entry`: 501, not a 404 that would read as
        // "this relay has no such inventory".
        sendError(res, 501, 'not_implemented', 'This relay build does not serve the storage inventory')
        return
      }
      const page = handler(readInventoryPageParams(req.url))
      if (page == null) {
        // No inventory attached. "We hold nothing" and "we cannot say what we
        // hold" are different answers; only the first one is safe to act on.
        sendError(res, 503, 'inventory_unavailable', 'This relay has no persistent storage inventory')
        return
      }
      sendJson(res, 200, page)
      return
    }

    if (pinning && pathname === '/pinning/databases' && req.method === 'GET') {
      const filterRaw = firstSearchParam(req.url, ['address', 'dbAddress'])
      // Without a filter this is the full listing, which isDisabledRoute turned
      // away above unless it is switched on.
      const raw = pinning.getDatabases(filterRaw ? { address: filterRaw } : undefined)
      // The route is unauthenticated; record contents are not ours to publish (#54).
      const payload = {
        ...raw,
        databases: raw.databases.map((entry: any) => ({
          ...entry,
          lastRecord: redactLastRecord(entry?.lastRecord),
        })),
      }
      if (filterRaw && payload.total === 0) {
        sendError(res, 404, 'database_not_found', 'Database address not found in relay sync history')
        return
      }
      sendJson(res, 200, payload)
      return
    }

    if (pinning && pathname === '/pinning/sync' && req.method === 'POST') {
      try {
        const body = (await readJsonBody(req)) as { dbAddress?: string }
        const fromBody = typeof body?.dbAddress === 'string' ? body.dbAddress.trim() : ''
        const fromQuery = firstSearchParam(req.url, ['dbAddress', 'address'])
        const dbAddress = fromBody || fromQuery
        if (!dbAddress) {
          sendError(res, 400, 'missing_db_address', 'Missing or invalid dbAddress')
          return
        }
        if (!isDatabaseAddress(dbAddress)) {
          sendError(res, 400, 'invalid_address', 'dbAddress is not the address of an OrbitDB database')
          return
        }
        // The sync itself takes no abort signal, so it keeps running after we
        // stop waiting; the handler coalesces a later request onto it.
        const result = await withSyncTimeout(pinning.syncDatabase(dbAddress))
        if (result === SYNC_TIMED_OUT) {
          sendError(
            res,
            504,
            'sync_timeout',
            `Sync of ${dbAddress} did not finish within ${syncTimeoutMs}ms and is still running`,
          )
          return
        }
        if (!result.ok && result.refused === 'storage-full') {
          res.setHeader('Retry-After', '600')
          sendError(res, 507, 'storage_full', result.error || 'The relay storage is full')
          return
        }
        if (!result.ok && result.refused === 'database-removed') {
          sendError(res, 410, 'database_removed', result.error || 'This database was removed by the relay operator')
          return
        }
        if (!result.ok) {
          sendError(res, 500, 'sync_failed', result.error || 'sync failed')
          return
        }
        sendJson(res, 200, {
          ok: true,
          dbAddress,
          receivedUpdate: result.receivedUpdate ?? false,
          fallbackScanUsed: result.fallbackScanUsed ?? false,
          extractedMediaCids: result.extractedMediaCids ?? [],
          entryCount: result.entryCount ?? null,
          lastRecord: redactLastRecord(result.lastRecord),
          snapshotSource: result.snapshotSource ?? null,
          ...(result.coalesced ? { coalesced: true } : {}),
        })
      } catch (error: any) {
        const code = error?.code === 'invalid_json' ? 'invalid_json' : 'bad_request'
        sendError(res, 400, code, error?.message || String(error))
      }
      return
    }

    // Operator removal and GC (S7). `/admin/*` is `operator-write`: the gate
    // above has already let only the operator through.
    if (pathname.startsWith('/admin/')) {
      const jobs = pinning?.operatorJobs?.() ?? null
      if (pinning?.operatorJobs == null) {
        sendError(res, 501, 'not_implemented', 'Operator jobs are not available on this relay')
        return
      }
      if (jobs == null) {
        sendError(res, 503, 'operator_jobs_unavailable', 'Operator jobs are not running')
        return
      }
      await handleAdminRoute(req, res, pathname, jobs)
      return
    }

    if (pinning && pathname === '/pinning/has-entry' && req.method === 'POST') {
      try {
        const body = (await readJsonBody(req)) as { dbAddress?: string; entryHash?: string }
        const dbAddress =
          (typeof body?.dbAddress === 'string' ? body.dbAddress.trim() : '') ||
          firstSearchParam(req.url, ['dbAddress', 'address'])
        if (!dbAddress) {
          sendError(res, 400, 'missing_db_address', 'Missing or invalid dbAddress')
          return
        }
        if (!isDatabaseAddress(dbAddress)) {
          sendError(res, 400, 'invalid_address', 'dbAddress is not the address of an OrbitDB database')
          return
        }
        const entryHash =
          (typeof body?.entryHash === 'string' ? body.entryHash.trim() : '') ||
          firstSearchParam(req.url, ['entryHash', 'hash'])
        if (!entryHash) {
          sendError(res, 400, 'missing_entry_hash', 'Missing or invalid entryHash')
          return
        }
        if (!isCidText(entryHash)) {
          sendError(res, 400, 'invalid_entry_hash', 'entryHash is not the hash of an entry')
          return
        }
        // A relay built before this route exists still satisfies the handler
        // type (hasEntry is optional), so say so explicitly instead of throwing
        // — the client uses this to fall back to the older lastRecord check.
        if (typeof pinning.hasEntry !== 'function') {
          sendError(res, 501, 'not_implemented', 'This relay cannot answer entry membership')
          return
        }
        const result = await pinning.hasEntry(dbAddress, entryHash)
        if (!result.ok) {
          sendError(res, 500, 'sync_failed', result.error || 'entry lookup failed')
          return
        }
        sendJson(res, 200, {
          ok: true,
          dbAddress,
          entryHash,
          hasEntry: result.hasEntry ?? null,
          entryCount: result.entryCount ?? null,
          source: result.source ?? null,
        })
      } catch (error: any) {
        const code = error?.code === 'invalid_json' ? 'invalid_json' : 'bad_request'
        sendError(res, 400, code, error?.message || String(error))
      }
      return
    }

    const parsed = parseIpfsRequest(req)
    if (parsed.handled) {
      if (!parsed.ok) {
        sendError(res, parsed.status, parsed.code, parsed.error)
        return
      }
      const pinnedResult =
        pinning?.streamPinnedCid == null ? null : await pinning.streamPinnedCid(parsed.cidStr, parsed.pathWithin)
      if (pinnedResult?.ok) {
        res.statusCode = 200
        res.setHeader('Content-Type', pinnedResult.contentType || 'application/octet-stream')
        res.setHeader('Cache-Control', 'private, no-store')
        for await (const chunk of pinnedResult.chunks) {
          if (!res.write(chunk)) {
            await new Promise<void>((resolve, reject) => {
              res.once('drain', resolve)
              res.once('error', reject)
            })
          }
        }
        res.end()
        return
      }
      if (fallbackMode === 'pinned-only') {
        const status = pinnedResult?.status ?? 404
        const error = pinnedResult?.error ?? 'Content not pinned locally'
        const code: JsonErrorCode =
          status === 503 ? 'ipfs_unavailable' : status === 400 ? 'invalid_cid' : 'content_not_found'
        sendError(res, status, code, error)
        return
      }
      if (pinnedResult != null && pinnedResult.status !== 404) {
        const code: JsonErrorCode =
          pinnedResult.status === 503 ? 'ipfs_unavailable' : pinnedResult.status === 400 ? 'invalid_cid' : 'internal_error'
        sendError(res, pinnedResult.status, code, pinnedResult.error)
        return
      }
      const helia = options.getHelia?.() ?? null
      if (helia == null) {
        sendError(res, 503, 'ipfs_unavailable', 'Helia gateway is not available')
        return
      }
      await streamNetworkFallback(res, helia, parsed, catTimeoutMs)
      return
    }

    res.statusCode = 404
    res.end('Not found')
  }
}

/** `true` unless the body or the query says `dryRun: false`: an admin action that deletes needs saying so. */
function dryRunOf(req: http.IncomingMessage, body: unknown): boolean {
  const fromBody = (body as { dryRun?: unknown } | null)?.dryRun
  if (fromBody === false || fromBody === 'false') return false
  if (fromBody === true || fromBody === 'true') return true
  return firstSearchParam(req.url, ['dryRun']).toLowerCase() !== 'false'
}

function operatorCallerOf(req: http.IncomingMessage): OperatorCaller {
  const forwarded = req.headers['x-forwarded-for']
  return {
    via: req.headers.authorization ? 'token' : 'loopback',
    remoteAddress: req.socket?.remoteAddress ?? null,
    forwardedFor: Array.isArray(forwarded) ? forwarded.join(', ') : (forwarded ?? null),
  }
}

/**
 * `POST /admin/databases/:address/unpin`, `POST /admin/databases/:address/readmit`,
 * `POST /admin/gc`, `GET /admin/jobs`, `GET /admin/jobs/:id`.
 *
 * `:address` is the URL-encoded OrbitDB address (`%2Forbitdb%2Fzdpu…`) or its
 * bare hash. Unpin and GC answer 202 with the job; `dryRun` is true unless the
 * body says `"dryRun": false`.
 */
async function handleAdminRoute(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  pathname: string,
  jobs: OperatorJobs,
): Promise<void> {
  try {
    const databaseAction = /^\/admin\/databases\/(.+)\/(unpin|readmit)$/.exec(pathname)
    if (databaseAction != null && req.method === 'POST') {
      let address: string
      try {
        address = decodeURIComponent(databaseAction[1])
      } catch {
        sendError(res, 400, 'invalid_path_encoding', 'The database address is not validly URL-encoded')
        return
      }
      const body = await readJsonBody(req)
      const caller = operatorCallerOf(req)
      const job =
        databaseAction[2] === 'unpin'
          ? jobs.unpinDatabase(address, { dryRun: dryRunOf(req, body), caller })
          : jobs.readmitDatabase(address, { caller })
      sendJson(res, 202, { ok: true, job })
      return
    }
    if (pathname === '/admin/gc' && req.method === 'POST') {
      const body = await readJsonBody(req)
      const job = jobs.gc({ dryRun: dryRunOf(req, body), caller: operatorCallerOf(req) })
      sendJson(res, 202, { ok: true, job })
      return
    }
    if (pathname === '/admin/jobs' && req.method === 'GET') {
      sendJson(res, 200, { ok: true, jobs: jobs.recentJobs() })
      return
    }
    const jobPath = /^\/admin\/jobs\/([0-9a-f-]{36})$/.exec(pathname)
    if (jobPath != null && req.method === 'GET') {
      const job = jobs.job(jobPath[1])
      if (job == null) {
        sendError(res, 404, 'job_not_found', 'No such job (jobs are kept in memory until the relay restarts)')
        return
      }
      sendJson(res, 200, { ok: true, job })
      return
    }
    res.statusCode = 404
    res.end('Not found')
  } catch (error: any) {
    if (error instanceof OperatorJobError) {
      sendError(res, 400, error.code, error.message)
      return
    }
    const code = error?.code === 'invalid_json' ? 'invalid_json' : 'bad_request'
    sendError(res, 400, code, error?.message || String(error))
  }
}

export type PinningHttpServerOptions = PinningHttpRequestHandlerOptions & {
  port?: number
  /** Default `127.0.0.1`: only this machine (or a proxy on it) can reach the server. */
  host?: string
  tls?: { cert: string | Buffer; key: string | Buffer } | null
}

export class PinningHttpServer {
  private readonly options: PinningHttpServerOptions
  private server: http.Server | https.Server | null = null

  constructor(options: PinningHttpServerOptions = {}) {
    this.options = options
  }

  async start(): Promise<http.Server | https.Server> {
    if (this.server != null) return this.server
    const listener = createPinningHttpRequestHandler(this.options)
    this.server = this.options.tls
      ? https.createServer(this.options.tls, listener)
      : http.createServer(listener)
    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject)
      this.server!.listen(this.options.port ?? 9090, this.options.host ?? DEFAULT_HTTP_HOST, () => resolve())
    })
    return this.server
  }

  async stop(): Promise<void> {
    if (this.server == null) return
    const server = this.server
    this.server = null
    await new Promise<void>((resolve) => {
      server.close(() => resolve())
    })
  }
}
