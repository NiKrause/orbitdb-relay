import { createHash, timingSafeEqual } from 'crypto'

/**
 * Who may call which HTTP route.
 *
 * Until now every route answered everybody that could reach the port, and the
 * only protection was that the plain server binds loopback by default
 * (`DEFAULT_HTTP_HOST`) and that individual routes can be switched off. That is
 * not enough for a route that reports what the relay holds for other people, and
 * it is not enough for the mutating admin actions that unpinning and GC will
 * need (#11, Phase 1).
 *
 * Routes fall into four classes:
 *
 * - `public` — `/health`, `/multiaddrs`. Says only what any peer could already
 *   observe. `/multiaddrs` is how this ecosystem discovers where a relay is
 *   reachable: `relay-button` reads it from the browser and the deploy probes
 *   read it over HTTPS, and the addresses themselves are already announced over
 *   identify and published to Aleph. #11 classes it as operational data, which
 *   is right about the deployment-mode and AutoTLS fields it carries alongside
 *   them — that is a redaction question of the kind #54 settled for
 *   `lastRecord`, not a reason to make the relay undiscoverable.
 * - `app` — `/pinning/sync`, `/pinning/has-entry`, `/ipfs/…`. Called by the
 *   applications the relay serves, governed by the per-client limiter. These
 *   stay open: requiring a token here would break every existing client, and
 *   admission control for them is #11 Phase 2, not this gate.
 * - `operator-read` — `/metrics`, `/pinning/stats`, the unfiltered
 *   `/pinning/databases`, and the storage inventory to come. What this relay is
 *   doing and what it holds for other people.
 * - `operator-write` — `/admin/…`. Mutating administrative actions. None exist
 *   yet; the class is here so the first one cannot be added without a gate.
 */
export type RouteClass = 'public' | 'app' | 'operator-read' | 'operator-write'

export type RouteClassContext = {
  /**
   * For `/pinning/databases`: whether the request named one address.
   *
   * The two shapes of that route are different routes in all but spelling. A
   * lookup of an address the caller already holds tells it only whether this
   * relay has that database, which is what an application asks; the unfiltered
   * listing names every database the relay holds for other people, which is
   * operator data and is already off by default (`RELAY_PINNING_LIST_ALL`).
   */
  addressFiltered?: boolean
}

/**
 * @param pathname the request path, without query
 * @param context what the request's query says, where the class depends on it
 * @returns the class governing the request, defaulting to `operator-read` for anything unknown
 */
export function routeClassOf(pathname: string, context: RouteClassContext = {}): RouteClass {
  if (pathname === '/health' || pathname === '/multiaddrs') return 'public'
  if (pathname === '/pinning/sync' || pathname === '/pinning/has-entry') return 'app'
  if (pathname.startsWith('/ipfs/')) return 'app'
  if (pathname.startsWith('/admin/')) return 'operator-write'
  if (pathname === '/metrics') return 'operator-read'
  if (pathname === '/pinning/databases') return context.addressFiltered ? 'app' : 'operator-read'
  if (pathname === '/pinning/stats') return 'operator-read'
  // The inventory says what the relay holds for whom; that is operator data
  // even though it sits under /pinning/.
  if (pathname.startsWith('/pinning/inventory/')) return 'operator-read'
  // An unrecognised path has no reason to be more open than the inventory is.
  // The caller still answers 404 for paths it does not serve; this only decides
  // that a new route cannot become public by being forgotten here.
  return 'operator-read'
}

export type OperatorAuthConfig = {
  /** The configured bearer token, or null when none is set. */
  token: string | null
  /** Whether a request from this machine may skip the token. */
  trustLoopback: boolean
}

const TRUTHY = new Set(['1', 'true', 'on', 'yes'])

/**
 * Read the operator gate's configuration.
 *
 * Three states, in the order an operator meets them:
 *
 * - No `RELAY_OPERATOR_TOKEN`: operator routes answer loopback only. Existing
 *   single-host setups keep working — a local Prometheus scrape and an operator
 *   `curl` on the box both arrive on loopback — and a relay whose port is
 *   published stops reporting its contents to the internet.
 * - `RELAY_OPERATOR_TOKEN` set: a bearer token is required, loopback included.
 *   Setting a token means wanting it enforced, so a local caller does not get a
 *   free pass it could lend to anything else running on the host.
 * - Both, plus `RELAY_OPERATOR_TRUST_LOOPBACK=1`: token for remote callers,
 *   loopback exempt. For keeping a local scraper unconfigured while still
 *   allowing an authenticated remote one.
 */
export function operatorAuthFromEnv(): OperatorAuthConfig {
  const token = process.env.RELAY_OPERATOR_TOKEN?.trim() || null
  const trustLoopbackRaw = process.env.RELAY_OPERATOR_TRUST_LOOPBACK?.trim().toLowerCase()
  return {
    token,
    // Without a token loopback is the only thing that can authorize at all, so
    // the flag cannot switch it off: that would lock the operator out of their
    // own relay rather than secure anything.
    trustLoopback: token == null ? true : TRUTHY.has(trustLoopbackRaw ?? ''),
  }
}

/**
 * Whether the TCP peer is this machine.
 *
 * This reads `socket.remoteAddress` and deliberately ignores
 * `X-Forwarded-For`. The limiter's {@link clientIp} does consult that header,
 * because for rate limiting the point is to charge the real client; here the
 * point is the opposite — a header the client writes must never be able to
 * grant access. A remote caller sending `X-Forwarded-For: 127.0.0.1` therefore
 * gains nothing.
 *
 * The consequence is worth stating: a reverse proxy on the same host connects
 * over loopback, so whatever that proxy publishes is treated as local. The
 * loopback exemption protects a relay whose own port is reachable from outside;
 * it does not protect one that is proxied. That case needs a token.
 */
export function isLoopbackSocket(remoteAddress: string | undefined): boolean {
  const addr = String(remoteAddress ?? '').replace(/^::ffff:/i, '')
  return addr === '127.0.0.1' || addr === '::1' || addr.startsWith('127.')
}

/**
 * Whether a request came from this machine *itself*, and not through a proxy
 * running on it.
 *
 * A loopback socket is not on its own evidence of a local caller. The relay is
 * deployed behind a Caddy on the same host (relay-button's image proxies
 * `/metrics` and `/pinning/*` to 127.0.0.1), so every caller on the internet
 * arrives on a loopback socket. Trusting the socket alone handed those routes
 * to everybody.
 *
 * `X-Forwarded-For` settles it, and in the one direction that is safe: a proxy
 * sets it when it forwards, so its presence means the request was forwarded and
 * is therefore *not* this machine. A caller can add the header but not remove
 * the one a proxy adds, and adding it only ever takes privilege away. Note the
 * asymmetry with `clientIp()` in `src/services/client-limits.ts`, which reads
 * the header's *value* to name the client: a value can be forged, its presence
 * cannot be erased, so only the presence may decide authorization.
 *
 * An operator with a shell on the box (`curl localhost:9090/pinning/stats`)
 * sends no such header and still counts as local. A proxy that is meant to pass
 * operator routes needs `RELAY_OPERATOR_TOKEN` and should inject the
 * `Authorization` header itself.
 */
export function isLocalCaller(
  remoteAddress: string | undefined,
  forwardedFor: string | string[] | undefined,
): boolean {
  if (!isLoopbackSocket(remoteAddress)) return false
  const header = Array.isArray(forwardedFor) ? forwardedFor.join(',') : String(forwardedFor ?? '')
  return header.trim() === ''
}

/** Compare two secrets without leaking their contents or their length through timing. */
function secretsMatch(presented: string, expected: string): boolean {
  // Hashing first makes both sides a fixed 32 bytes, so timingSafeEqual never
  // sees a length mismatch and the comparison cannot reveal the token's length.
  const a = createHash('sha256').update(presented, 'utf8').digest()
  const b = createHash('sha256').update(expected, 'utf8').digest()
  return timingSafeEqual(a, b)
}

/** The bearer token in an `Authorization` header, or null when there is none. */
function bearerToken(header: string | string[] | undefined): string | null {
  const raw = Array.isArray(header) ? header[0] : header
  if (typeof raw !== 'string') return null
  const match = /^\s*Bearer\s+(.+?)\s*$/i.exec(raw)
  return match ? match[1] : null
}

export type AuthDecision =
  | { allowed: true }
  | { allowed: false; status: 401 | 403; code: string; message: string; challenge?: boolean }

/**
 * Decide whether one request may have one route.
 *
 * @param routeClass the class from {@link routeClassOf}
 * @param req the request's socket address, `x-forwarded-for` and `authorization` headers
 * @param config the gate's configuration, from {@link operatorAuthFromEnv}
 * @returns an allow, or the status and code to answer with
 */
export function authorizeRoute(
  routeClass: RouteClass,
  req: { remoteAddress?: string; authorization?: string | string[]; forwardedFor?: string | string[] },
  config: OperatorAuthConfig,
): AuthDecision {
  if (routeClass === 'public' || routeClass === 'app') return { allowed: true }

  const local = isLocalCaller(req.remoteAddress, req.forwardedFor)

  if (config.token == null) {
    if (local) return { allowed: true }
    return {
      allowed: false,
      status: 403,
      code: 'operator_route_local_only',
      message: 'This route answers local callers only; set RELAY_OPERATOR_TOKEN to allow authenticated remote access',
    }
  }

  if (local && config.trustLoopback) return { allowed: true }

  const presented = bearerToken(req.authorization)
  if (presented == null) {
    return {
      allowed: false,
      status: 401,
      code: 'operator_auth_required',
      message: 'This route requires an operator bearer token',
      challenge: true,
    }
  }
  if (!secretsMatch(presented, config.token)) {
    return { allowed: false, status: 403, code: 'operator_auth_invalid', message: 'Operator token rejected' }
  }
  return { allowed: true }
}

/**
 * One line for the startup log, so the gate's state is visible without reading
 * the configuration.
 */
export function describeOperatorAuth(config: OperatorAuthConfig): string {
  if (config.token == null) {
    return 'Operator HTTP routes: local callers only (no RELAY_OPERATOR_TOKEN). A reverse proxy on this host counts as local — set a token if one publishes them.'
  }
  return config.trustLoopback
    ? 'Operator HTTP routes: bearer token required for remote callers, local callers exempt (RELAY_OPERATOR_TRUST_LOOPBACK).'
    : 'Operator HTTP routes: bearer token required for all callers.'
}
