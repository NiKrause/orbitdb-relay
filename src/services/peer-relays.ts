/**
 * Peer relays: the other relays this relay stays connected to.
 *
 * Two jobs, both in this one libp2p service:
 *
 * 1. **Find, choose, keep.** Relays the operator named are always dialled.
 *    Relays read from a list (`init.discover`, the Aleph registry in
 *    production) are candidates: the list is open, so every entry is treated
 *    as unknown. Up to `max` of them are dialled, chosen at random, on public
 *    addresses only, never this relay itself. One that answers keeps its
 *    place; one that does not loses it to another candidate and is not tried
 *    again until a backoff has passed.
 *
 * 2. **Recognise.** A relay that runs this service announces
 *    `/orbitdb-relay/peer/1.0.0` in identify. `isPeerRelay()` is true for a
 *    peer that announces it and for a peer this relay dialled as a peer relay.
 *    The replication handlers use it: a database a peer relay is subscribed to
 *    is not taken because of that subscription
 *    (`services/orbitdb-replication-service.ts`). Saying "I am a relay"
 *    therefore gets a peer less, not more, which is why the announcement
 *    needs no proof.
 *
 * "Answers" means: the connection opened, identify completed within
 * `identifyTimeoutMs`, the peer speaks gossipsub (`/meshsub/…`; OrbitDB's
 * exchange between relays is driven by pubsub subscriptions, so a peer without
 * it cannot serve a database), and it is a relay: it announces the peer
 * protocol above or the circuit relay hop protocol, which relays older than
 * this service announce too.
 *
 * With no named relays and no list, nothing is dialled; only the recognition
 * half runs.
 */
import { lookup } from 'node:dns/promises'

import { logger } from '@libp2p/logger'
import { isPrivateIp } from '@libp2p/utils'
import { multiaddr, type Multiaddr } from '@multiformats/multiaddr'

/** Shown with `DEBUG=le-space:relay:*`, as `pnpm start` sets it. */
const log = logger('le-space:relay:peer-relays')

export const PEER_RELAY_PROTOCOL = '/orbitdb-relay/peer/1.0.0'
const CIRCUIT_RELAY_HOP_PROTOCOL = '/libp2p/circuit/relay/0.2.0/hop'
const GOSSIPSUB_PROTOCOL_PREFIX = '/meshsub/'
/** Peer store tag of a kept peer relay; the connection manager closes the lowest values first. */
export const PEER_RELAY_TAG = 'orbitdb-relay-peer'
const PEER_RELAY_TAG_VALUE = 100

export const DEFAULT_PEER_RELAY_MAX = 8
export const DEFAULT_PEER_RELAY_REFRESH_MS = 15 * 60_000

/** One relay as a list names it. */
export type PeerRelayCandidate = { peerId: string; multiaddrs: string[] }
/** Reads the list of announced relays. May throw; the last list is then kept. */
export type PeerRelaySource = () => Promise<PeerRelayCandidate[]>

export type PeerRelayServiceInit = {
  /** Multiaddrs of relays the operator named, each ending in `/p2p/<peer id>`. Always dialled. */
  named?: string[]
  /** The list of announced relays. Without one, only named relays are dialled. */
  discover?: PeerRelaySource | null
  /** How many relays from the list are kept connected. Named relays do not count. */
  max?: number
  /** How often the list is read again. */
  refreshMs?: number
  /** How often places are checked and free ones filled. */
  maintainMs?: number
  /** How long a dial may take. */
  dialTimeoutMs?: number
  /** How long identify may take after the connection opened. */
  identifyTimeoutMs?: number
  /** How long a lost peer relay is given before it is dialled again. */
  redialDelayMs?: number
  /** First wait after a failure; doubles with each further one, up to `maxBackoffMs`. */
  backoffMs?: number
  maxBackoffMs?: number
  /** `false`: do not announce the peer protocol and do not recognise peers by it. */
  recognise?: boolean
  /** For tests. */
  random?: () => number
  /** Addresses a host name resolves to. For tests; `dns.lookup` otherwise. */
  resolveHost?: (host: string) => Promise<string[]>
}

export type PeerRelayStats = {
  /** Peer relays this relay dialled and holds a place for, connected right now. */
  connected: number
  /** Operator-named relays, connected or not. */
  named: number
  /** Places for relays from the list (`max`). */
  max: number
  /** Relays on the list as last read, this relay excluded. */
  candidates: number
  /** Candidates waiting out a backoff after a failure. */
  backedOff: number
  /** Connected peers that announce the peer protocol, whoever dialled. */
  recognised: number
  /** When the list was last asked for, or null before the first time. */
  listReadAt: string | null
}

export interface PeerRelayServiceApi {
  /**
   * Whether the peer is another relay. Answers at once when identify has
   * completed for it; while identify is still running on an open connection it
   * waits for it (a peer's subscriptions can arrive before its identify).
   */
  isPeerRelay(peer: unknown): boolean | Promise<boolean>
  /** Like `isPeerRelay`, from what is known now; never waits. */
  isKnownPeerRelay(peer: unknown): boolean
  stats(): PeerRelayStats
  /** One pass: read the list when due, dial what is missing. */
  maintain(): Promise<void>
}

type Place = {
  peerId: string
  addrs: string[]
  named: boolean
  state: 'waiting' | 'dialling' | 'connected'
  /** Not dialled before this time. */
  notBefore: number
  delayMs: number
}

type IdentifiedPeer = { relay: boolean; gossipsub: boolean; hop: boolean }

const text = (value: unknown): string => (value as any)?.toString?.() ?? String(value)

function peerIdOfAddress(addr: string): string | null {
  const parts = addr.split('/')
  const index = parts.lastIndexOf('p2p')
  return index > 0 && parts[index + 1] ? parts[index + 1] : null
}

/**
 * Whether an address from the open list may be dialled: a public IP, or a
 * host name that resolves to public IPs only. Circuit addresses and
 * `/dnsaddr` are refused: a peer relay has to be reachable directly, and a
 * `/dnsaddr` record can name any address.
 */
export async function isPublicDialAddress(
  addr: string,
  resolveHost: (host: string) => Promise<string[]>,
): Promise<boolean> {
  let components: Array<{ name: string; value?: string }>
  try {
    components = multiaddr(addr).getComponents() as any
  } catch {
    return false
  }
  if (components.some((c) => c.name === 'p2p-circuit' || c.name === 'dnsaddr')) return false
  const host = components[0]
  if (host?.value == null) return false
  if (host.name === 'ip4' || host.name === 'ip6') return isPrivateIp(host.value) === false
  if (host.name === 'dns' || host.name === 'dns4' || host.name === 'dns6') {
    const name = host.value.toLowerCase()
    if (name === 'localhost' || name.endsWith('.localhost') || name.endsWith('.local')) return false
    try {
      const ips = await resolveHost(host.value)
      return ips.length > 0 && ips.every((ip) => isPrivateIp(ip) === false)
    } catch {
      return false
    }
  }
  return false
}

async function lookupAll(host: string): Promise<string[]> {
  return (await lookup(host, { all: true })).map((entry) => entry.address)
}

export class PeerRelayService implements PeerRelayServiceApi {
  readonly [Symbol.toStringTag] = '@le-space/orbitdb-relay-peer-relays'

  private readonly components: any
  private readonly init: Required<Omit<PeerRelayServiceInit, 'named' | 'discover' | 'random' | 'resolveHost'>>
  private readonly discover: PeerRelaySource | null
  private readonly random: () => number
  private readonly resolveHost: (host: string) => Promise<string[]>

  private readonly places = new Map<string, Place>()
  private candidates = new Map<string, PeerRelayCandidate>()
  /** Candidates not to dial yet: when they may be tried again, and the wait that led there. */
  private readonly backoff = new Map<string, { notBefore: number; delayMs: number }>()
  /** What identify said about each connected peer. */
  private readonly identified = new Map<string, IdentifiedPeer>()
  private readonly identifyWaiters = new Map<string, Array<() => void>>()

  private listReadAt = 0
  private listEverRead = false
  private timer: ReturnType<typeof setInterval> | null = null
  private soon: ReturnType<typeof setTimeout> | null = null
  private running: Promise<void> | null = null
  private again = false
  private started = false

  constructor(components: any, init: PeerRelayServiceInit = {}) {
    this.components = components
    this.init = {
      max: init.max ?? DEFAULT_PEER_RELAY_MAX,
      refreshMs: init.refreshMs ?? DEFAULT_PEER_RELAY_REFRESH_MS,
      maintainMs: init.maintainMs ?? 30_000,
      dialTimeoutMs: init.dialTimeoutMs ?? 15_000,
      identifyTimeoutMs: init.identifyTimeoutMs ?? 10_000,
      redialDelayMs: init.redialDelayMs ?? 1_000,
      backoffMs: init.backoffMs ?? 60_000,
      maxBackoffMs: init.maxBackoffMs ?? 60 * 60_000,
      recognise: init.recognise ?? true,
    }
    this.discover = init.discover ?? null
    this.random = init.random ?? Math.random
    this.resolveHost = init.resolveHost ?? lookupAll

    const self = text(components.peerId)
    for (const addr of init.named ?? []) {
      const peerId = peerIdOfAddress(addr)
      if (peerId == null) {
        log('ignoring a named relay without /p2p/<peer id>: %s', addr)
        continue
      }
      if (peerId === self) continue
      const place = this.places.get(peerId)
      if (place) place.addrs.push(addr)
      else this.places.set(peerId, { peerId, addrs: [addr], named: true, state: 'waiting', notBefore: 0, delayMs: 0 })
    }
  }

  private readonly onIdentify = (event: any) => {
    const detail = event?.detail
    if (detail?.peerId == null) return
    const protocols: string[] = Array.isArray(detail.protocols) ? detail.protocols : []
    const peerId = text(detail.peerId)
    this.identified.set(peerId, {
      relay: this.init.recognise && protocols.includes(PEER_RELAY_PROTOCOL),
      gossipsub: protocols.some((p) => typeof p === 'string' && p.startsWith(GOSSIPSUB_PROTOCOL_PREFIX)),
      hop: protocols.includes(CIRCUIT_RELAY_HOP_PROTOCOL),
    })
    this.wake(peerId)
  }

  private readonly onDisconnect = (event: any) => {
    const peerId = text(event?.detail)
    this.identified.delete(peerId)
    this.wake(peerId)
    const place = this.places.get(peerId)
    if (place == null || place.state !== 'connected') return
    // Given one more dial after a short wait: a connection also drops when
    // the database service reconnects a subscriber on purpose.
    place.state = 'waiting'
    place.notBefore = Date.now() + this.init.redialDelayMs
    log('lost %s, dialling again', peerId)
    this.maintainSoon(this.init.redialDelayMs)
  }

  private wake(peerId: string): void {
    const waiters = this.identifyWaiters.get(peerId)
    if (waiters == null) return
    this.identifyWaiters.delete(peerId)
    for (const resolve of waiters) resolve()
  }

  async start(): Promise<void> {
    this.components.events.addEventListener('peer:identify', this.onIdentify)
    this.components.events.addEventListener('peer:disconnect', this.onDisconnect)
    if (this.init.recognise) {
      // Handled so that identify announces it. Nothing is spoken on it.
      await this.components.registrar.handle(
        PEER_RELAY_PROTOCOL,
        (stream: any) => {
          void Promise.resolve(stream?.close?.()).catch(() => {})
        },
        { maxInboundStreams: 1, maxOutboundStreams: 1 },
      )
    }
  }

  async afterStart(): Promise<void> {
    this.started = true
    if (this.places.size === 0 && this.discover == null) return
    log('%d named, list %s, up to %d from the list', this.places.size, this.discover ? 'on' : 'off', this.init.max)
    this.timer = setInterval(() => void this.maintain(), this.init.maintainMs)
    this.timer.unref?.()
    void this.maintain()
  }

  async beforeStop(): Promise<void> {
    this.started = false
    if (this.timer != null) clearInterval(this.timer)
    if (this.soon != null) clearTimeout(this.soon)
    this.timer = null
    this.soon = null
    for (const peerId of Array.from(this.identifyWaiters.keys())) this.wake(peerId)
    await this.running?.catch(() => {})
  }

  async stop(): Promise<void> {
    this.components.events.removeEventListener('peer:identify', this.onIdentify)
    this.components.events.removeEventListener('peer:disconnect', this.onDisconnect)
    if (this.init.recognise) {
      await Promise.resolve(this.components.registrar.unhandle(PEER_RELAY_PROTOCOL)).catch(() => {})
    }
  }

  isKnownPeerRelay(peer: unknown): boolean {
    if (peer == null) return false
    const peerId = text(peer)
    return this.places.has(peerId) || this.identified.get(peerId)?.relay === true
  }

  isPeerRelay(peer: unknown): boolean | Promise<boolean> {
    if (peer == null) return false
    const peerId = text(peer)
    if (this.places.has(peerId)) return true
    const known = this.identified.get(peerId)
    if (known != null) return known.relay
    if (!this.init.recognise || !this.hasOpenConnection(peer)) return false
    return this.waitForIdentify(peerId, this.init.identifyTimeoutMs).then(() => this.isKnownPeerRelay(peerId))
  }

  stats(): PeerRelayStats {
    const self = text(this.components.peerId)
    let connected = 0
    let named = 0
    for (const place of this.places.values()) {
      if (place.state === 'connected') connected++
      if (place.named) named++
    }
    const now = Date.now()
    let backedOff = 0
    for (const entry of this.backoff.values()) if (now < entry.notBefore) backedOff++
    let recognised = 0
    for (const entry of this.identified.values()) if (entry.relay) recognised++
    return {
      connected,
      named,
      max: this.init.max,
      candidates: Array.from(this.candidates.keys()).filter((id) => id !== self).length,
      backedOff,
      recognised,
      listReadAt: this.listEverRead ? new Date(this.listReadAt).toISOString() : null,
    }
  }

  /**
   * Passes never overlap. A call during a running pass waits for it and for
   * one more pass after it, so that a place freed while the pass was running
   * is filled without waiting for the next interval.
   */
  async maintain(): Promise<void> {
    if (this.running != null) {
      this.again = true
      return await this.running
    }
    this.running = (async () => {
      do {
        this.again = false
        await this.maintainOnce()
      } while (this.again && this.started)
    })().finally(() => {
      this.running = null
    })
    return await this.running
  }

  private maintainSoon(delayMs: number): void {
    if (!this.started || this.soon != null) return
    this.soon = setTimeout(() => {
      this.soon = null
      void this.maintain()
    }, delayMs + 10)
    this.soon.unref?.()
  }

  private async maintainOnce(): Promise<void> {
    if (!this.started) return
    const now = Date.now()
    if (this.discover != null && (!this.listEverRead || now - this.listReadAt >= this.init.refreshMs)) {
      await this.readList()
    }

    const dials: Array<Promise<void>> = []
    for (const place of this.places.values()) {
      if (place.state === 'waiting' && now >= place.notBefore) dials.push(this.dial(place))
    }

    const self = text(this.components.peerId)
    let taken = 0
    for (const place of this.places.values()) if (!place.named) taken++
    const free = Array.from(this.candidates.values()).filter((candidate) => {
      if (candidate.peerId === self || this.places.has(candidate.peerId)) return false
      const wait = this.backoff.get(candidate.peerId)
      return wait == null || now >= wait.notBefore
    })
    while (taken < this.init.max && free.length > 0) {
      const [candidate] = free.splice(Math.floor(this.random() * free.length), 1)
      const place: Place = {
        peerId: candidate.peerId,
        addrs: candidate.multiaddrs,
        named: false,
        state: 'waiting',
        notBefore: 0,
        delayMs: this.backoff.get(candidate.peerId)?.delayMs ?? 0,
      }
      this.places.set(candidate.peerId, place)
      taken++
      dials.push(this.dial(place))
    }
    await Promise.allSettled(dials)
  }

  private async readList(): Promise<void> {
    try {
      const list = await this.discover!()
      const next = new Map<string, PeerRelayCandidate>()
      for (const entry of list) {
        if (typeof entry?.peerId !== 'string' || !Array.isArray(entry.multiaddrs)) continue
        // An address has to name the peer the entry is for.
        const multiaddrs = entry.multiaddrs.filter(
          (addr) => typeof addr === 'string' && peerIdOfAddress(addr) === entry.peerId,
        )
        if (multiaddrs.length > 0) next.set(entry.peerId, { peerId: entry.peerId, multiaddrs })
      }
      this.candidates = next
      this.listReadAt = Date.now()
      this.listEverRead = true
      // A relay that left the list needs no backoff record any more.
      for (const peerId of Array.from(this.backoff.keys())) if (!next.has(peerId)) this.backoff.delete(peerId)
      log('list read, %d relays', next.size)
    } catch (error: any) {
      // Not read again before the next refresh is due either: a list that
      // cannot be read is not asked on every pass.
      this.listReadAt = Date.now()
      this.listEverRead = true
      log('list could not be read, keeping the last one: %s', error?.message || String(error))
    }
  }

  private async dial(place: Place): Promise<void> {
    place.state = 'dialling'
    let reason: string
    try {
      reason = await this.connect(place)
    } catch (error: any) {
      reason = error?.message || String(error)
    }
    if (!this.started) return
    if (reason === '') {
      place.state = 'connected'
      place.delayMs = 0
      this.backoff.delete(place.peerId)
      log('connected to %s (%s), %d connected', place.peerId, place.named ? 'named' : 'from the list', this.stats().connected)
      return
    }

    const delayMs = Math.min(place.delayMs > 0 ? place.delayMs * 2 : this.init.backoffMs, this.init.maxBackoffMs)
    const notBefore = Date.now() + delayMs
    if (place.named) {
      place.state = 'waiting'
      place.delayMs = delayMs
      place.notBefore = notBefore
      log('named relay %s did not answer (%s), next try in %d s', place.peerId, reason, Math.round(delayMs / 1000))
      return
    }
    // A relay from the list loses its place; another candidate takes it.
    this.places.delete(place.peerId)
    this.backoff.set(place.peerId, { notBefore, delayMs })
    log('%s did not answer (%s), place freed, not tried for %d s', place.peerId, reason, Math.round(delayMs / 1000))
    this.maintainSoon(0)
  }

  /** @returns `''` when the peer answers, else why it does not */
  private async connect(place: Place): Promise<string> {
    const addrs: Multiaddr[] = []
    for (const addr of place.addrs) {
      // The operator's own choice is dialled whatever its address.
      if (!place.named && !(await isPublicDialAddress(addr, this.resolveHost))) continue
      try {
        addrs.push(multiaddr(addr))
      } catch {
        // not a multiaddr
      }
    }
    if (addrs.length === 0) return 'no public address'

    const connection = await this.components.connectionManager.openConnection(addrs, {
      signal: AbortSignal.timeout(this.init.dialTimeoutMs),
    })
    if (text(connection?.remotePeer) !== place.peerId) return 'another peer answered'

    await this.waitForIdentify(place.peerId, this.init.identifyTimeoutMs)
    const known = this.identified.get(place.peerId)
    const answers = known != null && known.gossipsub && (known.relay || known.hop)
    if (!answers) {
      const why = known == null ? 'identify did not complete' : !known.gossipsub ? 'no gossipsub' : 'not a relay'
      if (place.named) {
        // Kept all the same: the operator named it.
        log('named relay %s is connected, but: %s', place.peerId, why)
      } else {
        await Promise.resolve(this.components.connectionManager.closeConnections(connection.remotePeer)).catch(() => {})
        return why
      }
    }

    // The peer store entry is dropped on disconnect, so this is set again on
    // every connect.
    await Promise.resolve(
      this.components.peerStore?.merge?.(connection.remotePeer, {
        tags: { [PEER_RELAY_TAG]: { value: PEER_RELAY_TAG_VALUE } },
      }),
    ).catch(() => {})
    return ''
  }

  private hasOpenConnection(peer: unknown): boolean {
    try {
      const connections = this.components.connectionManager.getConnections(peer)
      return Array.isArray(connections) && connections.some((c: any) => c?.status === 'open')
    } catch {
      return false
    }
  }

  private async waitForIdentify(peerId: string, timeoutMs: number): Promise<void> {
    if (this.identified.has(peerId)) return
    await new Promise<void>((resolve) => {
      const timer = setTimeout(done, timeoutMs)
      timer.unref?.()
      function done() {
        clearTimeout(timer)
        resolve()
      }
      const waiters = this.identifyWaiters.get(peerId) ?? []
      waiters.push(done)
      this.identifyWaiters.set(peerId, waiters)
    })
  }
}

export function peerRelayService(init: PeerRelayServiceInit = {}) {
  return (components: any): PeerRelayService => new PeerRelayService(components, init)
}
