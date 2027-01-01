/**
 * Peer relays: the other relays this relay stays connected to.
 *
 * Two jobs, both in this one libp2p service:
 *
 * 1. **Find, choose, keep.** Relays the operator named are always dialled.
 *    Relays read from a list (`init.discover`, the Aleph registry in
 *    production) and relays seen on the pubsub discovery topics
 *    (`init.sightingTopics`) are candidates: both are open, so every entry is
 *    treated as unknown. Up to `max` of them are dialled, chosen at random, on
 *    public IP addresses only, never this relay itself. One that answers keeps
 *    its place; one that does not loses it to another candidate and is not
 *    tried again until a backoff has passed.
 *
 * 2. **Recognise.** A relay that runs this service announces
 *    `/orbitdb-relay/peer/1.0.0` in identify. `isPeerRelay()` is true for a
 *    peer that announces it, for a relay the operator named, and for a listed
 *    relay once a dial to it has completed and it answered. The replication
 *    handlers use it: a database a peer relay is subscribed to is not taken
 *    because of that subscription (`services/orbitdb-replication-service.ts`).
 *    Saying "I am a relay" therefore gets a peer less, not more, which is why
 *    the announcement needs no proof.
 *
 * "Answers" means: the connection opened, identify completed within
 * `identifyTimeoutMs`, the peer speaks gossipsub (`/meshsub/…`; OrbitDB's
 * exchange between relays is driven by pubsub subscriptions, so a peer without
 * it cannot serve a database), and it is a relay: it announces the peer
 * protocol above or the circuit relay hop protocol, which relays older than
 * this service announce too. A relay seen on the discovery topic has to
 * announce the peer protocol: any reachable libp2p node may publish there, and
 * many announce the hop protocol.
 *
 * A list entry is somebody's claim about a peer id. It decides nothing about
 * a peer that is connected already: such a peer keeps its connection whatever
 * the list says, and is a peer relay only by its own announcement.
 *
 * With no named relays, no list and no discovery topic, nothing is dialled;
 * only the recognition half runs.
 */
import { publicKeyToProtobuf } from '@libp2p/crypto/keys'
import { logger } from '@libp2p/logger'
import { isPrivateIp } from '@libp2p/utils'
import { multiaddr, type Multiaddr } from '@multiformats/multiaddr'
import { base36 } from 'multiformats/bases/base36'
import { base58btc } from 'multiformats/bases/base58'
import { CID } from 'multiformats/cid'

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
/** Entries of one list read that are kept, and addresses of one entry. */
export const PEER_RELAY_MAX_CANDIDATES = 256
export const PEER_RELAY_MAX_ADDRESSES = 8
/** Relays seen on the discovery topics that are kept, and how long one is kept after its last record. */
export const PEER_RELAY_MAX_SIGHTED = 256
export const DEFAULT_PEER_RELAY_SIGHTING_TTL_MS = 10 * 60_000
/** A discovery record larger than this is not read. Records are a key and a few addresses. */
const MAX_SIGHTING_BYTES = 8 * 1024
const MAX_SIGHTING_ADDRESSES = 32

/** One relay as a list names it. */
export type PeerRelayCandidate = { peerId: string; multiaddrs: string[] }
/** Reads the list of announced relays. May throw; the last list is then kept. */
export type PeerRelaySource = (options: { signal: AbortSignal }) => Promise<PeerRelayCandidate[]>

export type PeerRelayServiceInit = {
  /** Multiaddrs of relays the operator named, each ending in `/p2p/<peer id>`. Always dialled. */
  named?: string[]
  /** The list of announced relays. Without one, only named relays are dialled. */
  discover?: PeerRelaySource | null
  /**
   * Pubsub topics on which peers publish their addresses (`@libp2p/pubsub-peer-discovery`).
   * A relay seen there is a candidate like a listed one. Empty or unset: not watched.
   */
  sightingTopics?: string[]
  /** How long a relay seen on a discovery topic stays a candidate after its last record. */
  sightingTtlMs?: number
  /** How many relays from the list are kept connected. Named relays do not count. */
  max?: number
  /** How often the list is read again. */
  refreshMs?: number
  /** How long one read of the list may take. */
  listTimeoutMs?: number
  /** How often places are checked and free ones filled. */
  maintainMs?: number
  /** How long a dial may take. */
  dialTimeoutMs?: number
  /** How long identify may take after the connection opened. */
  identifyTimeoutMs?: number
  /** How long a lost peer relay is given before it is dialled again. */
  redialDelayMs?: number
  /** A connection that lasted this long was a good one: the next loss starts without a backoff. */
  stableMs?: number
  /** First wait after a failure; doubles with each further one, up to `maxBackoffMs`. */
  backoffMs?: number
  maxBackoffMs?: number
  /** `false`: do not announce the peer protocol and do not recognise peers by it. */
  recognise?: boolean
  /** For tests. */
  random?: () => number
  /** Which listed addresses may be dialled. For tests on 127.0.0.1; `isPublicDialAddress` otherwise. */
  addressFilter?: (addr: string) => boolean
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
  /** Relays seen on the discovery topics within `sightingTtlMs`, with an address that may be dialled. */
  sighted: number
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
  /** One pass: dial what is missing, read the list when due. */
  maintain(): Promise<void>
}

/** Where a place's peer came from. */
type Source = 'named' | 'list' | 'sighted'

type Place = {
  peerId: string
  addrs: string[]
  named: boolean
  source: Source
  state: 'waiting' | 'dialling' | 'connected'
  /** Not dialled before this time. */
  notBefore: number
  delayMs: number
  connectedAt: number
}

type IdentifiedPeer = { relay: boolean; gossipsub: boolean; hop: boolean }

const text = (value: unknown): string => (value as any)?.toString?.() ?? String(value)

function peerIdOfAddress(addr: string): string | null {
  const parts = addr.split('/')
  const index = parts.lastIndexOf('p2p')
  return index > 0 && parts[index + 1] ? parts[index + 1] : null
}

/** The shapes a listed address may have after its IP: what the relay's transports dial directly. */
const DIRECT_SHAPES = new Set([
  'tcp',
  'tcp/ws',
  'udp/quic-v1',
  'udp/webrtc-direct/certhash',
  'udp/webrtc-direct/certhash/certhash',
])
/** A TLS WebSocket with the server name of an AutoTLS certificate, checked by `isAutoTlsName`. */
const AUTO_TLS_SHAPE = 'tcp/tls/sni/ws'
const AUTO_TLS_NAME = /^([0-9a-f.:-]+)\.([0-9a-z]+)\.libp2p\.direct$/
/** The CID multicodec of a libp2p public key, as AutoTLS writes the peer id into its names. */
const LIBP2P_KEY_CODEC = 0x72

/** An IP address in the spelling the binary form of a multiaddr gives it. */
function canonicalIp(family: string, ip: string): string | null {
  try {
    return (multiaddr(multiaddr(`/${family}/${ip}`).bytes).getComponents()[0] as any)?.value ?? null
  } catch {
    return null
  }
}

/**
 * Whether `name` is the AutoTLS name of exactly this IP and peer id:
 * `<ip>.<peer id>.libp2p.direct`, the IP written with dashes and the peer id
 * as a base36 CID (libp2p's AutoTLS, answered by p2p-forge).
 *
 * The WebSocket transport dials `/ip4/<ip>/…/tls/sni/<name>/ws` as
 * `wss://<name>:<port>` and looks the name up. `libp2p.direct` answers with
 * the IP written in the name and nothing else, so for such a name the address
 * that is dialled is still the IP that was checked.
 */
function isAutoTlsName(name: string, family: string, ip: string, peerId: string): boolean {
  // No host name is longer, and the peer id is parsed out of this one.
  if (name.length > 253) return false
  const match = AUTO_TLS_NAME.exec(name.toLowerCase())
  if (match == null) return false
  const [, ipLabel, peerLabel] = match
  const written = family === 'ip4' ? ipLabel.replaceAll('-', '.') : ipLabel.replaceAll('-', ':')
  if (family === 'ip4' && !/^\d+(\.\d+){3}$/.test(written)) return false
  if (family === 'ip6' && written.includes('.')) return false
  const named = canonicalIp(family, written)
  if (named == null || named !== canonicalIp(family, ip)) return false
  try {
    const cid = CID.parse(peerLabel, base36)
    return cid.code === LIBP2P_KEY_CODEC && base58btc.encode(cid.multihash.bytes).slice(1) === peerId
  } catch {
    return false
  }
}

function isPublicIp(family: string, ip: string): boolean {
  if (isPrivateIp(ip) !== false) return false
  if (family === 'ip4') return Number(ip.split('.')[0]) < 224
  // Global unicast (2000::/3) only. The first group is written without
  // leading zeros, so four digits starting with 2 or 3 is exactly that range.
  return /^[23][0-9a-f]{3}:/.test(ip)
}

/**
 * Whether an address from an open source (the list, the discovery topics)
 * may be dialled: a public IP followed by one of the transports the relay
 * dials directly, and a peer id. Nothing else: no host names (the address
 * dialled is then the address checked, and no lookup is made for an entry), no
 * `/dnsaddr`, no circuit, nothing stacked behind the transport.
 *
 * One exception: a TLS WebSocket whose server name is the AutoTLS name of
 * that very IP and peer id (`/ip4/<ip>/tcp/<port>/tls/sni/<ip>.<peer id>.libp2p.direct/ws`),
 * which is what relays behind AutoTLS announce. See `isAutoTlsName`.
 *
 * A relay that is reachable by another host name only can be named in `RELAY_PEERS`.
 */
export function isPublicDialAddress(addr: string): boolean {
  let components: Array<{ name: string; value?: string | null }>
  try {
    // Through the binary form, so that the IP is in its canonical spelling.
    components = multiaddr(multiaddr(addr).bytes).getComponents() as any
  } catch {
    return false
  }
  const [host, ...rest] = components
  const last = rest.pop()
  if (host?.value == null || last?.name !== 'p2p' || !last.value) return false
  if (host.name !== 'ip4' && host.name !== 'ip6') return false
  const shape = rest.map((c) => c.name).join('/')
  if (shape === AUTO_TLS_SHAPE) {
    const sni = rest.find((c) => c.name === 'sni')?.value
    if (sni == null || !isAutoTlsName(sni, host.name, host.value, last.value)) return false
  } else if (!DIRECT_SHAPES.has(shape)) return false
  return isPublicIp(host.name, host.value)
}

/** One record of `@libp2p/pubsub-peer-discovery`: `{ publicKey: bytes = 1; repeated addrs: bytes = 2 }`. */
type DiscoveryRecord = { publicKey: Uint8Array; addrs: Uint8Array[] }

function readVarint(bytes: Uint8Array, at: number): [number, number] {
  let value = 0
  let shift = 0
  for (let i = at; i < bytes.length && shift < 35; i++) {
    value += (bytes[i] & 0x7f) * 2 ** shift
    if ((bytes[i] & 0x80) === 0) return [value, i + 1]
    shift += 7
  }
  throw new Error('bad varint')
}

/**
 * Reads a discovery record. A record that is too large, malformed or carries
 * too many addresses is refused whole (null): it comes from anybody on the topic.
 */
export function decodeDiscoveryRecord(bytes: Uint8Array): DiscoveryRecord | null {
  if (!(bytes instanceof Uint8Array) || bytes.length > MAX_SIGHTING_BYTES) return null
  const record: DiscoveryRecord = { publicKey: new Uint8Array(0), addrs: [] }
  try {
    let at = 0
    while (at < bytes.length) {
      let tag: number
      ;[tag, at] = readVarint(bytes, at)
      const field = Math.floor(tag / 8)
      const wire = tag & 7
      if (wire === 2) {
        let length: number
        ;[length, at] = readVarint(bytes, at)
        if (at + length > bytes.length) return null
        const value = bytes.subarray(at, at + length)
        at += length
        if (field === 1) record.publicKey = value
        else if (field === 2) {
          if (record.addrs.length >= MAX_SIGHTING_ADDRESSES) return null
          record.addrs.push(value)
        }
      } else if (wire === 0) {
        ;[, at] = readVarint(bytes, at)
      } else if (wire === 1 || wire === 5) {
        at += wire === 1 ? 8 : 4
        if (at > bytes.length) return null
      } else {
        return null
      }
    }
  } catch {
    return null
  }
  return record.publicKey.length > 0 ? record : null
}

const sameBytes = (a: Uint8Array, b: Uint8Array): boolean =>
  a.length === b.length && a.every((byte, i) => byte === b[i])

export class PeerRelayService implements PeerRelayServiceApi {
  readonly [Symbol.toStringTag] = '@le-space/orbitdb-relay-peer-relays'

  private readonly components: any
  private readonly init: Required<
    Omit<PeerRelayServiceInit, 'named' | 'discover' | 'random' | 'addressFilter' | 'sightingTopics'>
  >
  private readonly discover: PeerRelaySource | null
  private readonly random: () => number
  private readonly addressFilter: (addr: string) => boolean
  private readonly sightingTopics: Set<string>

  private readonly places = new Map<string, Place>()
  private candidates = new Map<string, PeerRelayCandidate>()
  /** Relays seen on the discovery topics, the one seen longest ago first. */
  private readonly sighted = new Map<string, { candidate: PeerRelayCandidate; seenAt: number }>()
  private pubsub: any = null
  /** Candidates not to dial yet: when they may be tried again, and the wait that led there. */
  private readonly backoff = new Map<string, { notBefore: number; delayMs: number }>()
  /** What identify said about each connected peer. */
  private readonly identified = new Map<string, IdentifiedPeer>()
  private readonly identifyWaiters = new Map<string, Set<() => void>>()

  private listReadAt = 0
  private listEverRead = false
  private timer: ReturnType<typeof setInterval> | null = null
  private soon: ReturnType<typeof setTimeout> | null = null
  private soonAt = 0
  private running: Promise<void> | null = null
  private again = false
  private started = false
  /** Aborted on stop: ends a list read and the dials that are under way. */
  private stopping = new AbortController()

  constructor(components: any, init: PeerRelayServiceInit = {}) {
    this.components = components
    this.init = {
      max: init.max ?? DEFAULT_PEER_RELAY_MAX,
      refreshMs: init.refreshMs ?? DEFAULT_PEER_RELAY_REFRESH_MS,
      listTimeoutMs: init.listTimeoutMs ?? 30_000,
      maintainMs: init.maintainMs ?? 30_000,
      dialTimeoutMs: init.dialTimeoutMs ?? 15_000,
      identifyTimeoutMs: init.identifyTimeoutMs ?? 10_000,
      redialDelayMs: init.redialDelayMs ?? 1_000,
      stableMs: init.stableMs ?? 60_000,
      backoffMs: init.backoffMs ?? 60_000,
      maxBackoffMs: init.maxBackoffMs ?? 60 * 60_000,
      recognise: init.recognise ?? true,
      sightingTtlMs: init.sightingTtlMs ?? DEFAULT_PEER_RELAY_SIGHTING_TTL_MS,
    }
    this.discover = init.discover ?? null
    this.sightingTopics = new Set((init.sightingTopics ?? []).filter((topic) => typeof topic === 'string' && topic !== ''))
    this.random = init.random ?? Math.random
    this.addressFilter = init.addressFilter ?? isPublicDialAddress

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
      else {
        this.places.set(peerId, {
          peerId,
          addrs: [addr],
          named: true,
          source: 'named',
          state: 'waiting',
          notBefore: 0,
          delayMs: 0,
          connectedAt: 0,
        })
      }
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
    if (place != null && place.state === 'connected') this.lost(place)
  }

  /**
   * A record on a discovery topic. It counts only if gossipsub verified its
   * signature and its author is the peer it names: a record about somebody
   * else is somebody's claim. Its addresses pass the same filter as a list
   * entry's; a peer with none left (an app, which has circuit and WebRTC
   * addresses only) is not kept.
   */
  private readonly onMessage = (event: any) => {
    const message = event?.detail
    if (message == null || !this.sightingTopics.has(message.topic)) return
    if (message.type !== 'signed' || message.from == null || message.key == null) return
    const peerId = text(message.from)
    if (peerId === text(this.components.peerId)) return
    const record = decodeDiscoveryRecord(message.data)
    if (record == null) return
    try {
      if (!sameBytes(record.publicKey, publicKeyToProtobuf(message.key))) return
    } catch {
      return
    }
    const multiaddrs: string[] = []
    for (const bytes of record.addrs) {
      if (multiaddrs.length >= PEER_RELAY_MAX_ADDRESSES) break
      let addr: string
      try {
        addr = multiaddr(bytes).toString()
      } catch {
        continue
      }
      const named = peerIdOfAddress(addr)
      if (named == null) addr = `${addr}/p2p/${peerId}`
      else if (named !== peerId) continue
      if (this.addressFilter(addr) && !multiaddrs.includes(addr)) multiaddrs.push(addr)
    }
    if (multiaddrs.length === 0) return
    const isNew = !this.sighted.has(peerId)
    // Re-inserted, so that the map stays ordered by when each was last seen.
    this.sighted.delete(peerId)
    this.sighted.set(peerId, { candidate: { peerId, multiaddrs }, seenAt: Date.now() })
    while (this.sighted.size > PEER_RELAY_MAX_SIGHTED) {
      this.sighted.delete(this.sighted.keys().next().value as string)
    }
    if (isNew && !this.places.has(peerId)) {
      log('saw relay candidate %s on %s', peerId, message.topic)
      this.maintainSoon(0)
    }
  }

  /** Relays seen within `sightingTtlMs`; older ones are forgotten. */
  private freshSightings(now: number): PeerRelayCandidate[] {
    const fresh: PeerRelayCandidate[] = []
    for (const [peerId, entry] of this.sighted) {
      if (now - entry.seenAt > this.init.sightingTtlMs) this.sighted.delete(peerId)
      else fresh.push(entry.candidate)
    }
    return fresh
  }

  /**
   * A kept peer relay has no connection any more. It is dialled again after a
   * short wait: a connection also drops when the database service reconnects
   * a subscriber on purpose. A connection that did not last `stableMs` does
   * not count as a good one, and the wait doubles from one loss to the next.
   */
  private lost(place: Place): void {
    const lasted = Date.now() - place.connectedAt
    if (lasted >= this.init.stableMs) place.delayMs = 0
    const wait = Math.max(this.init.redialDelayMs, place.delayMs)
    place.delayMs = Math.min(Math.max(place.delayMs * 2, this.init.backoffMs), this.init.maxBackoffMs)
    place.state = 'waiting'
    place.notBefore = Date.now() + wait
    log('lost %s, dialling again in %d s', place.peerId, Math.round(wait / 1000))
    this.maintainSoon(wait)
  }

  private wake(peerId: string): void {
    const waiters = this.identifyWaiters.get(peerId)
    if (waiters == null) return
    for (const resolve of Array.from(waiters)) resolve()
  }

  async start(): Promise<void> {
    this.stopping = new AbortController()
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
    if (this.sightingTopics.size > 0) {
      this.pubsub = this.components.pubsub ?? null
      if (this.pubsub?.addEventListener == null) {
        log('no pubsub: the discovery topics are not watched')
        this.pubsub = null
      } else {
        this.pubsub.addEventListener('message', this.onMessage)
      }
    }
    if (this.places.size === 0 && this.discover == null && this.pubsub == null) return
    log(
      '%d named, list %s, discovery topics %s, up to %d from the list and the topics',
      this.places.size,
      this.discover ? 'on' : 'off',
      this.pubsub ? Array.from(this.sightingTopics).join(', ') : 'off',
      this.init.max,
    )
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
    this.stopping.abort()
    this.pubsub?.removeEventListener?.('message', this.onMessage)
    this.pubsub = null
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

  /**
   * A relay the operator named is a peer relay from the start. A listed one
   * is only once a dial to it has completed and it answered: the entry alone
   * says nothing about the peer that carries that id.
   */
  private holdsPlace(peerId: string): boolean {
    const place = this.places.get(peerId)
    return place != null && (place.named || place.state === 'connected')
  }

  isKnownPeerRelay(peer: unknown): boolean {
    if (peer == null) return false
    const peerId = text(peer)
    return this.holdsPlace(peerId) || this.identified.get(peerId)?.relay === true
  }

  isPeerRelay(peer: unknown): boolean | Promise<boolean> {
    if (peer == null) return false
    const peerId = text(peer)
    if (this.holdsPlace(peerId)) return true
    const known = this.identified.get(peerId)
    if (known != null) return known.relay
    if (!this.init.recognise || this.openConnections(peerId).length === 0) return false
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
      sighted: this.freshSightings(now).length,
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

  /** A pass in `delayMs`, unless one is due sooner anyway. */
  private maintainSoon(delayMs: number): void {
    if (!this.started) return
    const at = Date.now() + delayMs + 10
    if (this.soon != null && this.soonAt <= at) return
    if (this.soon != null) clearTimeout(this.soon)
    this.soonAt = at
    this.soon = setTimeout(() => {
      this.soon = null
      void this.maintain()
    }, delayMs + 10)
    this.soon.unref?.()
  }

  private async maintainOnce(): Promise<void> {
    if (!this.started) return
    let now = Date.now()

    // Places that exist first, named ones among them: they do not wait for
    // the list.
    const dials: Array<Promise<void>> = []
    for (const place of this.places.values()) {
      if (place.state === 'waiting' && now >= place.notBefore) dials.push(this.dial(place))
    }

    if (this.discover != null && (!this.listEverRead || now - this.listReadAt >= this.init.refreshMs)) {
      await this.readList()
      if (!this.started) return
      now = Date.now()
    }

    const self = text(this.components.peerId)
    let taken = 0
    for (const place of this.places.values()) if (!place.named) taken++
    // The list first: a relay on the list and on a topic counts as listed.
    const pool = new Map<string, { candidate: PeerRelayCandidate; source: Source }>()
    for (const candidate of this.candidates.values()) pool.set(candidate.peerId, { candidate, source: 'list' })
    for (const candidate of this.freshSightings(now)) {
      if (!pool.has(candidate.peerId)) pool.set(candidate.peerId, { candidate, source: 'sighted' })
    }
    const free = Array.from(pool.values()).filter(({ candidate }) => {
      if (candidate.peerId === self || this.places.has(candidate.peerId)) return false
      const wait = this.backoff.get(candidate.peerId)
      return wait == null || now >= wait.notBefore
    })
    while (taken < this.init.max && free.length > 0) {
      const [{ candidate, source }] = free.splice(Math.floor(this.random() * free.length), 1)
      const place: Place = {
        peerId: candidate.peerId,
        addrs: candidate.multiaddrs,
        named: false,
        source,
        state: 'waiting',
        notBefore: 0,
        delayMs: this.backoff.get(candidate.peerId)?.delayMs ?? 0,
        connectedAt: 0,
      }
      this.places.set(candidate.peerId, place)
      taken++
      dials.push(this.dial(place))
    }
    await Promise.allSettled(dials)

    // A place that waits for its next dial gets a pass when that is due, not
    // only at the next interval.
    let next = Infinity
    for (const place of this.places.values()) {
      if (place.state === 'waiting') next = Math.min(next, place.notBefore)
    }
    const wait = next - Date.now()
    if (wait < this.init.maintainMs) this.maintainSoon(Math.max(wait, 0))
  }

  private async readList(): Promise<void> {
    // Whatever comes of it, the list is not asked again before the next
    // refresh is due.
    this.listReadAt = Date.now()
    this.listEverRead = true
    const signal = AbortSignal.any([this.stopping.signal, AbortSignal.timeout(this.init.listTimeoutMs)])
    try {
      const list = await new Promise<PeerRelayCandidate[]>((resolve, reject) => {
        // The read may not honour the signal, so the wait ends with it too.
        signal.addEventListener('abort', () => reject(new Error('timed out or stopped')), { once: true })
        this.discover!({ signal }).then(resolve, reject)
      })
      const next = new Map<string, PeerRelayCandidate>()
      for (const entry of list) {
        if (next.size >= PEER_RELAY_MAX_CANDIDATES) break
        if (typeof entry?.peerId !== 'string' || !Array.isArray(entry.multiaddrs) || next.has(entry.peerId)) continue
        // An address has to name the peer the entry is for, and to be one
        // this relay dials for a list entry.
        const multiaddrs = entry.multiaddrs
          .filter((addr) => typeof addr === 'string' && peerIdOfAddress(addr) === entry.peerId && this.addressFilter(addr))
          .slice(0, PEER_RELAY_MAX_ADDRESSES)
        if (multiaddrs.length > 0) next.set(entry.peerId, { peerId: entry.peerId, multiaddrs })
      }
      this.candidates = next
      // A backoff is kept until it has run out, also for a relay that is not
      // on the list at the moment.
      const now = Date.now()
      for (const [peerId, wait] of this.backoff) {
        if (now >= wait.notBefore && !next.has(peerId)) this.backoff.delete(peerId)
      }
      log('list read, %d relays', next.size)
    } catch (error: any) {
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
    // The peer may have gone while the dial was being checked; its disconnect
    // was then seen before this place was `connected`.
    if (reason === '' && this.openConnections(place.peerId).length === 0) reason = 'connection closed'
    if (reason === '') {
      place.state = 'connected'
      place.connectedAt = Date.now()
      this.backoff.delete(place.peerId)
      const from = { named: 'named', list: 'from the list', sighted: 'seen on a discovery topic' }[place.source]
      log('connected to %s (%s), %d connected', place.peerId, from, this.stats().connected)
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
    const wasConnected = this.openConnections(place.peerId).length > 0
    if (!place.named && wasConnected) {
      // Connected already, by its own doing or for another reason. It takes
      // the place if it is a relay; if not, nothing is done to it.
      await this.waitForIdentify(place.peerId, this.init.identifyTimeoutMs)
      if (!this.answers(place, this.identified.get(place.peerId))) return 'connected already, not as a relay'
      await this.tag(this.openConnections(place.peerId)[0]?.remotePeer)
      return ''
    }

    const addrs: Multiaddr[] = []
    for (const addr of place.addrs) {
      // The operator's own choice is dialled whatever its address.
      if (!place.named && !this.addressFilter(addr)) continue
      try {
        addrs.push(multiaddr(addr))
      } catch {
        // not a multiaddr
      }
    }
    if (addrs.length === 0) return 'no public address'

    const connection = await this.components.connectionManager.openConnection(addrs, {
      signal: AbortSignal.any([this.stopping.signal, AbortSignal.timeout(this.init.dialTimeoutMs)]),
    })
    if (text(connection?.remotePeer) !== place.peerId) return 'another peer answered'

    await this.waitForIdentify(place.peerId, this.init.identifyTimeoutMs)
    const known = this.identified.get(place.peerId)
    if (!this.answers(place, known)) {
      const why = known == null ? 'identify did not complete' : !known.gossipsub ? 'no gossipsub' : 'not a relay'
      if (place.named) {
        // Kept all the same: the operator named it.
        log('named relay %s is connected, but: %s', place.peerId, why)
      } else {
        // Only the connection this dial opened is closed. One that was there
        // before, or that the peer opened meanwhile, is not this service's.
        if (!wasConnected && connection?.direction === 'outbound') {
          await Promise.resolve(connection.close?.()).catch(() => {})
        }
        return why
      }
    }
    await this.tag(connection.remotePeer)
    return ''
  }

  /**
   * Whether an identified peer is a relay this place may keep. A relay seen on
   * a discovery topic has to announce the peer protocol; for a named or listed
   * one the circuit hop protocol does, as relays before the peer protocol
   * announce only that.
   */
  private answers(place: Place, known: IdentifiedPeer | undefined): boolean {
    if (known == null || !known.gossipsub) return false
    return known.relay || (known.hop && place.source !== 'sighted')
  }

  /** The peer store entry is dropped on disconnect, so the tag is set again on every connect. */
  private async tag(peer: unknown): Promise<void> {
    if (peer == null) return
    await Promise.resolve(
      this.components.peerStore?.merge?.(peer, {
        tags: { [PEER_RELAY_TAG]: { value: PEER_RELAY_TAG_VALUE } },
      }),
    ).catch(() => {})
  }

  private openConnections(peerId: string): any[] {
    try {
      const connections = this.components.connectionManager.getConnections()
      return Array.isArray(connections)
        ? connections.filter((c: any) => c?.status === 'open' && text(c.remotePeer) === peerId)
        : []
    } catch {
      return []
    }
  }

  private async waitForIdentify(peerId: string, timeoutMs: number): Promise<void> {
    if (this.identified.has(peerId) || this.stopping.signal.aborted) return
    await new Promise<void>((resolve) => {
      const waiters = this.identifyWaiters.get(peerId) ?? new Set<() => void>()
      this.identifyWaiters.set(peerId, waiters)
      const done = () => {
        clearTimeout(timer)
        waiters.delete(done)
        if (waiters.size === 0 && this.identifyWaiters.get(peerId) === waiters) this.identifyWaiters.delete(peerId)
        resolve()
      }
      const timer = setTimeout(done, timeoutMs)
      timer.unref?.()
      waiters.add(done)
    })
  }
}

export function peerRelayService(init: PeerRelayServiceInit = {}) {
  return (components: any): PeerRelayService => new PeerRelayService(components, init)
}
