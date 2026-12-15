/**
 * Peer relays and pubsub bounds, as the environment sets them.
 *
 * Everything here is off or at its library default when nothing is set,
 * except that a relay watches the pubsub discovery topics for other relays
 * (`RELAY_PEER_DISCOVERY` unset means `pubsub`).
 * What each variable does is in
 * `docs/docusaurus/docs/reference/environment-variables.md` and
 * `docs/docusaurus/docs/concepts/peer-relays.md`.
 */
import {
  DEFAULT_PEER_RELAY_MAX,
  DEFAULT_PEER_RELAY_SIGHTING_TTL_MS,
  DEFAULT_PEER_RELAY_REFRESH_MS,
  type PeerRelayCandidate,
  type PeerRelayServiceInit,
  type PeerRelaySource,
} from '../services/peer-relays.js'

export const DEFAULT_PEER_RELAY_ALEPH_PROFILE = 'orbitdb-relay'
/** The discovery topic of Le Space's relays and apps. */
export const DEFAULT_PUBSUB_DISCOVERY_TOPIC = 'todo._peer-discovery._p2p._pubsub'
/** What `RELAY_PEER_DISCOVERY` means when it is unset. */
export const DEFAULT_PEER_RELAY_DISCOVERY = ['pubsub']
const DISCOVERY_SOURCES = ['pubsub', 'aleph']

type Env = Record<string, string | undefined>

const OFF = ['0', 'false', 'off', 'no']

function list(raw: string | undefined): string[] {
  return (raw ?? '')
    .split(',')
    .map((entry) => entry.trim())
    .filter(Boolean)
}

/**
 * The pubsub discovery topics: `PUBSUB_TOPICS`, else `VITE_PUBSUB_TOPICS`,
 * else `todo._peer-discovery._p2p._pubsub`. The relay publishes its own
 * addresses there (`config/libp2p.ts`) and watches them for other relays.
 */
export function pubsubDiscoveryTopicsFromEnv(env: Env = process.env): string[] {
  const topics = list(env.PUBSUB_TOPICS || env.VITE_PUBSUB_TOPICS)
  return topics.length > 0 ? topics : [DEFAULT_PUBSUB_DISCOVERY_TOPIC]
}

/**
 * `RELAY_PEER_DISCOVERY`: comma-separated sources of candidate relays,
 * `pubsub` and `aleph`. Unset means `pubsub`; `off` (or `0`, `false`, `no`)
 * means none. An unknown entry is reported and left out.
 */
export function peerRelayDiscoveryFromEnv(env: Env = process.env): Set<string> {
  const raw = env.RELAY_PEER_DISCOVERY?.trim().toLowerCase()
  if (raw == null || raw === '') return new Set(DEFAULT_PEER_RELAY_DISCOVERY)
  const entries = list(raw)
  if (entries.some((entry) => OFF.includes(entry))) return new Set()
  const known = new Set<string>()
  for (const entry of entries) {
    if (DISCOVERY_SOURCES.includes(entry)) known.add(entry)
    else console.warn(`⚠️  RELAY_PEER_DISCOVERY: "${entry}" is not known (only "pubsub", "aleph" or "off"); left out`)
  }
  return known
}

/** A whole number of at least `min`, or `fallback` when unset or unreadable. */
function wholeNumber(raw: string | undefined, fallback: number, min: number): number {
  const trimmed = raw?.trim()
  if (trimmed == null || trimmed === '') return fallback
  const parsed = Number(trimmed)
  return Number.isInteger(parsed) && parsed >= min ? parsed : fallback
}

export type AlephPeerRelaySourceOptions = {
  profile?: string | string[]
  registrationId?: string | string[]
  apiHost?: string
  channel?: string
  ref?: string
  requireDualKeyAttestation?: boolean
  /** Replaces the global `fetch`; the tests pass their own. */
  fetch?: typeof fetch
}

/** Pages of the list that are read, 50 posts each. */
export const ALEPH_PEER_RELAY_PAGES = 5

/**
 * The relays announced on Aleph, read with `@le-space/aleph-bootstrap`, the
 * package the apps use. The package is loaded on the first read, so a relay
 * that does not use the list does not load it.
 *
 * `browserDialableOnly: false`: this is a server, it can dial TCP and QUIC.
 *
 * `discoverAlephBootstrapRecords` stops at the first page that yields a
 * usable relay, which is what an app wants: one relay to start from. Here the
 * choice among the candidates is random, so each of the first
 * `ALEPH_PEER_RELAY_PAGES` pages is asked for by itself and the results are
 * put together, the newer record of a peer first.
 *
 * The package keeps public addresses only; the peer relay service applies its
 * own, narrower rule to every address before it dials.
 */
export function alephPeerRelaySource(options: AlephPeerRelaySourceOptions = {}): PeerRelaySource {
  return async ({ signal }): Promise<PeerRelayCandidate[]> => {
    const { discoverAlephBootstrapRecords, filterPublicMultiaddrs } = await import('@le-space/aleph-bootstrap')
    const baseFetch = options.fetch ?? globalThis.fetch
    const candidates = new Map<string, PeerRelayCandidate>()
    for (let page = 1; page <= ALEPH_PEER_RELAY_PAGES; page++) {
      signal.throwIfAborted()
      const records = await discoverAlephBootstrapRecords({
        profile: options.profile ?? DEFAULT_PEER_RELAY_ALEPH_PROFILE,
        ...(options.registrationId != null ? { registrationId: options.registrationId } : {}),
        ...(options.apiHost ? { apiHost: options.apiHost } : {}),
        ...(options.channel ? { channel: options.channel } : {}),
        ...(options.ref ? { ref: options.ref } : {}),
        ...(options.requireDualKeyAttestation ? { requireDualKeyAttestation: true } : {}),
        // The package sets no deadline on its requests; this one ends with the read.
        fetch: ((input: any, init?: any) => baseFetch(input, { ...init, signal })) as typeof fetch,
        browserDialableOnly: false,
        page,
        maxPages: 1,
      })
      for (const record of records) {
        const content = record.content
        if (content == null || typeof content.peerId !== 'string' || candidates.has(content.peerId)) continue
        const multiaddrs = filterPublicMultiaddrs(content.multiaddrs ?? [], { browserDialableOnly: false })
        if (multiaddrs.length > 0) candidates.set(content.peerId, { peerId: content.peerId, multiaddrs })
      }
    }
    return Array.from(candidates.values())
  }
}

/**
 * - `RELAY_PEERS`: multiaddrs of relays to stay connected to, comma-separated.
 * - `RELAY_PEER_DISCOVERY` (`peerRelayDiscoveryFromEnv`, default `pubsub`):
 *   `pubsub` takes relays seen on the discovery topics
 *   (`pubsubDiscoveryTopicsFromEnv`), `RELAY_PEER_SIGHTING_TTL_MS` (default 10
 *   min) after their last record; `aleph` takes relays from the Aleph list, scoped
 *   by `RELAY_PEER_ALEPH_PROFILE` (default `orbitdb-relay`),
 *   `RELAY_PEER_ALEPH_REGISTRATION_ID`, `RELAY_PEER_ALEPH_API_HOST`,
 *   `RELAY_PEER_ALEPH_CHANNEL`, `RELAY_PEER_ALEPH_REF` and
 *   `RELAY_PEER_ALEPH_REQUIRE_ATTESTATION`.
 * - `RELAY_PEER_MAX` (default 8), `RELAY_PEER_REFRESH_MS` (default 15 min).
 * - `RELAY_PEER_PROTOCOL=off`: neither announce nor recognise the peer protocol.
 *
 * @param overrides `fetch` for the Aleph reads (tests)
 */
export function peerRelayInitFromEnv(
  env: Env = process.env,
  overrides: { fetch?: typeof fetch } = {},
): PeerRelayServiceInit {
  const discovery = peerRelayDiscoveryFromEnv(env)
  const registrationId = list(env.RELAY_PEER_ALEPH_REGISTRATION_ID)
  const profile = list(env.RELAY_PEER_ALEPH_PROFILE)
  return {
    named: list(env.RELAY_PEERS),
    sightingTopics: discovery.has('pubsub') ? pubsubDiscoveryTopicsFromEnv(env) : [],
    sightingTtlMs: wholeNumber(env.RELAY_PEER_SIGHTING_TTL_MS, DEFAULT_PEER_RELAY_SIGHTING_TTL_MS, 60_000),
    discover:
      discovery.has('aleph')
        ? alephPeerRelaySource({
            profile: profile.length > 0 ? profile : DEFAULT_PEER_RELAY_ALEPH_PROFILE,
            ...(registrationId.length > 0 ? { registrationId } : {}),
            apiHost: env.RELAY_PEER_ALEPH_API_HOST?.trim() || undefined,
            channel: env.RELAY_PEER_ALEPH_CHANNEL?.trim() || undefined,
            ref: env.RELAY_PEER_ALEPH_REF?.trim() || undefined,
            requireDualKeyAttestation: ['1', 'true', 'on', 'yes'].includes(
              env.RELAY_PEER_ALEPH_REQUIRE_ATTESTATION?.trim().toLowerCase() ?? '',
            ),
            fetch: overrides.fetch,
          })
        : null,
    max: wholeNumber(env.RELAY_PEER_MAX, DEFAULT_PEER_RELAY_MAX, 0),
    refreshMs: wholeNumber(env.RELAY_PEER_REFRESH_MS, DEFAULT_PEER_RELAY_REFRESH_MS, 60_000),
    recognise: !OFF.includes(env.RELAY_PEER_PROTOCOL?.trim().toLowerCase() ?? ''),
  }
}

/**
 * gossipsub's bounds on what one peer may tell this relay about its topics.
 * Unset, gossipsub's own defaults apply and nothing is passed.
 *
 * - `RELAY_PUBSUB_MAX_SUBSCRIPTIONS` → `decodeRpcLimits.maxSubscriptions`
 *   (gossipsub's default 5,000): subscriptions in one message. A message with
 *   more is not read at all.
 * - `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` → `maxTopicBytesPerPeer`
 *   (gossipsub 17 and later; its default 1 MiB): memory for the topics of one
 *   peer. Each topic is charged its length plus 1,024 bytes, so 1 MiB holds
 *   the first 968 OrbitDB topics of a peer and later ones are dropped.
 *   gossipsub 16, which this package pins, has no such bound and ignores it.
 */
export function gossipsubBoundsFromEnv(env: Env = process.env): {
  maxSubscriptions?: number
  maxTopicBytesPerPeer?: number
} {
  const maxSubscriptions = wholeNumber(env.RELAY_PUBSUB_MAX_SUBSCRIPTIONS, 0, 1)
  const maxTopicBytesPerPeer = wholeNumber(env.RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER, 0, 1)
  return {
    ...(maxSubscriptions > 0 ? { maxSubscriptions } : {}),
    ...(maxTopicBytesPerPeer > 0 ? { maxTopicBytesPerPeer } : {}),
  }
}
