import { noise } from '@chainsafe/libp2p-noise'
import { connectionManagerLimitsFromEnv } from '../services/client-limits.js'
import { quic } from '@chainsafe/libp2p-quic'
import { yamux } from '@chainsafe/libp2p-yamux'
import { circuitRelayTransport, circuitRelayServer } from '@libp2p/circuit-relay-v2'
import { identify, identifyPush } from '@libp2p/identify'
import { webRTC, webRTCDirect } from '@libp2p/webrtc'
import { webSockets } from '@libp2p/websockets'
import { gossipsub } from '@libp2p/gossipsub'
import { pubsubPeerDiscovery } from '@libp2p/pubsub-peer-discovery'
import { kadDHT, removePrivateAddressesMapper } from '@libp2p/kad-dht'
import { bootstrap } from '@libp2p/bootstrap'
import { tcp } from '@libp2p/tcp'
import { announceFilter } from './announce-addresses.js'
import { withoutOrbitdbHeadsAnnouncements } from '../services/identify-announcements.js'
import { withReservationTimers } from '../services/reservation-timers.js'
import { ping } from '@libp2p/ping'
import { autoNAT } from '@libp2p/autonat'
import { dcutr } from '@libp2p/dcutr'
import { autoTLS } from '@ipshipyard/libp2p-auto-tls'
import { http } from '@libp2p/http'
import { keychain } from '@libp2p/keychain'
import { prometheusMetrics } from '@libp2p/prometheus-metrics'
import type { PrivateKey } from '@libp2p/interface'
import { RELAY_VERSION } from '../version.js'
import type { Datastore } from 'interface-datastore'

import {
  getCircuitRelayDefaultDataLimitBytes,
  getCircuitRelayDefaultDurationLimitMs,
  getCircuitRelayHopTimeoutMs,
  getCircuitRelayMaxReservations,
  getCircuitRelayReservationTtlMs,
} from './circuit-relay-env.js'
import { IPFS_PUBLIC_BOOTSTRAP_LIST } from './ipfs-bootstrap-peers.js'
import { gossipsubBoundsFromEnv, pubsubDiscoveryTopicsFromEnv } from './peer-relays-env.js'
import { trackUnreadableSubscriptions } from '../services/unreadable-subscriptions.js'
import { heldOpenLimitsEnabled, heldOpenLimitsFromEnv } from './held-open-env.js'

/**
 * gossipsub with the bounds the operator set (`RELAY_PUBSUB_MAX_*`). With
 * none set, gossipsub's own defaults. When held-open databases may be closed
 * (`RELAY_HELD_OPEN_*`), the relay also notes the peers whose subscriptions
 * gossipsub refused to read (`src/services/unreadable-subscriptions.ts`).
 *
 * `decodeRpcLimits` is replaced whole when passed as an option, and its
 * defaults are not exported, so the one limit is set on the service instead.
 */
function gossipsubWithBounds(options: Record<string, unknown>) {
  const { maxSubscriptions, maxTopicBytesPerPeer } = gossipsubBoundsFromEnv()
  const factory = gossipsub({
    ...options,
    ...(maxTopicBytesPerPeer != null ? { maxTopicBytesPerPeer } : {}),
  } as any)
  return (components: any) => {
    const service: any = factory(components)
    // Before any peer connects: an RPC with subscriptions gossipsub cannot
    // read must not make that peer's databases look unfollowed. Only when
    // databases may be closed; otherwise nothing reads it.
    if (heldOpenLimitsEnabled(heldOpenLimitsFromEnv(process.env, () => {}))) {
      trackUnreadableSubscriptions(service)
    }
    if (maxSubscriptions != null) {
      service.decodeRpcLimits = { ...service.decodeRpcLimits, maxSubscriptions }
    }
    // gossipsub 17 and later keep the bound on the service; 16 has none.
    if (maxTopicBytesPerPeer != null && !('maxTopicBytesPerPeer' in service)) {
      console.warn(
        '⚠️  RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER has no effect: the installed @libp2p/gossipsub has no per-peer topic bound (17 and later have)',
      )
    }
    return service
  }
}

/** Read env at config build time so tests (and multiple `startRelay` calls) can change ports between runs. */
function readRelayListenEnv() {
  const appendAnnounce =
    (process.env.NODE_ENV === 'development' ? process.env.VITE_APPEND_ANNOUNCE_DEV : process.env.VITE_APPEND_ANNOUNCE) ||
    ''

  const appendAnnounceArray = appendAnnounce
    .split(',')
    .map((addr) => addr.trim())
    .filter(Boolean)

  const tcpPort = Number(process.env.RELAY_TCP_PORT || 9091)
  const wsPort = Number(process.env.RELAY_WS_PORT || 9092)
  const webrtcPort = Number(process.env.RELAY_WEBRTC_PORT || 9093)
  const quicPort = Number(process.env.RELAY_QUIC_PORT || 9094)
  const listenIpv4 = process.env.RELAY_LISTEN_IPV4 || '0.0.0.0'
  const listenIpv6 = process.env.RELAY_LISTEN_IPV6 || '::'
  const disableIpv6 = process.env.RELAY_DISABLE_IPV6 === 'true' || process.env.RELAY_DISABLE_IPV6 === '1'
  const disableWebRtc =
    process.env.RELAY_DISABLE_WEBRTC === 'true' || process.env.RELAY_DISABLE_WEBRTC === '1'
  const disableQuic = process.env.RELAY_DISABLE_QUIC === 'true' || process.env.RELAY_DISABLE_QUIC === '1'
  const disableBootstrap =
    process.env.RELAY_DISABLE_BOOTSTRAP === 'true' || process.env.RELAY_DISABLE_BOOTSTRAP === '1'
  const disableAutoNAT =
    process.env.RELAY_DISABLE_AUTONAT === 'true' || process.env.RELAY_DISABLE_AUTONAT === '1'
  const disableDHT =
    process.env.RELAY_DISABLE_DHT === 'true' || process.env.RELAY_DISABLE_DHT === '1'

  const pubsubTopics = pubsubDiscoveryTopicsFromEnv()

  return {
    appendAnnounceArray,
    tcpPort,
    wsPort,
    webrtcPort,
    quicPort,
    listenIpv4,
    listenIpv6,
    disableIpv6,
    disableWebRtc,
    disableQuic,
    disableBootstrap,
    disableAutoNAT,
    disableDHT,
    pubsubTopics,
  }
}

type ExtraServiceFactories = Record<string, (components: any) => unknown>

/**
 * What the relay says it is when a peer identifies it (libp2p identify's `agentVersion`):
 * `orbitdb-relay/<version> node/<version>`. libp2p's own would be `js-libp2p/<version> node/…`,
 * which tells an app nothing about the relay it reached. An app reads it from its peer store
 * (metadata `AgentVersion`) after identify, to show which version a relay runs.
 */
export const relayUserAgent = (): string => `orbitdb-relay/${RELAY_VERSION} node/${process.versions.node}`

export const createLibp2pConfig = (
  privateKey: PrivateKey,
  datastore: Datastore,
  extraServices: ExtraServiceFactories = {},
) => {
  const e = readRelayListenEnv()

  return {
    privateKey,
    datastore,
    nodeInfo: { userAgent: relayUserAgent() },
    metrics: prometheusMetrics(),
    addresses: {
      listen: [
        `/ip4/${e.listenIpv4}/tcp/${e.tcpPort}`,
        `/ip4/${e.listenIpv4}/tcp/${e.wsPort}/ws`,
        ...(!e.disableQuic ? [`/ip4/${e.listenIpv4}/udp/${e.quicPort}/quic-v1`] : []),
        ...(!e.disableWebRtc ? [`/ip4/${e.listenIpv4}/udp/${e.webrtcPort}/webrtc-direct`] : []),
        ...(!e.disableIpv6
          ? [
              `/ip6/${e.listenIpv6}/tcp/${e.tcpPort}`,
              `/ip6/${e.listenIpv6}/tcp/${e.wsPort}/ws`,
              ...(!e.disableQuic ? [`/ip6/${e.listenIpv6}/udp/${e.quicPort}/quic-v1`] : []),
              ...(!e.disableWebRtc ? [`/ip6/${e.listenIpv6}/udp/${e.webrtcPort}/webrtc-direct`] : []),
            ]
          : []),
      ],
      ...(e.appendAnnounceArray.length > 0 && { appendAnnounce: e.appendAnnounceArray }),
      // Same hygiene the HTTP surface has always applied, now where the
      // addresses actually leave the node: identify and circuit-relay
      // reservations used to hand out the raw list (#48).
      announceFilter,
    },
    transports: [
      circuitRelayTransport(),
      tcp(),
      ...(!e.disableQuic ? [quic()] : []),
      ...(!e.disableWebRtc ? [webRTC(), webRTCDirect()] : []),
      webSockets(),
    ],
    peerDiscovery: [
      ...(!e.disableBootstrap
        ? [
            bootstrap({
              list: IPFS_PUBLIC_BOOTSTRAP_LIST,
            }),
          ]
        : []),
      pubsubPeerDiscovery({
        interval: 5000,
        topics: e.pubsubTopics,
        listenOnly: false,
        emitSelf: true,
      } as any),
    ],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    services: {
      ping: ping(),
      ...(!e.disableAutoNAT && {
        autonat: autoNAT(),
      }),
      dcutr: dcutr(),
      ...(!e.disableDHT && {
        aminoDHT: kadDHT({
          protocol: '/ipfs/kad/1.0.0',
          peerInfoMapper: removePrivateAddressesMapper,
        }),
      }),
      // The library ends a renewed reservation too early, and a reloaded
      // browser's by the timer of the one before (services/reservation-timers.ts).
      relay: withReservationTimers(
        circuitRelayServer({
          hopTimeout: getCircuitRelayHopTimeoutMs(),
          reservations: {
            maxReservations: getCircuitRelayMaxReservations(),
            reservationTtl: getCircuitRelayReservationTtlMs(),
            defaultDataLimit: getCircuitRelayDefaultDataLimitBytes(),
            defaultDurationLimit: getCircuitRelayDefaultDurationLimitMs(),
          },
        }),
      ),
      // One `/orbitdb/heads/<address>` per database is answered but not
      // announced: announcing it grew identify past the clients' 8 KiB limit,
      // pushed the whole list to every peer on each database open or close,
      // and handed every peer the list of databases held here (#50, #51).
      identify: withoutOrbitdbHeadsAnnouncements(identify()),
      identifyPush: withoutOrbitdbHeadsAnnouncements(identifyPush()),
      pubsub: gossipsubWithBounds({
        allowPublishToZeroTopicPeers: true,
        // Neutralise gossipsub's punitive peer scoring for this relay. Every
        // browser reaches the relay through the same Caddy WSS proxy, so from
        // libp2p's view they all share one source IP (127.0.0.1). With the
        // default scoring, once more than IPColocationFactorThreshold (10)
        // browser connections are live on that IP, each peer is penalised
        // -5·(peers−10)² (P6), and the connection churn of a busy session adds
        // the behaviour penalty (P7). Their score goes negative and the relay
        // stops grafting them into the mesh ("GRAFT: ignoring peer with
        // negative score"), so it silently stops delivering — observed
        // accumulating over a heavy test session until replication timed out.
        // A pinning relay legitimately serves many short-lived, co-located
        // browser peers, so disable the two penalty weights (both must be ≤ 0;
        // 0 disables). With no topic score params configured, this keeps every
        // peer's score at 0 and always graftable.
        scoreParams: {
          IPColocationFactorWeight: 0,
          behaviourPenaltyWeight: 0,
        },
      }),
      ...(!process.env.disableAutoTLS && {
        // AutoTLS 2.x talks to registration.libp2p.direct through the libp2p
        // `http` service - `this.components.http.fetch(...)` - and fails with
        // `MissingServiceError: http not set` when nothing registers it. 1.x did
        // not need this, and the change is not called out in its release notes:
        // the certificate simply never arrives, on a node whose addresses and
        // CSR are both fine.
        http: http(),
        autoTLS: autoTLS({
          autoConfirmAddress: true,
          ...(process.env.STAGING === 'true' && {
            acmeDirectory: 'https://acme-staging-v02.api.letsencrypt.org/directory',
          }),
        }),
      }),
      keychain: keychain(),
      ...extraServices,
    },
    connectionGater: {
      denyDialMultiaddr: async () => false,
    },
    connectionManager: {
      // Bound established connections. When bootstrap is enabled the relay joins
      // the public IPFS/DHT swarm (needed for AutoNAT to confirm a public address
      // and for AutoTLS to provision), which can otherwise grow connections
      // unboundedly on a single relay. Generous default so the relay keeps
      // serving many browser clients; env-overridable.
      maxConnections: Number(process.env.RELAY_MAX_CONNECTIONS || 1024),
      // Per host, libp2p limits new and pending inbound connections. Behind
      // the proxy every browser is the same host (127.0.0.1), so these are
      // limits for all browsers together; the limits per client are taken by
      // the client's own IP instead (services/client-limits.ts).
      ...connectionManagerLimitsFromEnv(),
    },
  } as any
}
