---
id: environment-variables
title: Environment variables
description: The complete list of environment variables orbitdb-relay reads, with defaults, enumerated from source.
---

# Environment variables

Almost all configuration is done through environment variables (the CLI only takes
[`--test`](./cli.md)). This page enumerates **every** variable the relay reads, grouped by concern,
with defaults taken from the source. See
[`.env.example`](https://github.com/NiKrause/orbitdb-relay/blob/main/.env.example) for a
copy-and-edit template.

Boolean variables are truthy when set to `true` or `1` (unless noted otherwise).

## Listeners & transports

Read in `src/config/libp2p.ts`.

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_TCP_PORT` | `9091` | libp2p TCP listener port. |
| `RELAY_WS_PORT` | `9092` | libp2p WebSocket listener port (AutoTLS adds the secure `/tls/ws` address at runtime). |
| `RELAY_WEBRTC_PORT` | `9093` | WebRTC-direct UDP listener port. |
| `RELAY_QUIC_PORT` | `9094` | QUIC UDP listener port. |
| `RELAY_LISTEN_IPV4` | `0.0.0.0` | IPv4 bind address for all listeners. |
| `RELAY_LISTEN_IPV6` | `::` | IPv6 bind address for all listeners. |
| `RELAY_DISABLE_IPV6` | `false` | Disable all IPv6 listeners. |
| `RELAY_DISABLE_QUIC` | `false` | Disable the QUIC transport + listener. |
| `RELAY_DISABLE_WEBRTC` | `false` | Disable the WebRTC / WebRTC-direct transports + UDP listener (useful on constrained or crash-prone hosts). |
| `RELAY_DISABLE_BOOTSTRAP` | `false` | Do not dial the public IPFS/Kubo bootstrap peers (isolated networks). |
| `RELAY_DISABLE_AUTONAT` | `false` | Disable the AutoNAT service. |
| `RELAY_DISABLE_DHT` | `false` | Disable the Amino (IPFS) kad-DHT service. |
| `RELAY_MAX_CONNECTIONS` | `1024` | Upper bound on established libp2p connections. |
| `RELAY_INBOUND_CONNECTION_THRESHOLD` | `200` | New inbound connections per second and host. Behind the proxy every browser is the same host (127.0.0.1), so this is a limit for all of them together; the limits per client are below. |
| `RELAY_MAX_INCOMING_PENDING_CONNECTIONS` | `256` | Inbound connections still being upgraded at once, for all hosts. |
| `RELAY_WS_NEW_PER_SECOND_PER_IP` | `10` | New WebSocket connections per second per client, by its own IP: behind the proxy on this machine the last address in `X-Forwarded-For` (`src/services/client-limits.ts`). |
| `RELAY_WS_MAX_OPEN_PER_IP` | `64` | Open WebSocket connections per client at a time. An upgrade over either limit is answered `429`. |
| `VITE_APPEND_ANNOUNCE` | *(empty)* | Comma-separated public multiaddrs to advertise (behind NAT/VPS). Keep WS as plain `/ws`; AutoTLS adds `/tls/ws`. |
| `VITE_APPEND_ANNOUNCE_DEV` | *(empty)* | Used **instead** of `VITE_APPEND_ANNOUNCE` when `NODE_ENV=development`. |
| `NODE_ENV` | *(unset)* | When `development`, the relay reads `VITE_APPEND_ANNOUNCE_DEV` for announce addresses. |

## TLS

Read in `src/config/libp2p.ts`. **Note the lowercase name** `disableAutoTLS`.

| Variable | Default | Description |
| --- | --- | --- |
| `disableAutoTLS` | *(unset)* | Set to any non-empty value to disable AutoTLS. Leave unset for secure WSS via `libp2p.direct`. |
| `STAGING` | `false` | When `true`, use the Let's Encrypt **staging** ACME directory (for testing; certificates are untrusted). |

## Discovery & identity

Read in `src/config/libp2p.ts`, `src/config/orbitdb-inbound-filter-env.ts`, and `src/relay.ts`.

| Variable | Default | Description |
| --- | --- | --- |
| `PUBSUB_TOPICS` | `todo._peer-discovery._p2p._pubsub` | Comma-separated pubsub peer-discovery topics. |
| `VITE_PUBSUB_TOPICS` | *(unset)* | Fallback source for `PUBSUB_TOPICS` if the latter is unset. |
| `RELAY_REQUIRE_ORBITDB_HEADS_PROTOCOL` | `false` | When true, inbound peers must advertise at least one `/orbitdb/heads/*` protocol (from Identify) or they are disconnected. Outbound dials are unaffected. Another orbitdb-relay does not advertise these protocols (it answers them without announcing), so it is disconnected too. |
| `RELAY_ACCESS_CONTROLLERS` | *(unset)* | Comma-separated modules with additional OrbitDB access controllers to register (see [Access controllers](../guides/access-controllers.md#registering-your-own)). Paths resolve against the working directory, package names from where orbitdb-relay is installed. The relay does not start if one cannot be loaded. |
| `RELAY_PRIV_KEY` | *(unset)* | Hex protobuf private key to inject a deterministic PeerId (applies with or without `--test`). |
| `TEST_PRIVATE_KEY` | *(unset)* | Hex protobuf private key used only when `--test` is passed. |

## Peer relays

Read in `src/config/peer-relays-env.ts`. With nothing set the relay watches the pubsub discovery topics (`PUBSUB_TOPICS`) and dials the
relays it sees there, up to `RELAY_PEER_MAX`. What the variables do together is in [Peer relays](../concepts/peer-relays.md).

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_PEERS` | *(unset)* | Comma-separated multiaddrs of relays to stay connected to, each ending in `/p2p/<peer id>`. Always dialled, whatever the address, and not counted against `RELAY_PEER_MAX`. |
| `RELAY_PEER_DISCOVERY` | `pubsub` | Comma-separated sources of candidate relays. `pubsub`: relays seen on the discovery topics (`PUBSUB_TOPICS`), which must announce `/orbitdb-relay/peer/1.0.0` to keep a place. `aleph`: relays from the list of announced relays on Aleph (`@le-space/aleph-bootstrap`). Both are open, so only public IP addresses are dialled, and AutoTLS addresses whose `libp2p.direct` name is that IP and peer id; other host names are not. `off`: neither. |
| `RELAY_PEER_MAX` | `8` | How many relays from the list and the topics together are kept connected, chosen at random. `0` keeps none. |
| `RELAY_PEER_SIGHTING_TTL_MS` | `600000` (10 min) | How long a relay seen on a discovery topic stays a candidate after its last record. At least `60000`. |
| `RELAY_PEER_REFRESH_MS` | `900000` (15 min) | How often the list is read again. At least `60000`. |
| `RELAY_PEER_ALEPH_PROFILE` | `orbitdb-relay` | Relay profile to take from the list; comma-separated for several. |
| `RELAY_PEER_ALEPH_REGISTRATION_ID` | *(unset)* | Take only registrations under this id (comma-separated for several), e.g. `relay:orbitdb-relay:orbitdb-relay`. An id also matches itself followed by `:` and a suffix. |
| `RELAY_PEER_ALEPH_API_HOST` | `https://api.aleph.im` | Aleph API to read the list from. |
| `RELAY_PEER_ALEPH_CHANNEL` | `simple-todo` | Aleph channel of the list. |
| `RELAY_PEER_ALEPH_REF` | `simple-todo-bootstrap` | Aleph ref of the list. |
| `RELAY_PEER_ALEPH_REQUIRE_ATTESTATION` | `false` | `true`/`1`: take only records with a verified dual-key attestation. |
| `RELAY_PEER_PROTOCOL` | `on` | `off`/`false`/`0`: do not announce `/orbitdb-relay/peer/1.0.0` and do not recognise peers by it. On by default, also with none of the variables above set: a peer that announces it is treated as a relay, and the databases it is subscribed to are not taken because of that. |

## Pubsub bounds

Read in `src/config/peer-relays-env.ts`. Unset, gossipsub's own defaults apply. What they mean in
databases and what raising them costs is in
[Peer relays](../concepts/peer-relays.md#pubsub-bounds).

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_PUBSUB_MAX_SUBSCRIPTIONS` | gossipsub's (`5000`) | `decodeRpcLimits.maxSubscriptions`: subscriptions one pubsub message may carry. A message with more is not read at all. With `RELAY_HELD_OPEN_*` set, a peer whose subscriptions were not read keeps every database open while it is connected. |
| `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` | gossipsub's (`1048576`) | `maxTopicBytesPerPeer`: memory for the topics of one connected peer, 1,083 bytes for each OrbitDB database, so 968 databases by default. Needs gossipsub 17 or later; with gossipsub 16, which this package installs, there is no such bound and the variable has no effect. |

## Held-open databases

Read in `src/config/held-open-env.ts`. Both are off until set: with neither, the relay never closes
a database it holds open. What "follows" means, what stays on disk and how a database is opened
again is in [Closing databases nobody follows](../concepts/closing-unfollowed-databases.md).

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_HELD_OPEN_QUIET_MS` | *(unset: off)* | Close a held-open database once nobody connected has followed it, and it has not been used, for this many milliseconds. Closed is not deleted: entries, inventory record and media pins stay, and the database is opened again when a connected app follows it. Digits only, above zero; `0` or empty is off, any other value is reported on stderr and off. |
| `RELAY_HELD_OPEN_MAX` | *(unset: off)* | Hold at most this many databases open. Above it, the least recently used database that nobody connected follows is closed first. A followed database is never closed, so the number can be exceeded. Digits only, above zero; `0` or empty is off, any other value is reported on stderr and off. |

## Storage

Read in `src/relay.ts`.

| Variable | Default | Description |
| --- | --- | --- |
| `DATASTORE_PATH` | `./orbitdb/relay` | Directory for the LevelDB datastore/blockstore, relay key, and libp2p state. OrbitDB metadata lives under `<DATASTORE_PATH>/orbitdb`. |
| `RELAY_DATASTORE_PATH` | *(unset)* | Alias used if `DATASTORE_PATH` is unset. |

## Storage limit

Read in `src/config/storage-admission-env.ts`. **On by default at 90 %.** When the disk holding the
storage directory reaches the mark, the relay accepts no new database, no new entry in a database it
holds and no new media pin until usage is 2 points lower; what it holds is still served. Details in
[HTTP API: Storage limit](./http-api.md#storage-limit).

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_STORAGE_HIGH_WATER_PERCENT` | `90` | Used share of the disk, as `df` counts it, at which the relay stops taking in new data. `0` switches it off. On a machine whose disk is already that full (a developer laptop, say) every relay started there refuses everything new; set `0` there. The mocha suite sets `0` (`.mocharc.cjs`). |
| `RELAY_STORAGE_MIN_FREE_BYTES` | `0` (off) | Stop as well when fewer bytes than this are available to the relay. |
| `RELAY_STORAGE_ADMISSION_INTERVAL_MS` | `30000` | How often the disk is measured (`statfs` only, no directory walk). At least `1000`. |

## Circuit relay v2

Read in `src/config/circuit-relay-env.ts`. Defaults are **10×** the pre-0.4 hardcoded values, to
support heavier multi-peer / test workloads.

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_CIRCUIT_HOP_TIMEOUT_MS` | `300000` (5 min) | Max time an incoming relay hop may take. |
| `RELAY_CIRCUIT_MAX_RESERVATIONS` | `10000` | Max simultaneous relay reservations. |
| `RELAY_CIRCUIT_RESERVATION_TTL_MS` | `1200000` (20 min) | How long a reservation stays valid. The library never removes a reservation when its peer disconnects; the relay does that itself now, so the TTL is the cleanup only for a peer that stays connected without renewing (NiKrause/orbitdb-relay#47). |
| `RELAY_CIRCUIT_DEFAULT_DATA_LIMIT_BYTES` | `10737418240` (10 GiB) | Max bytes per relayed connection (bigint string). |
| `RELAY_CIRCUIT_DEFAULT_DURATION_LIMIT_MS` | `1200000` (20 min) | Max duration a single relayed circuit may stay open. |

## Metrics & HTTP

Read in `src/services/metrics.ts` and `src/http/pinning-http.ts`. See the
[HTTP API reference](./http-api.md) for the routes these affect.

| Variable | Default | Description |
| --- | --- | --- |
| `METRICS_PORT` | `9090` | HTTP listener for `/health`, `/multiaddrs`, `/metrics`, `/pinning/*`, `/ipfs/*`. Set `0` for an ephemeral port (avoids `EADDRINUSE`). |
| `METRICS_HOST` | `127.0.0.1` | Address the plain HTTP listener binds to. Loopback by default, so only this machine or a reverse proxy on it reaches the routes; set `0.0.0.0` (or `::`) in a container whose port is published, or where clients must reach it directly. The AutoTLS HTTPS listener still binds all interfaces. |
| `RELAY_PINNING_LIST_ALL` | `false` | When `true`/`1`, `GET /pinning/databases` without an `address`/`dbAddress` filter lists every synced database. Off by default: it names every database the relay holds for other people. Lookups of one address are not affected. For tests and private relays. |
| `RELAY_PINNING_SYNC` | `true` | `false`/`0`/`off` stops serving `POST /pinning/sync` (`404 route_disabled`). |
| `RELAY_PINNING_HAS_ENTRY` | `true` | `false`/`0`/`off` stops serving `POST /pinning/has-entry` (`404 route_disabled`). |
| `RELAY_IPFS_GATEWAY` | `true` | `false`/`0`/`off` stops serving `GET /ipfs/…` (`404 route_disabled`). |
| `METRICS_DISABLED` | `false` | When `true`/`1`, the HTTP server is not started. |
| `METRICS_HTTPS_ENABLED` | `false` | When `true`, also serve the same routes over HTTPS using the AutoTLS PEM (requires AutoTLS active and a dialable address). |
| `METRICS_HTTPS_PORT` | `9443` | Port for the HTTPS listener. |
| `METRICS_HTTPS_PUBLIC_HOST` | *(unset)* | Overrides the host used to build the advertised HTTPS example URL. |
| `EXTERNAL_METRICS_HTTPS_PORT` | *(= internal port)* | External port advertised in the `metricsHttps` object / example URL (behind port mapping). |
| `METRICS_CORS_ORIGIN` | `*` | CORS allowlist for the HTTP helper routes. Use a comma-separated list of exact origins in production. |
| `METRICS_CORS_ALLOW_HEADERS` | `Content-Type, Authorization` | Comma-separated `Access-Control-Allow-Headers` value. |
| `METRICS_CORS_MAX_AGE` | `86400` | `Access-Control-Max-Age` (seconds) for CORS preflight. |
| `RELAY_IPFS_CAT_TIMEOUT_MS` | `120000` | Timeout for `/ipfs/<cid>` Helia `cat` reads (overridable per handler). |
| `RELAY_PINNING_SYNC_TIMEOUT_MS` | `120000` | How long `POST /pinning/sync` waits before answering `504 sync_timeout`. The sync keeps running; a later request coalesces onto it. |
| `RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS` | `15000` | How long `pubsub.subscribe()` may take before a queued topic sync stops waiting on it. Subscribing is normally near-instant; this is a stuck-detector. |
| `RELAY_ORBITDB_SYNC_TIMEOUT_MS` | `120000` | How long a pubsub-triggered topic sync may hold one of the sync queue's two slots. A database the relay has no copy of (its manifest alone is none) gives its slot back sooner, once no connected app is subscribed to its topic. |
| `RELAY_ORBITDB_SYNC_HANDED_BACK_MAX` | `8` | How many syncs may run on at once after giving their slot back that way. A sync cannot be stopped, so each is one more at work beside the two slots; above this number a sync keeps its slot until it ends or times out. `0`: no slot is given back. |
| `RELAY_ORBITDB_SYNC_COOLDOWN_MS` | `60000` | How long a topic is kept out of the sync queue after its sync timed out. Doubles on each further setback. |
| `RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS` | `900000` (15 min) | Ceiling for that doubling cooldown. |
| `RELAY_ORBITDB_SYNC_RETRY_MS` | `5000` | How soon a sync that failed is run again while an app is subscribed to its topic and the relay holds the database's manifest. Doubles with each attempt, up to `RELAY_ORBITDB_SYNC_COOLDOWN_MS`. A message or subscription in the meantime syncs at once. |
| `RELAY_ORBITDB_SYNC_RETRIES` | `5` | How many times a failed sync is run again that way before the topic waits for a message or subscription again. `0` switches it off. |
| `RELAY_ORBITDB_TOPIC_LEAVE_MS` | `30000` | How often the relay looks at the topics it subscribed to ahead of a sync, and leaves the ones no app is on any more and OrbitDB is not subscribed to. It subscribes ahead of at most 512 databases. |
| `RELAY_ORBITDB_FAST_LANE_CONCURRENCY` | `8` | How many manifest-chain fetches the fast lane runs at once. On first sight of an `/orbitdb/` topic the relay fetches the blocks a peer needs to open that database (manifest and access controller, an app's own controller included) outside the sync queue. |
| `RELAY_ORBITDB_FAST_LANE_BLOCK_TIMEOUT_MS` | `5000` | How long one block of that chain may take before the fetch gives up and cancels its want. |
| `RELAY_ORBITDB_FAST_LANE_RETRY_MS` | `30000` | How soon a topic whose chain could not be fetched is tried again, on a later sighting. A held chain is never fetched again. |
| `RELAY_HTTP_REQUESTS_PER_10S_PER_IP` | `20` | Requests to `/pinning/sync`, `/pinning/has-entry` and `/ipfs/*` per client in ten seconds, by its own IP as above. Over it: `429` with `Retry-After`. |
| `RELAY_HTTP_MAX_OPEN_PER_IP` | `4` | Such requests per client at a time. |

### Deployed-mode indicators

The presence of **any** of these switches `/multiaddrs` into **deployed mode**, which filters
internal/private addresses out of the advertised list (`src/http/pinning-http.ts`). `PUBLIC_IPV4` /
`PUBLIC_IPV6` are additionally used to derive the advertised HTTPS host (`src/services/metrics.ts`).

| Variable | Effect |
| --- | --- |
| `PROXY_HOSTNAME` | Deployed-mode indicator. |
| `PUBLIC_IPV4` | Deployed-mode indicator; source for the HTTPS example host. |
| `PUBLIC_IPV6` | Fallback source for the HTTPS example host. |
| `EXTERNAL_TCP_PORT` | Deployed-mode indicator. |
| `EXTERNAL_WS_PORT` | Deployed-mode indicator. |
| `EXTERNAL_WEBRTC_PORT` | Deployed-mode indicator. |
| `EXTERNAL_QUIC_PORT` | Deployed-mode indicator. |

:::note
These `EXTERNAL_*_PORT` variables only *signal* deployed mode; they do not rewrite advertised
ports. To advertise public dial addresses, set `VITE_APPEND_ANNOUNCE`.
:::

## Connectivity debug protocols

Read in `src/relay.ts`. Opt-in libp2p protocols for test tooling; **disabled by default**.

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_CONNECTIVITY_ECHO_ENABLED` | `false` | Expose `/connectivity-echo/1.0.0` (line echo). |
| `RELAY_CONNECTIVITY_BULK_ENABLED` | `false` | Expose `/connectivity-bulk/1.0.0` (framed bulk round-trip). |
| `RELAY_CONNECTIVITY_BULK_MAX_FRAME_BYTES` | `262144` | Max bulk frame size. |
| `RELAY_CONNECTIVITY_BULK_READ_TIMEOUT_MS` | `10000` | Bulk read timeout. |
| `RELAY_CONNECTIVITY_BULK_IDLE_TIMEOUT_MS` | `30000` | Bulk idle timeout. |

## Runtime

Read in `src/cli.ts` and `src/relay.ts`.

| Variable | Default | Description |
| --- | --- | --- |
| `RELAY_UNHANDLED_REJECTIONS` | `log` | What a promise rejection nobody handled does. `log`: counted in `relay_unhandled_rejections_total`, logged (at most one line per minute), and the relay keeps running. `exit`: Node's default, the process ends. Any other value is `log`. |
| `RELAY_STOP_TIMEOUT_MS` | `20000` | Max time the graceful shutdown may take before the process exits anyway. |

## Logging

Read in `src/config/logging.ts` (plus `DEBUG` for the libp2p logger). All are off by default
**except** `ENABLE_HEADS_STREAM_LOGS`, which is **on** unless explicitly set to `false`/`0`.

| Variable | Default | Effect |
| --- | --- | --- |
| `ENABLE_GENERAL_LOGS` | `false` | `le-space:relay:*` logger: startup `Relay PeerId` / multiaddrs. |
| `ENABLE_SYNC_LOGS` | `false` | Pubsub, subscribe, `syncAllOrbitDBRecords`, open DB, updates, extracted CID counts, pinned CIDs. |
| `ENABLE_SYNC_STATS` | `false` | `DB_SYNC` blocks with record counts. |
| `ENABLE_HEADS_STREAM_LOGS` | `true` | `/orbitdb/heads/*` dial/handle stream logging. Set `false`/`0` to silence. |
| `LOG_LEVEL_CONNECTION` | `false` | `connection:open` per connection. |
| `LOG_LEVEL_PEER` | `false` | `peer:connect`; identify failures on `console.error`. |
| `LOG_LEVEL_DATABASE` | `false` | Failed sync / failed pin on `console.error`. |
| `LOG_LEVEL_SYNC` | `false` | Sync-level log detail. |
| `LOG_LEVEL_BLOCK_FETCH` | `false` | Block-fetch log detail. |
| `DEBUG` | *(unset)* | Standard `debug`/libp2p namespaces, e.g. `le-space:relay:*` or `libp2p:auto-tls,libp2p:auto-tls:*`. |

:::note Verification note
`LOG_LEVEL_SYNC` and `LOG_LEVEL_BLOCK_FETCH` are read in `src/config/logging.ts`; the exact
downstream log lines they gate were not exhaustively traced. The other logging flags are described
by the [systemd logging table](../getting-started/systemd.md#verbose-logs-and-log-files).
:::

## Nym VPN presets

If clients reach the relay through Nym VPN, the default ports are blocked by the mixnet exit policy.
Pick allowed ports for `METRICS_PORT`, `METRICS_HTTPS_PORT`, `RELAY_TCP_PORT`, `RELAY_WS_PORT`,
`RELAY_QUIC_PORT`, `RELAY_WEBRTC_PORT`, and set `VITE_APPEND_ANNOUNCE` to match. See
[Ports](./ports.md).
