# orbitdb-relay

[![Build](https://github.com/NiKrause/orbitdb-relay/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/NiKrause/orbitdb-relay/actions/workflows/ci.yml?query=branch%3Amain)
[![Relay media integration](https://github.com/NiKrause/orbitdb-relay/actions/workflows/relay-media-integration.yml/badge.svg?branch=main)](https://github.com/NiKrause/orbitdb-relay/actions/workflows/relay-media-integration.yml?query=branch%3Amain)

OrbitDB relay used by our apps and tests, including media pinning and sync.

## AI Agents

See `AGENTS.md` for an architecture and feature guide (entrypoints, data flow, env vars, and extension points).

## Docs

Full documentation lives in the **Docusaurus site** under [`docs/docusaurus/`](docs/docusaurus).
Build and browse it locally:

```bash
pnpm --dir docs/docusaurus install
pnpm --dir docs/docusaurus start   # dev server on http://localhost:3000/orbitdb-relay/
# or a production build:
pnpm --dir docs/docusaurus build
```

It covers, among others:

- **Overview** — what orbitdb-relay is and when you need it.
- **Getting Started** — Quickstart (CLI), Docker Compose, systemd.
- **Concepts** — Architecture, Sync & the #1255 workaround, Media pinning flow, Peer recovery, Threat model.
- **Guides** — Access controllers, Identity providers, Using as a library, libp2p integration.
- **Reference** — HTTP API, CLI, Environment variables, Version compatibility, Ports.

Internal design notes that are not user documentation live in [`docs/internal/`](docs/internal).

## CLI

Install:

```bash
npm i -g orbitdb-relay
```

Run:

```bash
orbitdb-relay
```

Optional connectivity debug protocols for test tooling are disabled by default in the CLI/runtime. Enable them with env vars before startup:

```bash
RELAY_CONNECTIVITY_ECHO_ENABLED=1 orbitdb-relay
RELAY_CONNECTIVITY_BULK_ENABLED=1 orbitdb-relay
```

Bulk tuning is also available through `RELAY_CONNECTIVITY_BULK_MAX_FRAME_BYTES`, `RELAY_CONNECTIVITY_BULK_READ_TIMEOUT_MS`, and `RELAY_CONNECTIVITY_BULK_IDLE_TIMEOUT_MS`.

Default listener ports:

- TCP: `9091` via `RELAY_TCP_PORT`
- WebSocket: `9092` via `RELAY_WS_PORT`
- WebRTC-direct: `9093` via `RELAY_WEBRTC_PORT`
- QUIC: `9094` via `RELAY_QUIC_PORT`
- Metrics HTTP: `9090` via `METRICS_PORT`
- Metrics HTTPS: `9443` via `METRICS_HTTPS_PORT` when `METRICS_HTTPS_ENABLED=1`

AutoTLS notes:

- AutoTLS is enabled by default. It is only disabled if `disableAutoTLS` is set in the environment.
- The default startup logs do not print much AutoTLS-specific output, so it is normal not to see certificate activity unless you enable the relevant debug namespaces.
- When AutoTLS has provisioned a certificate for the WebSocket listener, the relay should advertise secure WebSocket multiaddrs ending in `/tls/ws`.
- If you use `VITE_APPEND_ANNOUNCE`, keep the public WebSocket address as plain `/ws` with your real public IP and port. Do not manually change it to `/tls/ws`; AutoTLS/domain mapping adds the secure advertised addresses at runtime.
- To verify WSS is live, check `GET /multiaddrs` and look for entries containing `/tls/ws`.

Show AutoTLS logs:

```bash
DEBUG='libp2p:auto-tls,libp2p:auto-tls:*,libp2p:websockets:listener' ENABLE_GENERAL_LOGS=1 orbitdb-relay
```

If you also want the relay to expose the metrics routes over HTTPS once AutoTLS has provisioned a certificate:

```bash
METRICS_HTTPS_ENABLED=1 DEBUG='libp2p:auto-tls,libp2p:auto-tls:*,libp2p:websockets:listener' ENABLE_GENERAL_LOGS=1 orbitdb-relay
```

With those flags enabled, you should see AutoTLS messages such as certificate fetch attempts, reasons it is not fetching yet, and WebSocket HTTPS listener updates.

Test mode (deterministic peer id via `TEST_PRIVATE_KEY` or `RELAY_PRIV_KEY`):

```bash
orbitdb-relay --test
```

## Library

The package still exports `startRelay()` as the compatibility wrapper used by the CLI and the existing tests.

For a fuller install + integration walkthrough, see the **libp2p integration** guide in the
Docusaurus site (`docs/docusaurus/docs/guides/libp2p-integration.md`).

It also exports reusable building blocks for embedded consumers:

- `orbitdbReplicationService()`
- `connectivityDebugProtocolsService()` for opt-in test/debug echo + bulk protocols
- `createPinningHttpRequestHandler()` and `PinningHttpServer` for `/health`, `/multiaddrs`, `/pinning/*`, and `/ipfs/*`

`orbitdbReplicationService()` mounts the OrbitDB replication + Helia pinning logic directly in any libp2p node:

```ts
import { createLibp2p } from "libp2p";
import { LevelDatastore } from "datastore-level";
import { LevelBlockstore } from "blockstore-level";
import { gossipsub } from "@chainsafe/libp2p-gossipsub";
import { identify, identifyPush } from "@libp2p/identify";
import { orbitdbReplicationService, withoutOrbitdbHeadsAnnouncements } from "orbitdb-relay";

const datastore = new LevelDatastore("./tmp/ipfs/data");
const blockstore = new LevelBlockstore("./tmp/ipfs/blocks");

await datastore.open();
await blockstore.open();

const libp2p = await createLibp2p({
  datastore,
  services: {
    identify: withoutOrbitdbHeadsAnnouncements(identify()),
    identifyPush: withoutOrbitdbHeadsAnnouncements(identifyPush()),
    pubsub: gossipsub(),
    orbitdbReplication: orbitdbReplicationService({
      datastore,
      blockstore,
      orbitdbDirectory: "./tmp/orbitdb",
    }),
  },
});

await libp2p.services.orbitdbReplication.syncAllOrbitDBRecords("/orbitdb/...");
```

Notes:

- `orbitdbReplicationService()` expects caller-owned `datastore` and `blockstore`.
- Stopping the libp2p node stops the replication service, OrbitDB, and its Helia instance.
- The caller still closes `datastore` and `blockstore` after `libp2p.stop()`.
- `withoutOrbitdbHeadsAnnouncements()` keeps the per-database `/orbitdb/heads/<address>` protocols out of identify and identify-push while the node still answers them. Announced, they pass the clients' 8 KiB identify limit after about 100 databases, push the whole list to every peer on each database open or close, and list the node's databases to every peer.
- Since `0.9.7`, subscription changes retain an in-memory database-topic-to-peer hint. `POST /pinning/sync` may reconnect those known subscribers after opening the database so OrbitDB's native heads protocol can recover a newer writer head. No application records travel through this directory.

## Supported Access Controllers

`orbitdb-relay` supports the following Access Controller types when opening OrbitDB databases:

- `orbitdb` (built-in OrbitDB access controller)
- `orbitdb-deferred` (custom deferred OrbitDB ACL registered by this package)
- `todo-delegation` — delegated todo writes (same rules as the app; see below)

Notes:

- Existing databases are opened using the manifest `accessController.type`.
- Creating a new database without explicitly passing an `AccessController` still defaults to `orbitdb`.

### `todo-delegation`

The delegated todo access controller is part of the relay (`src/access/delegated-todo-access-controller.ts`, writer verification in `src/access/shared.ts`). It was taken from **`@le-space/orbitdb-access-controller-delegated-todo` 0.1.0** with the same rules, so pinning keeps the `canAppend` and `verifyDelegationWriterIdentity` behavior of the browser. That package's peer dependencies (`@le-space/orbitdb-identity-provider-webauthn-did` `^0.2.10`, `@orbitdb/core` `^3`) held a vulnerable provider in the relay's tree; the relay no longer depends on it.

## Identity providers (OrbitDB)

The relay registers OrbitDB identity providers so it can verify oplog entries from peers that use passkey-backed identities (same stack as `@le-space/orbitdb-identity-provider-webauthn-did`):

- `publickey` — default from `@orbitdb/core`
- `did` — `@orbitdb/identity-provider-did`
- `webauthn` — worker WebAuthn + keystore (e.g. Ed25519 `did:key` via keystore)
- `webauthn-varsig` — hardware varsig identities (verification uses embedded public key only; no passkey on the relay)
- `nostr` — a key in a NIP-07 browser extension, `@le-space/orbitdb-identity-provider-nostr` (the extension signs one statement per session for a key the browser holds; the relay accepts a statement for any app and keeps the entries, each app accepts only its own)

The relay uses `@le-space/orbitdb-identity-provider-webauthn-did` **`^0.14.0`** ([GHSA-7j39-c465-x35x](https://github.com/Le-Space/orbitdb-identity-provider-webauthn-did/security/advisories/GHSA-7j39-c465-x35x)). It verifies `webauthn` identities with a proof in the current format, which 0.14.0 creates and 0.13.0 and older cannot verify, and with a proof in the first format, which every identity made before carries. The relay keeps the provider's default (`acceptLegacyProofs` unset): first-format proofs are accepted, with one console notice per process, so existing history keeps verifying. Its identities are wrapped with the provider's `withoutStaleIdentityCache`, so another identity document of the same passkey (another session, a restore, a move from a first-format proof to a current one) verifies instead of being refused by OrbitDB's cache ([orbitdb/orbitdb#1258](https://github.com/orbitdb/orbitdb/issues/1258)).

## Environment Variables (common)

See **`.env.example`** for a full list including **circuit relay v2** tuning (`RELAY_CIRCUIT_*`).

- `RELAY_TCP_PORT`, `RELAY_WS_PORT`, `RELAY_WEBRTC_PORT`
- `RELAY_DISABLE_WEBRTC=true` to disable UDP `/webrtc-direct` listener in constrained environments
- `RELAY_ATTEST_BRIDGE=off` to disable the attest protocol `/le-space/attest/1.0.0`; `RELAY_ATTEST_BRIDGE_URL` names the local attest relay it hands streams to (default `ws://127.0.0.1:8787/attest`, as relay-button's image runs it)
- `METRICS_PORT=0` to bind metrics on an ephemeral port (avoid `EADDRINUSE`)
- `METRICS_CORS_ORIGIN` — CORS for HTTP helpers (`/health`, `/multiaddrs`, `/pinning/*`, …); default `*`; use a comma-separated origin allowlist in production
- `DATASTORE_PATH` or `RELAY_DATASTORE_PATH` to control where LevelDB data is stored
- `PUBSUB_TOPICS` to override pubsub peer discovery topics (default: `todo._peer-discovery._p2p._pubsub`)
- `TEST_PRIVATE_KEY` / `RELAY_PRIV_KEY` for `--test` runs (optional)
- **Sync bounds:** `RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS`, `RELAY_ORBITDB_SYNC_TIMEOUT_MS`, `RELAY_ORBITDB_SYNC_COOLDOWN_MS`, `RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS`, `RELAY_PINNING_SYNC_TIMEOUT_MS` — keep one unsyncable database from stalling pubsub-driven discovery for the whole node; `RELAY_ORBITDB_SYNC_RETRY_MS`, `RELAY_ORBITDB_SYNC_RETRIES` — run a failed sync again while an app is subscribed; `RELAY_ORBITDB_SYNC_HANDED_BACK_MAX` — how many syncs may run on after giving their slot back; `RELAY_ORBITDB_TOPIC_LEAVE_MS` — how often the relay leaves topics nobody is on any more (see `src/config/orbitdb-sync-env.ts`).
- **Fast lane:** `RELAY_ORBITDB_FAST_LANE_CONCURRENCY`, `RELAY_ORBITDB_FAST_LANE_BLOCK_TIMEOUT_MS`, `RELAY_ORBITDB_FAST_LANE_RETRY_MS` — on first sight of a database topic the relay fetches its manifest and access-controller blocks outside the sync queue, so a peer can open a new database through the relay without waiting for full syncs (#66).
- **Peer relays:** `RELAY_PEERS`, `RELAY_PEER_DISCOVERY` (`pubsub` by default, `aleph`, `off`), `RELAY_PEER_MAX`, `RELAY_PEER_SIGHTING_TTL_MS`, `RELAY_PEER_REFRESH_MS`, `RELAY_PEER_ALEPH_*`, `RELAY_PEER_PROTOCOL` — stay connected to a few other relays, so that an app gets a database another relay holds. A relay dials the relays it sees on the pubsub discovery topics unless `RELAY_PEER_DISCOVERY=off`. A relay does not take a database because another relay has it (see `docs/docusaurus/docs/concepts/peer-relays.md`).
- **Held-open databases:** `RELAY_HELD_OPEN_QUIET_MS`, `RELAY_HELD_OPEN_MAX` — close a database nobody connected follows, after a quiet time and above a cap. It stays on disk and is opened again when a connected app follows it. Off unless set (see `docs/docusaurus/docs/concepts/closing-unfollowed-databases.md`).
- **Pubsub bounds:** `RELAY_PUBSUB_MAX_SUBSCRIPTIONS`, `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` — gossipsub's bounds on how many topics, and so databases, one peer may announce; unset, gossipsub's defaults stay.
- **Circuit relay (v0.4+):** `RELAY_CIRCUIT_HOP_TIMEOUT_MS`, `RELAY_CIRCUIT_MAX_RESERVATIONS`, `RELAY_CIRCUIT_RESERVATION_TTL_MS`, `RELAY_CIRCUIT_DEFAULT_DATA_LIMIT_BYTES`, `RELAY_CIRCUIT_DEFAULT_DURATION_LIMIT_MS` — defaults are **10×** the pre-0.4 hardcoded limits, with one exception: `RELAY_CIRCUIT_RESERVATION_TTL_MS` is **20 minutes**, shorter even than js-libp2p's own two hours, because the library never removes a reservation when its peer disconnects (#47); the relay now releases it itself on disconnect. See `src/config/circuit-relay-env.ts`.
- **Limits per client:** `RELAY_WS_NEW_PER_SECOND_PER_IP`, `RELAY_WS_MAX_OPEN_PER_IP`, `RELAY_HTTP_REQUESTS_PER_10S_PER_IP`, `RELAY_HTTP_MAX_OPEN_PER_IP` — counted by the client's own IP, behind a proxy on the same machine from `X-Forwarded-For` (`src/services/client-limits.ts`); `RELAY_INBOUND_CONNECTION_THRESHOLD` and `RELAY_MAX_INCOMING_PENDING_CONNECTIONS` set libp2p's limits per host, which behind the proxy apply to all browsers together.

## Development

Mocha suites live under **`mocha/`** (not `test/`) so **`node --test`** (Node’s built-in runner) does not auto-load them; those files use Mocha’s `describe` / `it`. Run **`npm test`** for Mocha.

```bash
npm i
npm run build
node dist/cli.js --test
```

## Docker Compose Example

See `docker-compose.example.yml` for a minimal deployment example with:

- persistent datastore volume (PeerId/key survives restarts)
- relay + metrics ports exposed (`9091/tcp`, `9092/tcp`, `9093/udp`, `9090/tcp`)
- WebRTC enabled and AutoTLS left enabled by default
