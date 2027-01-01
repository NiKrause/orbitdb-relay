# AI Agents Guide: `orbitdb-relay`

This document is written for AI agents (and humans) making changes to this repo. It focuses on how the service works end-to-end, where to look for behavior, and what to be careful about when extending it.

## What This Repo Is

`orbitdb-relay` is a Node.js (ESM) service that:

- Boots a libp2p node configured to act as a circuit relay (relay v2 server) with multiple transports (TCP/WS/WebRTC-direct).
- Creates a Helia instance on top of that libp2p node, backed by LevelDB blockstore/datastore.
- Creates an OrbitDB instance that can verify entries produced by `did:key` identities (via `@orbitdb/identity-provider-did` + `key-did-resolver`).
- Listens to pubsub events, opens relevant OrbitDB databases, and processes update events to extract/pin media CIDs.
- Exposes Prometheus metrics on an HTTP endpoint (`/metrics`).

The primary consumer is the CLI `orbitdb-relay`, but the library export also exposes `startRelay()` for embedding.

## Quick Map (Entry Points)

- CLI entry: `src/cli.ts` (compiled to `dist/cli.js`, published as the package `bin`)
- Library entry: `src/index.ts` (compiled to `dist/index.js`)
- Service bootstrap: `src/relay.ts` (`startRelay()` orchestrates everything)

## Lifecycle Overview

`startRelay()` in `src/relay.ts` does:

1. Resolve storage directory:
   - `opts.storageDir` OR `DATASTORE_PATH` OR `RELAY_DATASTORE_PATH` OR default `./orbitdb/relay`
2. Initialize storage via `initializeStorage()` in `src/services/storage.ts`:
   - Opens a LevelDB datastore at `<storageDir>/ipfs/data`
   - Opens a LevelDB blockstore at `<storageDir>/ipfs/blocks`
   - Loads or creates the relay's libp2p private key, stored in the datastore under key `/le-space/relay/private-key`
3. Determine libp2p identity key:
   - Normally uses the persisted key from the datastore
   - In `--test` mode only: optionally overrides with `TEST_PRIVATE_KEY` or `RELAY_PRIV_KEY` (hex-encoded protobuf bytes)
4. Create libp2p node:
   - `createLibp2p(createLibp2pConfig(privateKey, datastore))` from `src/config/libp2p.ts`
5. Create Helia:
   - `createHelia({ libp2p, datastore, blockstore })`
6. Initialize OrbitDB:
   - `DatabaseService.initialize(ipfs)` registers the DID identity provider + resolver, then `createOrbitDB({ ipfs })`
7. Set up event handlers:
   - `setupEventHandlers(libp2p, databaseService)` hooks libp2p + pubsub events to drive syncing
8. Start metrics server:
   - `MetricsServer.start()` in `src/services/metrics.ts`
9. Print startup markers:
   - Logs `Relay PeerId: ...` and the node’s multiaddrs (used by Playwright in downstream tests)

`startRelay()` returns `{ stop, libp2p, ipfs, orbitdb }`; `ipfs` and `orbitdb` are getters that answer `null` after `stop()`.

Shutdown:

- CLI wires `SIGINT`/`SIGTERM` to `runtime.stop()` (best-effort cleanup).
- `stop()` coordinates handler/queue cleanup, OrbitDB stop, metrics server stop, and IPFS/libp2p/storage shutdown.

## Core Features (Where Implemented)

### 1. Relay / libp2p networking

Configured in `src/config/libp2p.ts`:

- Listeners:
  - `/tcp` (default `9091`)
  - `/ws` (default `9092`)
  - `/webrtc-direct` over UDP (default `9093`, can be disabled)
  - Optional IPv6 listeners (can be disabled)
- Services:
  - Circuit relay v2 server (`@libp2p/circuit-relay-v2`) with reservation limits (env-tunable via `RELAY_CIRCUIT_*`; defaults in `src/config/circuit-relay-env.ts`, see `.env.example`), wrapped with `withReservationTimers` (`src/services/reservation-timers.ts`); see Sharp Edges
  - Pubsub: gossipsub (`@chainsafe/libp2p-gossipsub`)
  - Peer discovery: public IPFS/libp2p bootstrap nodes (`@libp2p/bootstrap`, same list as Helia/Kubo; disable with `RELAY_DISABLE_BOOTSTRAP=1`), plus pubsub-based (`@libp2p/pubsub-peer-discovery`)
  - Every inbound WebSocket of these listeners gets an `'error'` handler (`src/services/websocket-error-guard.ts`); without one a frame `ws` refuses to parse stops the relay. See Sharp Edges.
  - Identify / identifyPush, ping, AutoNAT. Both identify services are wrapped with `withoutOrbitdbHeadsAnnouncements` (`src/services/identify-announcements.ts`): the relay answers every `/orbitdb/heads/<address>` but announces none, so identify stays small whatever the number of databases, opening or closing a database pushes nothing, and peers do not learn which databases the relay holds (#50, #51). Inbound streams are negotiated against the registrar's unfiltered `getProtocols()`.
  - Optional AutoTLS (`@ipshipyard/libp2p-auto-tls`) unless `disableAutoTLS` is set
  - DHT (`@libp2p/kad-dht`) registered as `aminoDHT` using protocol `/ipfs/kad/1.0.0`
  - Prometheus metrics for libp2p (`@libp2p/prometheus-metrics`)

Announcement:

- `appendAnnounce` multiaddrs can be injected via `VITE_APPEND_ANNOUNCE` (or `VITE_APPEND_ANNOUNCE_DEV` in development).

### 2. Helia-backed persistence

`src/services/storage.ts`:

- Uses `datastore-level` and `blockstore-level`.
- Default on-disk layout under the storage directory:
  - `ipfs/data` (datastore)
  - `ipfs/blocks` (blockstore)

Important: The relay's peer identity private key is persisted in the datastore, so the PeerId remains stable across restarts (unless you delete the datastore or override key in test mode).

### 3. OrbitDB initialization with `did:key` verification

`src/services/database.ts`:

- Sets DID resolver: `OrbitDBIdentityProviderDID.setDIDResolver(KeyDIDResolver.getResolver())`
- Registers identity provider: `useIdentityProvider(OrbitDBIdentityProviderDID)`
- Creates OrbitDB instance: `createOrbitDB({ ipfs })`

This is the primary "why this exists" feature: enabling OrbitDB to verify entries created by `did:key` identities.

### 4. Sync / "pinning" behavior

Detailed reference:

- `docs/docusaurus/docs/concepts/media-pinning.md` (full flow, extraction rules, queueing, shutdown, and test scenario)

Event wiring in `setupOrbitdbReplicationHandlers` (`src/services/orbitdb-replication-service.ts`):

- On pubsub `message` events:
  - If `msg.topic` is a database's address, enqueue a sync task (concurrency 2).
- On pubsub `subscription-change` events:
  - For each subscription where `subscription.topic` is a database's address, enqueue a sync task.
- "A database's address" is `isDatabaseAddress()` in `src/services/database-address.ts`: `/orbitdb/<hash>` and nothing after it, base58, at most 128 characters, and valid to OrbitDB. A topic, a request's `dbAddress` and the access controller a manifest names are chosen by whoever is connected, OrbitDB opens a string that is no address as the **name of a new database**, and parsing a long base58 text takes time with the square of its length. So nothing is logged, remembered, fetched, subscribed to, queued or opened for anything else: both handlers, the fast lane, `DatabaseService` (peer directory, manifest reads, `holdsOnDisk`, the sync itself) and the HTTP routes check first, and `openDatabaseNow` checks again before the only `orbitdb.open()` (`assertOpenable`: the address, the access controller its manifest names, and the manifests of access-controller databases, at most four deep). A CID from outside (an entry hash, a media reference in a record, a gateway path) is parsed only when `isCidText()` says it is short enough. A new path that takes a topic, an address or a CID from outside must check the same way before it parses or opens. Tests: `mocha/database-address.mjs`, `mocha/orbitdb-sync-queue.mjs` ("a topic that is not the address of a database").
- Neither queues a sync for a database the relay already holds open (`DatabaseService.isHeldOpen()`): OrbitDB replicates it natively, and a persistent `update` listener on it (`watchDatabaseUpdates`) pins media from new entries, refreshes the replication proof and re-announces heads — the work those per-message syncs used to do (#66).
- A sync takes one of two slots, and one that nobody can give the relay any more would keep it for 30 s and more, while OrbitDB asks for the manifest or the access controller's block (`nobodyHasIt`): a database the relay has no copy of and whose topic no connected app is subscribed to is passed over at its turn, and a running sync gives its slot back within about a second of its last subscriber leaving. Neither is a setback: no cooldown, and the next sighting syncs it at once. "Not known" is not "nobody" (section 7): nothing is passed over while a peer with unreadable subscriptions is connected. Tests: `mocha/orbitdb-sync-queue.mjs`, `mocha/abandoned-sync-slot.mjs`.
  - A copy is `DatabaseService.hasCopy()`: open, or a sync that found entries (its proof in this process, or its record in the inventory; a count of 0 is no copy, no count is one). A manifest alone does not count, the fast lane has that within moments. `POST /pinning/sync` leaves an inventory record when a sync has a proof, not before it begins.
  - A known peer relay's subscription does not count as a subscriber here. A relay subscribes to a topic as it begins a sync, before it has anything, so two connected relays asked for a database nobody serves held each other's slots. Consistent with section 6: the relay does not keep working for a database because another relay is on its topic.
  - A sync cannot be stopped, so a slot given back is one more sync at work. At most `RELAY_ORBITDB_SYNC_HANDED_BACK_MAX` (8) run on that way; above that a sync keeps its slot. Passes at work without a slot are `detached` in `/pinning/stats`. The next sync of a topic whose handed-back pass is still at work waits for that pass, in a slot again (`handedBackByTopic`), and gets what it ends with; it must not go through `syncAllOrbitDBRecords` a second time, which would join the pass and answer "done" after 5 s.
- The relay subscribes to a topic as it begins a sync (`ensureOrbitdbTopicSubscribed`), ahead of at most 512 databases, and leaves it again (`leaveTopicIfUnused`, at the end of a pass and every `RELAY_ORBITDB_TOPIC_LEAVE_MS`) when no sync of it waits or runs, no app is subscribed, no peer with unreadable subscriptions is connected, and **OrbitDB is not subscribed to it**. gossipsub keeps no count of who asked for a topic, and OrbitDB subscribes when it opens a database and unsubscribes when it closes it, so leaving a topic OrbitDB is on would cut an open database off. Who is on it comes from the pubsub view OrbitDB is given (`withSubscriberExchange` → `subscribedByOrbitdb`, handed to the handlers as `orbitdbSubscribed`); without it no topic is left. Do not add an `unsubscribe` that does not ask it. Tests: `mocha/orbitdb-sync-queue.mjs` ("a topic the relay subscribed to ahead of a sync"), `mocha/abandoned-sync-slot.mjs`.
- On first sight of an `/orbitdb/` topic (either event), the **fast lane** fetches its manifest chain outside the sync queue: `DatabaseService.fetchManifestChain()` — the manifest, its access-controller block (`/ipfs/<cid>`, or `/<type>/<cid>` of an app's own controller), and for an OrbitDB access controller that database's manifest and its `/ipfs/` block. Its own queue (concurrency 8), 5 s per block, logged as `Fast lane held manifest chain` with `latencyMs` from first sight. It is all a peer needs for `orbitdb.open(address)` (#66).

Sync implementation in `DatabaseService.syncAllOrbitDBRecords(dbAddress: string)`:

- Opens the OrbitDB database by `dbAddress`.
- Waits up to ~5 seconds for an OrbitDB `update` event, longer (up to 15 s) while heads for the database are still in flight: an open `/orbitdb/heads/<address>` stream, or a join still running (`hasHeadsInFlight`). A head that arrives after the close is joined against a closed log and lost.
- Extracts media CIDs from update entry payloads (eg `imageCid`, `profilePicture*`, `mediaId`, `mediaIds`) and enqueues pinning tasks.
- Pinning uses Helia `pins.add()` through a non-blocking queue (concurrency 4) with dedupe sets for queued/already-pinned CIDs.
- Closes the DB handle after sync when it found nothing. `releaseOpenDatabase` waits for heads still in flight before any close. A database with entries is held open, and stays open unless section 7 is switched on.
- `releaseOpenDatabase` (end of a sync that found nothing, on-demand heads handler) never closes an access-controller database another open database reads (`closeReleasedDatabase`). OrbitDB closes an `orbitdb`/`orbitdb-deferred` controller's database with each database that reads it (`Database.close()` → `access.close()`), and all readers share one instance; the per-address use counts do not see that close. So a released database that is itself the controller database of another open one stays open, and one whose controller database is read by another open database, held open itself or retained by a sync is closed without its controller (`closeWithoutAccessController`: `access.close` replaced by the controller's `release()`, which detaches the `orbitdb-deferred` listeners, or by nothing). "Another open database" is any in `openDatabasesByAddress()` besides the released one (held open, or open for a moment by a sync or heads exchange), read with `accessControllerDatabaseOf()` as `groupOf` does (section 7). Test: `mocha/shared-access-controller-release.mjs`; a grant made after the release is what a closed controller database loses, because OrbitDB still answers reads of a closed database from its caches.
- The on-demand heads handler (`handleOnDemandHeadsProtocol`) keeps the database open after its own exchange until nothing is in flight, then holds it open like a sync pass if it now has entries (proof, media pins, heads re-announce). Like a sync pass it holds the database's `orbitdb` controller database too, and first (`holdAccessControllerDatabaseOf`): held alone, the database stayed without its controller database whenever the sync's open of it had failed, since the retry skips a database held open. Test: `mocha/on-demand-hold.mjs`.
- Tracks metrics `orbitdb_sync_total` and `orbitdb_sync_duration_seconds`.
- Logs a failure and does not throw it; it answers `false` for a pass that ran and failed. That answer is the only way the sync queue learns of a failure: `retryFailedSync` in `setupOrbitdbReplicationHandlers` runs the sync again while an app (not a known peer relay) is subscribed to the topic and `holdsOnDisk()` is true, at most `RELAY_ORBITDB_SYNC_RETRIES` times (5, waits from `RELAY_ORBITDB_SYNC_RETRY_MS` doubling up to the cooldown). Before, a failed sync waited for the next message or subscription, and an app that had written everything before the relay looked sent neither (pad's private projects). A new path that catches a sync's error must keep that answer. A timed-out sync keeps its cooldown and is not retried this way. Test: `mocha/failed-sync-retry.mjs`.
- `openDatabaseNow` opens a database again while another open of the same address holds its LevelDB lock (`openLevelLockedAgain`: after 50 ms, doubling, for at most 5 s). OrbitDB (4.0.4) opens an `orbitdb` controller's database by itself inside `open()` of every database that reads it, and remembers a database only once its open has finished, so the relay's `openInFlight` cannot share that open: two opens of one address that overlap both create its LevelDB, and the later one fails with `NotOpenError` (`LEVEL_LOCKED`), taking every sync that waits on it along. Once the other open has finished, OrbitDB hands out its database. Test: `mocha/level-locked-open.mjs`.

Important caveat for agents:

- A topic that is a database's address is what the relay hands to `orbitdb.open()`. If you change pubsub topic conventions, you need a mapping layer, and the check of what may be opened (`isDatabaseAddress`, `assertOpenable`) has to stay in front of it.

### 5. Storage inventory (what the relay holds)

`src/services/storage-inventory.ts` keeps a restart-proof record of the databases the relay has worked for and the media CIDs it has pinned, in the same LevelDB datastore as the peer key (`/le-space/relay/inventory/...`).

- `pinnedDatabasesByAddress` and `pinnedImageCids` in `DatabaseService` remain the hot path; the inventory is the durable copy. It is created in `OrbitdbReplicationService.afterStart()` from `init.datastore`, loaded before the replication handlers are wired, and flushed in `beforeStop()` before the relay closes the datastore.
- Reads come from an in-memory cache. Writes are coalesced and flushed every 5 s (`flushIntervalMs: 0` writes on `flush()` only, which is what the tests use), because `lastAccessAt` changes on every sync and writing it through would make the inventory the relay's busiest disk user. A failed flush puts the records back so the next pass retries.
- `origin` is **first-write-wins**: `POST /pinning/sync` records the address before syncing it, so an explicit request keeps its own origin, and anything reaching a sync proof without one is attributed to passive `pubsub` discovery. `heads-protocol` and `configured` are not produced yet (see the type's docs for why).
- It records **only databases the relay actually works for**, never every `/orbitdb/` topic it observes. Pubsub sightings are untrusted input; a record per sighting would be the unbounded growth #11 is about.
- It does not delete, unpin or enforce anything. Quotas are #11 Phase 2, unpin/GC are Phase 3-4; the plan is `docs/internal/implementation-plan-storage-inventory-and-retention.md`.
- `DatabaseService.inventory` is optional (`null`), so an embedder constructing a `DatabaseService` directly, and the existing tests, work without one.

`src/services/storage-usage.ts` is the other half: how big what the relay holds actually is.

- `StorageUsageTracker` walks the storage directories (`<storageDir>/ipfs/data`, `<storageDir>/ipfs/blocks`, `<storageDir>/orbitdb`), reads `statfs` for disk free, and counts Helia's pins, on an interval. `/pinning/stats` and the `relay_storage_*` gauges only ever read its last snapshot.
- It needs `init.storageDirectory`, which `startRelay` passes beside `orbitdbDirectory`: the datastore and blockstore arrive already open, so nothing else in the service knows where their files are. Without it the sizes report as unmeasured rather than guessed.
- `DatabaseService.storageUsage` is optional in the same way as `inventory`, and `DatabaseService.countHeliaPins()` is only called by the tracker's interval, never from a handler.
- It does not delete, unpin or enforce anything either. S3 of the plan; the three deletion operations and who may ask for them are S7 and `docs/internal/implementation-plan-storage-inventory-and-retention.md`.

### 6. Peer relays (relays connected to each other)

Operator reference: `docs/docusaurus/docs/concepts/peer-relays.md`. Dialling relays seen on the pubsub discovery topics is on by default (`RELAY_PEER_DISCOVERY` unset = `pubsub`; `off` dials only `RELAY_PEERS`); recognising is on by default (`RELAY_PEER_PROTOCOL=off`). The plan beyond (DHT rendezvous, lookup of a database's holder, benchmark) is #117.

`src/services/peer-relays.ts` is a libp2p service (`peerRelays`, mounted by `startRelay`) with two jobs:

- **Find, choose, keep.** `RELAY_PEERS` are always dialled, before and independently of the list. `pubsub` (the default) reads signed `@libp2p/pubsub-peer-discovery` records on `PUBSUB_TOPICS` from the pubsub `message` event (`onMessage`, `decodeDiscoveryRecord`): only `type: 'signed'` records whose key is their author's (`message.key`), never its own; at most 256 sighted relays, forgotten `sightingTtlMs` after their last record; sighted and listed candidates share the `max` places, a peer on both counts as listed. A sighted relay keeps its place only with the peer protocol (`answers()`; the hop protocol is enough for named and listed ones only). `RELAY_PEER_DISCOVERY=aleph` reads the open list of announced relays (`alephPeerRelaySource` in `src/config/peer-relays-env.ts`, `@le-space/aleph-bootstrap`, imported on first read; 5 pages, each read by itself, under the read's abort signal). Every listed relay is unknown: at most `RELAY_PEER_MAX`, at random, never itself, at most 256 entries and 8 addresses each. `isPublicDialAddress` is a strict allow-list: public IP + `tcp`, `tcp/ws`, `udp/quic-v1` or `udp/webrtc-direct/certhash` + `/p2p/<id>`, and public IP + `tcp/tls/sni/<name>/ws` + `/p2p/<id>` only when `<name>` is the AutoTLS name `<ip>.<base36 peer id>.libp2p.direct` of that same IP and peer id (`isAutoTlsName`): the websocket transport dials `wss://<name>`, and `libp2p.direct` answers with the IP in the name. No other host names for list or topic entries: nothing else is looked up, and the address dialled is the address checked. "Answers" = connection + identify + gossipsub + (peer protocol or circuit hop). One that does not answer loses its place and waits out a doubling backoff; only the connection that dial opened is closed. A lost one is redialled after a second; from the second loss of a connection that did not last `stableMs` the backoff applies.
- **Recognise.** The service handles `/orbitdb-relay/peer/1.0.0` only so that identify announces it. `isPeerRelay(peer)` is true for a peer that announces it, for a named relay, and for a listed relay whose place is `connected`; it waits for identify when a peer's subscriptions arrive first (gossipsub adds a peer on its inbound stream, before identify).

`setupOrbitdbReplicationHandlers` asks that service (found by name in the libp2p components, `findPeerRelayService`; absent, every peer is treated alike). For a topic a **peer relay** is subscribed to (`servePeerRelayTopic`): held open → nothing; `DatabaseService.holdsOnDisk()` (inventory record or manifest in the local blockstore, no network) → queue a sync, which opens it, then `DatabaseService.announceHeads()` (the peer subscribed before the database was open, so OrbitDB sees no new subscription to answer); not held → ignored, no fast lane, no sync. `rememberDatabasePeer` still records the peer relay.

- A relay does not take a database because a peer relay has it. Do not add a path that opens, fetches or subscribes on a peer relay's subscription for a database `holdsOnDisk()` is false for.
- A claim to be a relay gets a peer less, never more. Keep it that way: nothing may be granted on `isPeerRelay`.
- A peer id from the list or a topic record alone must never make a peer a "peer relay" — only a completed dial to it (authenticated by noise) or its own announcement does. Do not accept a discovery record that is unsigned or whose key is not its author's, and do not let a sighted peer keep a place on the hop protocol. A place in state `waiting` or `dialling` is not one (`holdsPlace`).
- A list entry must never cost a connected peer its connection: `connect()` does not dial a listed peer that is connected already and closes only a connection its own dial opened. libp2p's `openConnection` returns an existing connection without dialling, so "the dial succeeded" does not mean "this service opened it".
- After `connect()` the place is `connected` only if a connection is still open; `onDisconnect` acts on `connected` places only, so a peer that went during the check would otherwise never be dialled again.
- Stop aborts the list read and running dials (`stopping`). Keep new waits under that signal.
- Two relays cannot run in one process (OrbitDB's `./orbitdb/identities` lock); `mocha/lib/relay-child.mjs` forks one process per relay.

### 7. Closing databases nobody follows

Operator reference: `docs/docusaurus/docs/concepts/closing-unfollowed-databases.md`. Off until set: `RELAY_HELD_OPEN_QUIET_MS`, `RELAY_HELD_OPEN_MAX` (`src/config/held-open-env.ts`); with neither, nothing is closed and no timer runs.

A held-open database that nobody connected follows is closed, after a quiet time and above a cap. Closed is not deleted: blocks, inventory record and media pins stay. A subscription to a closed one reopens it from disk beside the sync queue (`scheduleReopen` → `DatabaseService.reopenClosedDatabase`, 8 at a time; falls back to a queued sync), because a sync of a database with nothing new waits ~5 s of one of two slots for an update; a dial of its heads protocol reaches the on-demand handler.

- **The choice** is `chooseDatabasesToClose` (`src/services/unfollowed-databases.ts`), a function of what `DatabaseService.heldOpenCandidates()` reports. **The look** (`sweepHeldOpen` in `setupOrbitdbReplicationHandlers`) runs on a timer, asks who follows (`isFollowed`: `pubsub.getSubscribers(topic)` without known peer relays, and every topic while a peer with unreadable subscriptions is connected) and calls `DatabaseService.closeUnfollowedDatabase()`.
- **Follows** = a connected peer that is not a peer relay is subscribed to the topic. A peer relay's subscription must not count: two connected relays would keep each other from closing. This grants a relay nothing (section 6: a claim to be a relay gets a peer less). A peer relay that subscribes still gets `servePeerRelayTopic`, which opens a database held on disk; that is how an entry on one relay reaches an app on another after both closed the database.
- **Unknown is not "not followed".** gossipsub drops an RPC over its decode bounds whole (`RELAY_PUBSUB_MAX_SUBSCRIPTIONS`), and an app sends all its subscriptions in one at a connect. `trackUnreadableSubscriptions` (`src/services/unreadable-subscriptions.ts`, installed on gossipsub in `src/config/libp2p.ts` and again by the handlers) marks such a peer until it disconnects; while one is connected nothing is closed. The rescue sync for closed databases counts known followers only (`hasKnownFollower`). Do not add a path that reads an incomplete view of subscribers as "not followed".
- **A database enters `pinnedOpenDatabases` through `holdOpen()` only.** It sets the last use and counts a reopen. Do not `set` the map directly.
- **Order of the close**, each step for a reason (see the doc comment of `closeUnfollowedDatabase`): check (not busy, not followed, no heads in flight, not used in the last 300 ms) with no `await` between the check and the closing marker; leave `pinnedOpenDatabases`; stop OrbitDB's Sync; apply the topic messages Sync had queued and `stop()` dropped (`noteTopicMessage`/`applyMessagesLeftAtClose`); wait for the heads exchanges it had taken; handle the update watcher's pending entries; close the readers, then the access-controller database once. With closing on, `openDatabase` reads the manifest first, notes a `pendingOpens` intent (no close begins on a group it may touch) and waits for the running closes of the database and of its access-controller database: OrbitDB hands out the closing instance until its `close` event, and opens an access-controller database inside `open()` where the relay cannot make it wait.
- **Busy** (`markBusy`/`unmarkBusy`): a sync marks the database and its access-controller database, the on-demand heads handler and the `/pinning/has-entry` scan mark the database. New code that works on an open database for longer than a tick must mark it too.
- **Access-controller databases.** OrbitDB hands one instance of an `orbitdb`/`orbitdb-deferred` controller's database to every database that reads it, and closing any reader closes it (`access.close`). So that database and all its open readers are one group (`groupOf`): closed together or not at all (`closeGroupOf`), one candidate for the choice with `size` = its held-open databases. A reader open but not held open (`openInstances`, a sync or an on-demand exchange has it) keeps the group open.
- A subscription from any peer counts as a use (`touchHeldOpen`): OrbitDB dials a peer that subscribes, and that dial has no stream yet.
- A pubsub that cannot name a topic's subscribers follows everything.
- Every guard here has a test that fails without it (`mocha/unfollowed-databases.mjs`, "what keeps a database open, each by itself" and the sections around it). Add one with each new guard.
- Tests: `mocha/unfollowed-databases.mjs` (choice and close, fake databases) and `mocha/unfollowed-databases-relay.mjs` (relay processes, `forkRelay` with `heldOpen`). A test relay that holds more than about a hundred databases needs `identifyAsRelay: true` (identify wrapped as in `startRelay`); with every heads protocol announced a peer cannot read its identify message and then fetches no block from it. A test app writes an entry before it connects, or after the relay holds the database open: an entry written right after the app opened the database, while connected, can be published before the relay listens on the topic.

### 8. Prometheus metrics endpoint

Human-facing route reference: **`docs/docusaurus/docs/reference/http-api.md`**.

`src/services/metrics.ts`:

- HTTP server exposes:
  - `GET /metrics` for Prometheus scraping
  - `GET /health`, `GET /multiaddrs`, pinning JSON routes (`/pinning/*`), and `GET /ipfs/<cid>` (pinned-local bytes only; see `streamPinnedCid` in `DatabaseService`)
- When `METRICS_HTTPS_ENABLED` is set and AutoTLS has PEM material, the same routes are also served over HTTPS on `METRICS_HTTPS_PORT` (see `docs/docusaurus/docs/reference/http-api.md`).
- **CORS:** all of the above respond with `Access-Control-Allow-*` so browser `fetch` from another origin works. Default allow-all: `METRICS_CORS_ORIGIN=*` (unset). Use a comma-separated allowlist of exact origins in production. `OPTIONS` preflight returns `204`.
- Defaults to port `9090`, but handles `EADDRINUSE` by retrying on an ephemeral port if the requested port is not `0`.
- Uses a singleton instance so creating `MetricsServer` multiple times does not double-register metrics.
- Supports explicit `stop()` to close the HTTP server on relay shutdown.

## Configuration (Environment Variables)

### Runtime / CLI

- `DATASTORE_PATH` / `RELAY_DATASTORE_PATH`: storage directory root
- `TEST_PRIVATE_KEY` / `RELAY_PRIV_KEY`: hex-encoded protobuf private key bytes (only used when running with `--test`)
- `RELAY_UNHANDLED_REJECTIONS=exit`: keep Node's default (the process ends on an unhandled promise rejection). Default `log`; see Sharp Edges
- `RELAY_ACCESS_CONTROLLERS`: comma-separated modules with additional OrbitDB access controllers (`src/access/configured-access-controllers.ts`); built-in types cannot be replaced

### libp2p network

- `RELAY_TCP_PORT` (default `9091`)
- `RELAY_WS_PORT` (default `9092`)
- `RELAY_WEBRTC_PORT` (default `9093`)
- `RELAY_LISTEN_IPV4` (default `0.0.0.0`)
- `RELAY_LISTEN_IPV6` (default `::`)
- `RELAY_DISABLE_IPV6=true|1`
- `RELAY_DISABLE_WEBRTC=true|1`
- `RELAY_DISABLE_BOOTSTRAP=true|1`: skip default public bootstrap peers (tests use this; isolated deployments only)
- `RELAY_PEERS`, `RELAY_PEER_DISCOVERY=aleph`, `RELAY_PEER_MAX`, `RELAY_PEER_REFRESH_MS`, `RELAY_PEER_ALEPH_*`, `RELAY_PEER_PROTOCOL`: peer relays (`src/config/peer-relays-env.ts`, section 6)
- `RELAY_HELD_OPEN_QUIET_MS`, `RELAY_HELD_OPEN_MAX`: close held-open databases nobody connected follows (`src/config/held-open-env.ts`, section 7); both off until set
- `RELAY_PUBSUB_MAX_SUBSCRIPTIONS`, `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER`: gossipsub's bounds on a peer's subscriptions; unset keeps gossipsub's defaults. The second needs gossipsub 17+, the pinned 16.1.0 ignores it
- `PUBSUB_TOPICS` or `VITE_PUBSUB_TOPICS`: comma-separated pubsub peer discovery topics
- `VITE_APPEND_ANNOUNCE` / `VITE_APPEND_ANNOUNCE_DEV`: comma-separated multiaddrs to append to announce set
- `disableAutoTLS` (truthy): disables AutoTLS service creation
- `STAGING=true`: makes AutoTLS use Let’s Encrypt staging directory

### Metrics

- `METRICS_PORT` (default `9090`, `0` for ephemeral)
- `METRICS_HOST` (default `127.0.0.1`)
- `RELAY_OPERATOR_TOKEN`: bearer token for the `operator-read`/`operator-write` route classes (`/metrics`, `/pinning/stats`, the unfiltered `/pinning/databases`, and `/admin/*`; `/health` and `/multiaddrs` stay public). Unset, those routes answer loopback callers only; set, they require the token from everybody. `RELAY_OPERATOR_TRUST_LOOPBACK=1` exempts local callers again. Classes and the gate live in `src/config/operator-auth-env.ts`; see `docs/docusaurus/docs/reference/http-api.md`
- `RELAY_OPERATOR_TRUST_LOOPBACK=1`: with a token set, let local callers skip it
- `RELAY_PINNING_LIST_ALL=1` turns on the full `GET /pinning/databases` listing (off by default; lookups by `address` always work)
- `RELAY_STORAGE_USAGE_TTL_MS` (default `300000`): how often the disk figures behind `/pinning/stats` and the `relay_storage_*` gauges are re-measured. `0` measures once at startup and never again. Never measured on a request — see the sharp edge below
- `RELAY_STORAGE_USAGE_MAX_ENTRIES` (default `250000`): entry budget per directory walk; a walk that hits it reports `truncated: true` and a lower bound
- `RELAY_PINNING_SYNC`, `RELAY_PINNING_HAS_ENTRY`, `RELAY_IPFS_GATEWAY` = `off|false|0` switch those routes off (on by default); see `src/config/http-exposure-env.ts`
- `METRICS_DISABLED=true|1`
- `METRICS_HTTPS_ENABLED=true|1`: when set, after AutoTLS provisions a cert, also listen for HTTPS on `METRICS_HTTPS_PORT` with the same routes; clients must use a hostname under `*.<base36PeerId>.libp2p.direct` (see `GET /health` / `docs/docusaurus/docs/reference/http-api.md`).
- `METRICS_HTTPS_PORT` (default `9443`)
- Nym VPN users: choose ports from [Nym exit policy](https://nymtech.net/.wellknown/network-requester/exit-policy.txt); see **`docs/docusaurus/docs/reference/ports.md`**
- `METRICS_CORS_ORIGIN`: `*` (default) or comma-separated allowlist, e.g. `https://app.example.com,http://localhost:5173`
- `METRICS_CORS_ALLOW_HEADERS` (optional): defaults to `Content-Type, Authorization`
- `METRICS_CORS_MAX_AGE` (optional): preflight cache seconds, default `86400`

### Logging

`src/config/logging.ts` controls both toggles and per-area log levels:

- `ENABLE_GENERAL_LOGS=false|0`
- `ENABLE_SYNC_LOGS=false|0`
- `ENABLE_SYNC_STATS=false|0`
- `LOG_LEVEL_CONNECTION=true`
- `LOG_LEVEL_PEER=true`
- `LOG_LEVEL_DATABASE=true`
- `LOG_LEVEL_SYNC=true`

Note: `src/utils/logger.ts` uses `@libp2p/logger` namespaces under `le-space:relay:*`.

## Build / Dist

- TypeScript build: `npm run build` runs `tsc` and then `scripts/add-shebang.mjs` to make the CLI executable.
- Published artifacts:
  - `dist/` (compiled JS + d.ts)
  - `README.md`, `LICENSE`
- Node requirement: `>=22` (see `package.json`).
- Module system: ESM (`"type": "module"`).

## Common Changes Agents Make (With Pointers)

### Add a new CLI flag

- `src/cli.ts` currently only checks for `--test`.
- Add parsing here (keep it simple, or introduce a parser library if you need options/values).
- Thread the option into `startRelay({ ... })` and/or environment resolution in `src/relay.ts`.

### Change syncing behavior

- If you need "real pinning" semantics (ensuring blocks are present), you will likely need to:
  - Decide which OrbitDB store types you support and how to traverse entries deterministically.
  - Move away from `db.all()` only, and use OrbitDB store APIs or underlying IPFS/Helia block fetching.
- Current implementation is in `src/services/database.ts` and triggered from `setupOrbitdbReplicationHandlers` in `src/services/orbitdb-replication-service.ts`.

### Adjust transport / listen addresses

- `src/config/libp2p.ts` is the single place to change listens/transports/services.
- Be careful changing defaults: downstream apps/tests may assume the current ports and the startup log markers.

### Extend metrics

- `src/services/metrics.ts` is a good place for new counters/histograms.
- Keep the singleton behavior (avoid double-registration in `prom-client`).

## Sharp Edges / Assumptions

- Pubsub topic strings are treated as OrbitDB addresses (see caveat above).
- `--test` key override expects a *hex string of protobuf bytes*, not a raw seed or base64.
- Passkey identities (`webauthn`): provider `^0.14.0` (GHSA-7j39-c465-x35x) verifies proofs in the current format and in the first one, which existing history is written under. Keep the provider's default; `configureWebAuthn({ acceptLegacyProofs: false })` would stop that history from verifying on the relay. The relay's `Identities` are wrapped with `withoutStaleIdentityCache` (orbitdb/orbitdb#1258). The `todo-delegation` controller lives in `src/access/delegated-todo-access-controller.ts` (taken from `@le-space/orbitdb-access-controller-delegated-todo` 0.1.0); keep its rules in step with simple-todo's.
- The relay's bitswap want list (`listenBeforeWantIsSent`, `src/services/bitswap-want-race.ts`) listens before it sends, and answers a want that comes in just after its block arrived with that block (kept 10 s, 64 blocks, 8 MiB; only blocks a want was waiting for). The fast lane, the sync and the on-demand heads exchange want the same blocks at once, and Helia asks bitswap only after an empty look in the local blockstore: in `@helia/bitswap` 4.0.20 such a late want rode on the cancelled entry and was never sent, or was sent to a peer that does not resend a block within 5 s, and failed after OrbitDB's 30 s (pad CI run 50658843047). It also cancels a want it gives up on at the peers it was sent to, once no other want waits for the block. Bitswap itself never sends a cancel, and a Helia peer that once answered "don't have" then ignores every later want of the relay for that block, even after it has the block (Helia 7.1.0's `put` announces before it stores, so the peer's own look misses). Without the cancel a retried sync never gets the block. It also sends to each peer by itself (`sendToEachPeerByItself`): bitswap waited until a round of wants was through to every peer, so one silent peer held back every want to the others for 10 s. Keep it at one send per peer at a time (`sendsUnderWay`): bitswap's network has 50 places for sends to all peers together, and a send per want would let one silent peer take them all. And it sends a new peer what was wanted while that peer was being given the list (`sendLateWantsToNewPeer`). Each correction replaces a method only while its source has the shape it corrects, so check the patterns at the top of the file when `@helia/bitswap` is raised; the log says which were left alone. Test: `mocha/bitswap-want-race.mjs`, `mocha/failed-sync-retry.mjs`.
- The relay's bitswap answers peers from the local blockstore only (`withLocalBitswapLedger` in `src/services/orbitdb-replication-service.ts`). Plain `withBitswap(helia)` hands its ledger Helia's networked blockstore, and with `@helia/bitswap` < 4.0.9 one wanted block the relay lacks stalls every reply queued with it (#66).
- OrbitDB (4.0.2 to 4.0.4) reads every chunk of a heads stream as exactly one head, so two heads in one chunk (`too many terminals`) or one head over several (`not enough data for type`) are lost (orbitdb/orbitdb#1261): the whole chunk fails to decode, so both heads in it are lost, not one. `scripts/repro-orbitdb-heads-chunking.mjs --slow-reader 200` reproduces it between two plain OrbitDB nodes (add `--framed` for the fix). `scripts/repro-orbitdb-heads-chunking-internet.mjs --relay <multiaddr>` runs the exchange over a circuit through a public relay, with no pubsub (the relay never sees the topic): a head over 256 KiB arrives in several chunks and both heads are lost, every time; small heads arrived one per chunk when the reader kept up. `scripts/repro-orbitdb-heads-relay-receiver.mjs --relay <multiaddr>` sends two such heads, unframed, to a deployed relay and fetches them back with a new peer: 0.12.3 took both in every run (it keeps the test database). 4.0.5-a5208ca.0 (`next`) still sends heads unframed. The relay's libp2p facade (`createLibp2pServiceFacade` in `src/services/orbitdb-replication-service.ts`) frames every `/orbitdb/heads/*` stream it registers a handler for or dials, one CBOR item per chunk, at most 4 MiB (`src/services/orbitdb-heads-framing.ts`). `CborItemSplitter` keeps its scan position between chunks so the work is linear in bytes received; do not go back to rescanning from the start of a head per chunk. A head must arrive within 30 s of waiting for it (`HEAD_DEADLINE_MS`; only time spent waiting on the source counts, never time the reader spends on earlier heads), or its stream is aborted and its buffer given back. A stream's first 64 KiB come from one 64 MiB pool, the rest from another; one remote peer holds at most 16 MiB; when a pool is full the peer holding the most gives way (`planRoom`, planned for both pools before any stream gives way), never to a peer that would then hold as much. Buffers shrink once a head is complete. Do not let a full pool refuse the peer that holds less. Heads handlers (the on-demand one included) take 4 streams per connection and direction (`withOrbitdbHeadsStreamLimits`). It is in the relay's code and not a pnpm patch on purpose: the relay is installed from npm and by the Aleph image, which carries no `patches/` directory. Keep OrbitDB's heads streams going through the facade; a path that hands OrbitDB a raw libp2p node loses the framing.
- Sync waits for update events before enqueueing pin jobs; if no update is observed during timeout, no new media pin enqueue occurs in that sync run.
- Shutdown now attempts coordinated queue/listener teardown, metrics server close, OrbitDB stop, and IPFS/libp2p stop; ordering still matters when extending lifecycle code.
- An inbound WebSocket frame `ws` refuses to parse (unmasked from a client, invalid opcode, reserved bit) is reported as an `'error'` event on the `ws` `WebSocket`, which `@libp2p/websockets` does not listen for, so Node rethrows it and the process exits — two unauthenticated bytes, a remote DoS. The guard is `guardWebSocketProtocolErrors` (`src/services/websocket-error-guard.ts`), wired in `startRelay` right after the client limiter, and it wraps the same `wsServer.handleUpgrade` to attach a handler to every socket the listener hands out. Keep it attached; there is no `process.on('uncaughtException')` net behind it, on purpose (see the module's header). The relay warns at startup when a `/ws` listener exists that the guard did not reach. Refusals are logged at most once per minute, with the number they stand for, and counted in `relay_websocket_protocol_errors_total{code}`.
- `@libp2p/circuit-relay-v2` (4.2.9 to 4.2.22) times relay reservations with `retimeable-signal` 1.0.1, whose `reset()` leaves the timer of the renewal before running (achingbrain/retimeable-signal#27), and its timer deletes whatever reservation the peer has when it fires. `withReservationTimers` gives each reservation a timer of its own as the library stores it. Calling the library's `signal.clear()` before a delete is not enough: it does nothing once the reservation was renewed. An app cannot notice a reservation the relay has dropped, since its connection and its relayed address stay; to check one, dial the peer through the relay from another node.
- `startRelay` listens for `unhandledRejection` (`src/services/unhandled-rejection-guard.ts`): the rejection is counted in `relay_unhandled_rejections_total` and logged under flood control (the counter is authoritative, the log a sample), and the relay keeps running. Only `exit` in `RELAY_UNHANDLED_REJECTIONS` turns it off. Several `startRelay` calls in a process share one listener. `exit` only means that call adds no listener: while another relay in the process runs with `log`, rejections are still logged and the process keeps running. The listener is on `process`, so it also covers the application that embeds `startRelay`, until `stop()`. This is not the `uncaughtException` net the WebSocket guard argues against, and there still is none; the module's header says why the two differ. A new code path must not lean on it: handle your rejections, and treat a rising counter as a bug report.
- `@libp2p/prometheus-metrics` calls `register.clear()` while libp2p starts, so a `prom-client` metric created at module load (as `orbitdb_sync_total` is) is dropped from the default registry and never reaches `/metrics`. `incWebSocketProtocolError` registers its counter on first use to dodge that; a new metric should do the same.
- Under heavy load, **Node** can rarely **abort** in **`CipherJob` / `errors->Empty()`** (OpenSSL/WebCrypto thread pool), often involving **`@peculiar/webcrypto`** (libp2p TLS/WebRTC). Mitigations: **`UV_THREADPOOL_SIZE`** (e.g. `1` to serialize), **`RELAY_DISABLE_WEBRTC`**, or a different Node patch build — see **`docs/docusaurus/docs/getting-started/systemd.md`** (Troubleshooting).

- The operator gate counts a caller as local only when the socket is loopback **and** there is no `X-Forwarded-For` (`isLocalCaller`). A loopback socket alone is not evidence: `relay-button`'s Caddy proxies `/metrics` and `/pinning/*` from the same host, so every caller on the internet arrives on loopback. The header may decide this **by presence only** — a proxy sets it, a caller cannot unset the one a proxy added, and setting it only loses privilege. `clientIp()` in `src/services/client-limits.ts` reads the header's *value* on purpose, to charge the real client; a value can be forged, so it must never decide authorization. A proxy that should publish operator routes needs `RELAY_OPERATOR_TOKEN` and must pass the `Authorization` header.
- Route classes default to `operator-read` for an unrecognised path (`routeClassOf`), so a new route cannot become public by being forgotten. A new app-facing route must be classed explicitly.
- The storage figures in `/pinning/stats` and the `relay_storage_*` gauges are **always read from a cache** (`StorageUsageTracker`, `src/services/storage-usage.ts`) and never measured on the request. A walk over the blockstore is thousands of `lstat` calls, so a per-request measurement would make these the most expensive routes on the relay and let anyone who can reach them load the box by polling. If you add a figure here, add it to the tracker's interval, not to the handler. `readPinCounts` calls back into `DatabaseService.pinCounts()`, which reads the snapshot again — the refresh starts on a microtask so that reentry cannot begin a second walk.
- A storage figure the relay could not measure is `null` with an `error`, never `0`, and the gauges leave it unset. These numbers exist to pick a quota from; "empty" and "unmeasurable" must not look the same. Snapshot freshness is exported as a **timestamp**, not an age, so `time() - metric` keeps rising once measurement stops.
- `pins` in `/pinning/stats` reports four disagreeing numbers on purpose (`DatabaseService.pinCounts`): sync history, held open, inventory records, Helia pins. Only the last is on disk. Do not sum them, and do not "fix" a restarted relay reporting `0, 0, 0, 120, 4213`.

## Files Worth Reading First

- `src/relay.ts`
- `src/config/libp2p.ts`
- `src/events/handlers.ts`
- `src/services/database.ts`
- `src/services/storage.ts`
- `src/services/metrics.ts`
