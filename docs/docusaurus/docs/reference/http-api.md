---
id: http-api
title: HTTP API
description: The metrics server routes — /health, /multiaddrs, /metrics, /pinning/*, and /ipfs/<cid>.
---

# HTTP API (metrics server)

The relay exposes a **plain HTTP** listener on **`METRICS_PORT`** (default **`9090`**), bound to
**`METRICS_HOST`** (default **`127.0.0.1`**). If **`METRICS_DISABLED=true`**, it is not started.

Routes fall into **classes**, and the operator classes are gated (see
[Route classes and the operator gate](#route-classes-and-the-operator-gate)). Routes can also be
switched off one by one (see [Route switches](#route-switches)).

Optionally, when **`METRICS_HTTPS_ENABLED=true`** and **AutoTLS** has provisioned a certificate
(`@ipshipyard/libp2p-auto-tls`, not disabled via **`disableAutoTLS`**), a second listener serves the
**same routes** over **HTTPS** on **`METRICS_HTTPS_PORT`** (default **`9443`**). The certificate is
the same PEM pair libp2p uses for **WSS**; the TLS hostname must match the AutoTLS wildcard:

- Serving zone: **`<base36(peerId CID bytes)>.libp2p.direct`**
- Valid HTTPS hostnames are one label under that zone, e.g. an IP-derived host like
  **`198-51-100-10.<that-zone>`** (not your vanity VPS hostname).

**Base URL (HTTP):** `http://<host>:<METRICS_PORT>`
**Base URL (HTTPS, when enabled and cert is ready):**
`https://<METRICS_HTTPS_PUBLIC_HOST or fallback host>:<EXTERNAL_METRICS_HTTPS_PORT or METRICS_HTTPS_PORT>`

`GET /health` and `GET /multiaddrs` include **`autoTlsServingZone`** and a **`metricsHttps`** object
(`enabled`, `listening`, `port`, `internalPort`, `externalPort`, `host`, `exampleUrl`,
`internalExampleUrl`) so operators can see the expected URL once TLS is up.

Implementation: `src/http/pinning-http.ts` (shared handler/server), `src/services/metrics.ts`
(metrics + TLS integration), and `DatabaseService.createPinningHttpHandlers()` in
`src/services/database.ts` (pinning handler methods).

**Nym VPN:** mixnet exits only allow specific destination ports. If you use
[Nym's exit policy](https://nymtech.net/.wellknown/network-requester/exit-policy.txt), pick
**`METRICS_PORT`** / **`METRICS_HTTPS_PORT`** from that list (e.g. **8008**, **8443** or **9443**)
and align **`RELAY_*`** / **`VITE_APPEND_ANNOUNCE`** as in [Ports](./ports.md).

The default **`relay`** entrypoint registers pinning handlers, so **`/pinning/*`** and **`/ipfs/*`**
are available. Embedded consumers can reuse the same behavior via
**`createPinningHttpRequestHandler()`** or **`PinningHttpServer`**.

## Limits per client

`POST /pinning/sync`, `POST /pinning/has-entry` and `GET /ipfs/*` make the relay work on
request, so each client may start only so many: by default 20 in ten seconds and 4 at a time.
Over that, the answer is **`429`** with `code: "too_many_requests"` and `Retry-After`. A client is
counted by its own IP; behind a proxy on the same machine (Caddy in relay-button's image) by the
last address in `X-Forwarded-For`, which is taken from a loopback peer only. The limits are set by
`RELAY_HTTP_REQUESTS_PER_10S_PER_IP` and `RELAY_HTTP_MAX_OPEN_PER_IP`
([environment variables](./environment-variables.md)).

## CORS

All documented routes support **browser cross-origin** access:

- **`OPTIONS *`** → **204** with `Access-Control-Allow-Methods`, `Access-Control-Allow-Headers`,
  `Access-Control-Max-Age`.
- Responses include **`Access-Control-Allow-Origin`**: `*` by default, or the request **`Origin`**
  when it matches **`METRICS_CORS_ORIGIN`** (comma-separated allowlist).

See **`METRICS_CORS_ORIGIN`**, **`METRICS_CORS_ALLOW_HEADERS`**, **`METRICS_CORS_MAX_AGE`** in
[Environment variables](./environment-variables.md#metrics--http).

**CORS preflight example**

```bash
BASE=http://127.0.0.1:9090
curl -sS -i -X OPTIONS "$BASE/pinning/sync" \
  -H "Origin: https://app.example.com" \
  -H "Access-Control-Request-Method: POST" \
  -H "Access-Control-Request-Headers: content-type"
```

Expect **`204`** and `Access-Control-*` headers.

## Route classes and the operator gate

Each route belongs to one class, and the class decides who may call it.

| Class | Routes | Who may call it |
| --- | --- | --- |
| `public` | `GET /health`, `GET /multiaddrs` | anyone |
| `app` | `POST /pinning/sync`, `POST /pinning/has-entry`, `GET /ipfs/<cid>`, `GET /pinning/databases?address=…` | anyone, subject to the per-client limits |
| `operator-read` | `GET /metrics`, `GET /pinning/stats`, `GET /pinning/databases` (unfiltered), `GET /pinning/inventory/*` | see below |
| `operator-write` | `POST /admin/databases/<address>/unpin`, `POST /admin/databases/<address>/readmit`, `POST /admin/gc`, `GET /admin/jobs`, `GET /admin/jobs/<id>` | see below |

An unrecognised path is treated as `operator-read`, so a route added later cannot become public by
being left out of the table.

`GET /multiaddrs` stays **public**: it is how this ecosystem discovers where a relay is reachable
(`relay-button` reads it from the browser), and the addresses are already announced over libp2p
identify and published to Aleph. The deployment-mode and AutoTLS fields it carries alongside them are
a redaction question, not a reason to make a relay undiscoverable.

`GET /pinning/databases` is in two classes on purpose. Naming one address tells the caller only
whether this relay holds that database, which is what an application asks, so it stays an `app`
call. Without a filter the route names **every** database the relay holds for other people, which is
operator data — and that spelling is off by default anyway (`RELAY_PINNING_LIST_ALL`).

### Configuring the gate

| Variable | Effect |
| --- | --- |
| *(none set)* | Operator routes answer **local callers only** — a loopback socket with no `X-Forwarded-For`. |
| `RELAY_OPERATOR_TOKEN=<secret>` | Operator routes require `Authorization: Bearer <secret>`, local callers included. |
| `RELAY_OPERATOR_TOKEN=<secret>` + `RELAY_OPERATOR_TRUST_LOOPBACK=1` | Bearer token for remote callers, local callers exempt. |

The relay logs which of the three states it is in at startup.

Refusals use the usual JSON error shape: `401` with `operator_auth_required` and a
`WWW-Authenticate: Bearer` header when no credentials were presented, `403` with
`operator_auth_invalid` when the token is wrong, and `403` with `operator_route_local_only` when no
token is configured and the caller is remote or was forwarded by a proxy. A route that is
**switched off** answers `404`
(`route_disabled`) before the gate, so it looks absent to everybody.

### What "local" means

A caller is local when the **TCP peer address** is loopback **and** the request carries no
`X-Forwarded-For` header. Both conditions are needed, because a loopback socket on its own says
nothing: a reverse proxy on the same host — the Caddy in `relay-button`'s image, which publishes
`/metrics` and `/pinning/*` — connects over loopback for *every* caller on the internet. Judging by
the socket alone handed those routes to all of them.

The header decides it only in the safe direction. A proxy sets `X-Forwarded-For` when it forwards,
so its **presence** means the request was forwarded and is therefore not this machine. A caller can
add the header but cannot remove the one a proxy adds, and adding it only ever takes privilege
away. Note the asymmetry with the per-client limiter, which reads the header's *value* to charge the
real client: a value can be forged, a presence cannot be erased, so only the presence may decide
authorization.

So a local Prometheus scrape and an operator `curl` on the box still need no configuration — they
send no such header. A proxy that is meant to publish operator routes needs
`RELAY_OPERATOR_TOKEN`, and should require the token at the proxy or inject the `Authorization`
header itself.

## Route switches

| Route | Default | Variable |
| ----- | ------- | -------- |
| `GET /pinning/databases` without `address`/`dbAddress` (full listing) | **off** | `RELAY_PINNING_LIST_ALL=1` turns it on |
| `GET /pinning/databases?address=…` | on | — |
| `POST /pinning/sync` | on | `RELAY_PINNING_SYNC=off` |
| `POST /pinning/has-entry` | on | `RELAY_PINNING_HAS_ENTRY=off` |
| `GET /ipfs/…` | on | `RELAY_IPFS_GATEWAY=off` |

A route that is switched off answers **`404`** with `{"ok":false,"code":"route_disabled"}`, before
any work or rate-limit slot. Embedded consumers pass the same switches as the **`routes`** option of
**`createPinningHttpRequestHandler()`** / **`PinningHttpServer`**; a value given there overrides the
environment.

## Endpoints

Use a base URL that matches your relay (replace host/port as needed):

```bash
BASE=http://127.0.0.1:9090
```

### `GET /health`

Liveness / quick status.

**Example**

```bash
curl -sS "$BASE/health"
```

**Response:** `200` `application/json`

```json
{
  "status": "ok",
  "version": "0.10.1",
  "peerId": "12D3KooW…",
  "connections": { "active": 42 },
  "multiaddrs": 13,
  "autoTlsServingZone": "…libp2p.direct",
  "metricsHttps": {
    "enabled": false,
    "listening": false,
    "port": null,
    "exampleUrl": null
  },
  "timestamp": "2026-04-03T12:00:00.000Z"
}
```

`version` is the relay's package version (from `package.json`, embedded at build time), so clients
can display which relay build they are connected to. `multiaddrs` is the **count** of advertised
multiaddrs, not the list (use **`GET /multiaddrs`**, whose response also carries `version`). When
**`METRICS_HTTPS_ENABLED`** is true and a certificate is active, **`metricsHttps.listening`** is
true, **`internalPort`** is the bound port, **`externalPort`** uses `EXTERNAL_METRICS_HTTPS_PORT`
when available, and **`exampleUrl`** uses the resolved AutoTLS hostname.

---

### `GET /multiaddrs`

Full dial address list for operators and clients.

**Example**

```bash
curl -sS "$BASE/multiaddrs"
```

**Response:** `200` `application/json`

- **`all`:** string multiaddrs (public addresses sorted before private).
- **`byTransport`:** `webrtc`, `tcp`, `websocket` subsets.
- **`best`:** first entry per transport (may be `null`).

```json
{
  "peerId": "12D3KooW…",
  "all": ["/ip4/…/tcp/…/p2p/…", "…"],
  "byTransport": {
    "webrtc": ["…"],
    "tcp": ["…"],
    "websocket": ["…"]
  },
  "best": {
    "webrtc": "…",
    "websocket": "…",
    "tcp": "…"
  },
  "autoTlsServingZone": "…libp2p.direct",
  "metricsHttps": {
    "enabled": false,
    "listening": false,
    "port": null,
    "exampleUrl": null
  },
  "timestamp": "2026-04-03T12:00:00.000Z"
}
```

In **deployed mode** (any of `PROXY_HOSTNAME`, `PUBLIC_IPV4`, or an `EXTERNAL_*_PORT` is set),
internal/private addresses are filtered out of `all`; in development mode all addresses are kept.
The response includes a `deployedMode` boolean for debugging.

---

### `GET /metrics`

Prometheus scrape endpoint.

**Response:** `200` text; **`Content-Type`** from `prom-client` (typically
`text/plain; version=0.0.4`).

Includes default process metrics and relay counters such as **`orbitdb_sync_*`**.

Storage gauges, read from the same cached snapshot as `/pinning/stats` — a scrape never starts a
measurement:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `relay_storage_bytes` | `directory` (`datastore`, `blockstore`, `orbitdb`, `other`, `total`) | bytes on disk |
| `relay_disk_bytes` | `kind` (`total`, `free`, `available`) | the filesystem holding the storage directory |
| `relay_pins_total` | `class` | the pin counts described under `/pinning/stats` |
| `relay_storage_inventory_total` | `kind` | records in the persistent inventory |
| `relay_storage_snapshot_timestamp_seconds` | — | when the snapshot was taken; alert on `time() - this` |
| `relay_storage_measure_duration_seconds` | — | what the last measurement cost |

Held-open databases (see [Closing databases nobody follows](../concepts/closing-unfollowed-databases.md)):

| Metric | Labels | Meaning |
| --- | --- | --- |
| `relay_held_open_databases` | — | databases held open now, read on the scrape (`relay_pins_total{class="heldOpen"}` is the same number from the cached snapshot) |
| `relay_held_open_closed_total` | `reason` (`quiet`, `cap`) | databases closed because nobody connected follows them; appears with the first close |
| `relay_held_open_reopened_total` | — | databases opened again after such a close; appears with the first reopen |

Host gauges, read from the kernel on each scrape (the machine, not the relay process — that is
`process_resident_memory_bytes`):

| Metric | Labels | Meaning |
| --- | --- | --- |
| `relay_host_memory_bytes` | `kind` (`total`, `available`) | `available` is `MemAvailable` on Linux, page cache included |
| `relay_host_load_average` | `period` (`1m`, `5m`, `15m`) | load average; compare with `relay_host_cpus` |
| `relay_host_cpus` | — | CPUs available to the relay |

`/metrics` is an **operator route**: from anywhere but loopback it needs
`Authorization: Bearer $RELAY_OPERATOR_TOKEN`. A Prometheus scraping through a reverse proxy uses
the same header (`authorization: { credentials: … }` in its scrape config).

A figure the relay could not measure is **left unset** rather than exported as zero, and label sets
are cleared on every scrape, so a directory that stops being measurable stops being reported
instead of reporting its last known size forever.

**Example**

```bash
curl -sS "$BASE/metrics"
curl -sS "$BASE/metrics" | head -n 20   # first lines only
```

---

### `GET /pinning/stats`

Aggregate pinning / sync counters maintained in memory.

**Example**

```bash
curl -sS "$BASE/pinning/stats"
```

**Response:** `200` `application/json`

```json
{
  "totalPinned": 5,
  "syncOperations": 120,
  "failedSyncs": 2,
  "pinnedMediaCids": ["bafy…", "…"],
  "pins": {
    "syncHistory": 5,
    "heldOpen": 2,
    "openDatabases": 3,
    "mediaPinnedInProcess": 41,
    "inventoryDatabases": 120,
    "inventoryMedia": 980,
    "inventoryMediaPinned": 974,
    "heliaPinned": 4213
  },
  "inventory": {
    "databases": 120,
    "mediaCids": 980,
    "pinnedMediaCids": 974,
    "oldestDatabaseSeenAt": "2026-09-02T08:11:04.000Z",
    "newestDatabaseSeenAt": "2026-12-05T09:40:12.000Z",
    "pendingWrites": 0
  },
  "storage": {
    "measuredAt": "2026-12-05T09:38:00.000Z",
    "ageMs": 132000,
    "stale": false,
    "durationMs": 940,
    "directories": {
      "datastore": { "path": "/data/relay/ipfs/data", "bytes": 41947136, "files": 19, "truncated": false, "error": null },
      "blockstore": { "path": "/data/relay/ipfs/blocks", "bytes": 5210111488, "files": 2144, "truncated": false, "error": null },
      "orbitdb": { "path": "/data/relay/orbitdb", "bytes": 59945472, "files": 48, "truncated": false, "error": null },
      "other": { "path": "/data/relay", "bytes": 0, "files": 0, "truncated": false, "error": null }
    },
    "totalBytes": 5312004096,
    "disk": { "path": "/data/relay", "totalBytes": 42139451392, "freeBytes": 19283968000, "availableBytes": 17398595584, "usedBytes": 22855483392 },
    "pins": { "heliaPinned": 4213, "heliaError": null }
  },
  "heldOpen": { "open": 2, "closedNow": 0, "closedQuiet": 0, "closedCap": 0, "reopened": 0 },
  "peerRelays": { "connected": 3, "named": 1, "max": 8, "candidates": 12, "sighted": 5, "backedOff": 2, "recognised": 4, "listReadAt": "2026-04-03T11:50:00.000Z" },
  "syncQueue": {
    "waiting": 0,
    "active": 1,
    "activeTopics": [{ "topic": "/orbitdb/zdpu…", "runningMs": 1840 }],
    "queuedTopics": 1,
    "cooldownTopics": 0,
    "retryingTopics": 0,
    "timedOutSyncs": 0,
    "detached": 0,
    "handedBackSyncs": 0,
    "awaitedTopics": 1
  },
  "timestamp": "2026-04-03T12:00:00.000Z"
}
```

**`heldOpen`** is about the databases the relay closes because nobody connected follows them
(`RELAY_HELD_OPEN_QUIET_MS`, `RELAY_HELD_OPEN_MAX`; see
[Closing databases nobody follows](../concepts/closing-unfollowed-databases.md)): `open` now,
`closedNow` closed and on disk, `closedQuiet` / `closedCap` closes since the relay started, and
`reopened`. With neither variable set only `open` is ever above zero.

**`peerRelays`** counts the other relays this relay is connected to (`connected`, `named`, `max`,
`candidates`, `sighted`, `backedOff`, `recognised`, `listReadAt`). Counts only: no addresses, no peer ids and
no database addresses. The fields are described in [Peer relays](../concepts/peer-relays.md#what-it-says-about-itself).

**`syncQueue`** describes the queue behind pubsub-driven discovery, and is absent while the
replication service is not running.

- **`waiting`** / **`active`:** topic syncs queued for a slot, and running in one (two slots). A
  database the relay has no copy of (its manifest alone is none) and whose topic no connected
  app is subscribed to is passed over, or gives its slot back within about a second. Another
  relay's subscription does not count as an app's.
- **`detached`:** syncs still at work without a slot: they gave it back, or timed out. A sync
  cannot be stopped, so these run beside the two in `active` until they end by themselves. At most
  `RELAY_ORBITDB_SYNC_HANDED_BACK_MAX` (8) run on after giving their slot back; above that a sync
  keeps its slot.
- **`handedBackSyncs`:** how many syncs gave their slot back since the relay started.
- **`awaitedTopics`:** topics the relay subscribed to ahead of a sync and has not left yet. It
  leaves one when no app is on it any more (`RELAY_ORBITDB_TOPIC_LEAVE_MS`), and hands it over to
  OrbitDB when the database is open. At most 512.
- **`activeTopics`:** which topics hold those slots and for how long, longest first. A
  topic sitting here for minutes is the database to investigate; before this existed,
  answering "which one is stuck?" meant reading the relay's journal on the host.
- **`queuedTopics`:** topics queued or running — a topic already in here is not enqueued again.
- **`cooldownTopics`:** topics held back after a sync timed out (see
  `RELAY_ORBITDB_SYNC_COOLDOWN_MS`).
- **`retryingTopics`:** topics whose sync failed and is to run again, because an app is still
  subscribed (see `RELAY_ORBITDB_SYNC_RETRY_MS`, `RELAY_ORBITDB_SYNC_RETRIES`).
- **`timedOutSyncs`:** syncs whose slot was reclaimed on timeout. A rising count means some
  database cannot be synced; a jammed queue would otherwise be indistinguishable from an idle one,
  since `syncOperations` is incremented *inside* the sync that never starts.

**`pins`** reports four different claims about one relay, deliberately not added together:

- **`syncHistory`** — databases *this process* has synced. Lost on restart; this is what
  `totalPinned` has always been.
- **`heldOpen`** / **`openDatabases`** — handles open right now.
- **`inventory*`** — the durable record of what the relay holds, which survives a restart.
- **`heliaPinned`** — Helia's own pin set. The only one of the four that is on disk.

A relay that has just restarted reports something like `0, 0, 0, 120, 4213`, and that is correct,
not a bug. Reading any one of them as "what the relay holds" is what made the old `totalPinned`
useless as a storage figure.

**`storage`** is a cached measurement, `null` until the first one completes. It is never taken on
the request: a directory walk over the blockstore is thousands of `lstat` calls, so refreshing it
per request would make this the most expensive route on the relay and give anyone who can reach it
a way to load the box by polling. Instead:

- A refresh runs every `RELAY_STORAGE_USAGE_TTL_MS` (default 300000, 5 minutes). Setting it to `0`
  measures once at startup and never again.
- `ageMs` and `stale` say how old the figures are. A stale snapshot is still served — the caller is
  told, not made to wait — and a refresh is started for the next one. Concurrent callers share one
  walk, so polling cannot stack measurements.
- `durationMs` is what the measurement itself cost. On a 2 GB VM that number is part of the answer.
- `bytes: null` with an `error` means the directory could not be read. That is **not** zero: a
  figure nobody could measure and a directory that is empty must not look the same.
- `truncated: true` means the walk hit `RELAY_STORAGE_USAGE_MAX_ENTRIES` (default 250000) and
  `bytes` is a lower bound.
- Symlinks are counted as the link and never followed, so a link out of the blockstore cannot
  attribute someone else's bytes to this relay, and a link back into it cannot count the same
  bytes twice.
- `totalBytes` adds up all four directories, and each byte is counted once. `other` is the storage
  root walked with the three measured subtrees **excluded** — measuring the root whole would double
  every `lstat` call for a figure that overlaps the others, so what is reported instead is whatever
  else is under the storage directory. A non-zero `other` on a relay that should only hold those
  three is worth a look.
- `disk.availableBytes` is what an unprivileged writer can still use, which is what actually runs
  out; `freeBytes` includes the reserve only root may touch.

**`storageAdmission`** is the global storage limit, `null` when it is off or the relay has no
storage directory. `frozen: true` means the relay accepts nothing new (see
[Storage limit](#storage-limit)). Its figures come from its own `statfs` every
`RELAY_STORAGE_ADMISSION_INTERVAL_MS`, not from the walk above, so they are at most 30 s old by
default:

```json
"storageAdmission": {
  "frozen": false,
  "highWaterPercent": 90,
  "resumeBelowPercent": 88,
  "minFreeBytes": null,
  "usedPercent": 1.6,
  "availableBytes": 20547325952,
  "measuredAt": "2026-12-30T12:00:00.000Z",
  "frozenSince": null,
  "refused": { "database": 0, "entry": 0, "media": 0, "block": 0 }
}
```

**`removedDatabases`** counts the databases an operator removed, which the relay refuses
([Operator removal and GC](#operator-removal-and-gc-admin)).

---

### `GET /pinning/inventory/databases` and `GET /pinning/inventory/media`

The persistent storage inventory itself, paginated. `operator-read`: these say what the relay
holds and for whom, which is operator data even though the paths sit under `/pinning/`.

**Query:** `cursor` (from the previous page's `nextCursor`), `limit` (clamped by the inventory;
a `limit` that is not a positive number is ignored rather than refused).

```bash
curl -sS "$BASE/pinning/inventory/databases?limit=50"
curl -sS "$BASE/pinning/inventory/databases?cursor=L2xlLXNwYWNl…&limit=50"
curl -sS "$BASE/pinning/inventory/media?limit=50"
```

**Response:** `200` `application/json`

```json
{
  "records": [
    {
      "address": "/orbitdb/zdpu…",
      "firstSeenAt": "2026-09-02T08:11:04.000Z",
      "lastAccessAt": "2026-12-05T09:40:12.000Z",
      "origin": "pubsub",
      "entryCount": 412,
      "mediaCount": 7
    }
  ],
  "total": 120,
  "nextCursor": "L2xlLXNwYWNl…"
}
```

Media records additionally carry **`pinnedInProcess`**, reconciled against this process's own pin
set, so a CID the inventory calls pinned but Helia has since lost is visible as such.

**`503 inventory_unavailable`** when the relay runs without an inventory. That is deliberately not
an empty listing: "we hold nothing" and "we cannot say what we hold" are different answers and only
one of them is safe to act on. **`501 not_implemented`** from a host embedding handlers that predate
the inventory; **`404 unknown_inventory`** for any other name under `/pinning/inventory/`.

---

### `GET /pinning/databases`

Databases the relay has successfully synced at least once (tracked addresses).

**Query (optional, targeted listing)**

- **`address`** or **`dbAddress`** — exact OrbitDB address (same string as in the list). Use URL
  encoding if the value contains characters that are not safe in a query string.

When this parameter is present, the relay returns **only** that entry if it appears in sync history;
otherwise **`404`**.

Without it (or with an empty value) this is the **full listing**, which is **off by default**
(`404 route_disabled`). Turn it on with **`RELAY_PINNING_LIST_ALL=1`** for tests or a private relay.

**Examples**

```bash
# All databases the relay has recorded
curl -sS "$BASE/pinning/databases"

# One database by address (percent-encode if needed)
curl -sS -G "$BASE/pinning/databases" \
  --data-urlencode "address=/orbitdb/zdpuBExampleAddressReplaceMe"
```

**Response:** `200` `application/json`

```json
{
  "databases": [
    { "address": "/orbitdb/…", "lastSyncedAt": "2026-04-03T12:00:00.000Z" }
  ],
  "total": 1
}
```

**Targeted, unknown address:** **`404`** `application/json`

```json
{
  "ok": false,
  "error": "Database address not found in relay sync history"
}
```

---

### `POST /pinning/sync`

Trigger **targeted sync** for one OrbitDB address (same work as pubsub-driven sync: open DB, wait
for updates / fallback scan, enqueue media pins).

Unlike the normal pubsub-triggered path, this explicit recovery path starts a fresh sync and may
reconnect peers previously observed subscribing to the database topic. Reconnection gives OrbitDB's
native heads topology another opportunity to discover a newer writer head; the HTTP API does not
transfer application entries itself. See [Peer recovery](../concepts/peer-recovery.md).

**Address (choose one)**

1. **JSON body** (preferred): `Content-Type: application/json`

```json
{ "dbAddress": "/orbitdb/zdpu…" }
```

2. **Query string:** **`dbAddress`** or **`address`** — useful when you want a POST without a body,
   e.g. `curl -X POST "$BASE/pinning/sync?dbAddress=..."`.

If both are provided, the **JSON `dbAddress` wins** when it is a non-empty string after trim.

**Examples**

```bash
curl -sS -X POST "$BASE/pinning/sync" \
  -H "Content-Type: application/json" \
  -d '{"dbAddress":"/orbitdb/zdpuBExampleAddressReplaceMe"}'

# Same sync, address only in the query string (encode `/` as %2F if your client requires it)
curl -sS -X POST "$BASE/pinning/sync?dbAddress=/orbitdb/zdpuBExampleAddressReplaceMe"
```

**Success:** `200` `application/json`

```json
{
  "ok": true,
  "dbAddress": "/orbitdb/zdpu…",
  "receivedUpdate": true,
  "fallbackScanUsed": false,
  "extractedMediaCids": ["bafy…"],
  "coalesced": true
}
```

- **`receivedUpdate`:** at least one OrbitDB **`update`** event during the sync window.
- **`fallbackScanUsed`:** media CIDs taken from **`db.all()`** because no update arrived in time.
- **`coalesced`:** present only when this call waited on another in-flight sync for the same
  **`dbAddress`**.

**Errors:**

- **`400`** — invalid JSON, or missing **`dbAddress`** in both JSON body and query
  (`dbAddress` / `address`): `{ "ok": false, "error": "…" }`
- **`400`** — **`dbAddress`** is not a database's address, which is `/orbitdb/<hash>` and nothing
  after it: `{ "ok": false, "code": "invalid_address", "error": "…" }`. Nothing is opened, fetched
  or recorded for it. `POST /pinning/has-entry` answers the same, and `invalid_entry_hash` for an
  **`entryHash`** too long to be one.
- **`500`** — sync failed: `{ "ok": false, "error": "…" }`
- **`504`** — the sync did not finish within `RELAY_PINNING_SYNC_TIMEOUT_MS` and is **still
  running**: `{ "ok": false, "code": "sync_timeout", "error": "…" }`. Retry later rather than
  treating it as a failure; the retry coalesces onto the sync already in flight.
- **`507`** — the relay's storage limit is reached and it takes in nothing new:
  `{ "ok": false, "code": "storage_full", "error": "…" }`, with `Retry-After: 600`. Nothing was
  recorded or fetched for the request.
- **`410`** — the relay operator removed this database:
  `{ "ok": false, "code": "database_removed", "error": "…" }`.

---

### `GET /ipfs/<cid>` and `GET /ipfs/<cid>/<path…>`

Stream **raw bytes** for content using the configured gateway mode. The default relay uses
**pinned-first with Helia network fallback**:

1. try locally pinned content first,
2. if not pinned locally, fall back to Helia `unixfs.cat`,
3. network fetch is therefore allowed in the default mode.

Embedded consumers can switch the handler to **`pinned-only`** mode when they want strict local-only
behavior.

**Path:**

- The first segment after `/ipfs/` is the **CID** (URL-encoded if needed).
- Further segments are an optional **UnixFS path inside a directory CID** (e.g.
  `/ipfs/bafyDIR/file.jpg`).

**Success:** `200`

- **`Content-Type`:** `application/octet-stream` (current implementation).
- **`Cache-Control`:** `private, no-store`.

**Errors:** JSON body `application/json` where noted.

| Status | Meaning |
| ------ | ------- |
| `400`  | Missing CID, invalid encoding, invalid CID, or directory without a file path (directories cannot be listed as a whole). |
| `404`  | CID not pinned locally, or file/path not available offline. |
| `500`  | Pin check failed. |
| `503`  | IPFS/blockstore not available. |

**Security note:** This endpoint is **unauthenticated**: anyone who knows a CID the relay holds
can read it. Switch it off with **`RELAY_IPFS_GATEWAY=off`** where nobody needs it, and do not
expose **`METRICS_PORT`** beyond loopback or a trusted network.

**Examples**

```bash
# Raw file or block (CID must be pinned locally on this relay)
curl -sS -f -o ./out.bin "$BASE/ipfs/bafyBEIGReplaceWithRealCid"

# File inside a directory CID (UnixFS path after the CID)
curl -sS -f -o ./photo.jpg "$BASE/ipfs/bafyBEIGDirectoryCid/photos/cat.jpg"
```

`-f` makes curl exit non-zero on HTTP **4xx/5xx** (errors return JSON bodies you can inspect without
`-f`).

---

### Storage limit

When the disk holding the relay's data reaches `RELAY_STORAGE_HIGH_WATER_PERCENT` (default **90 %**,
counted as `df` does: used / (used + available)), or has fewer than `RELAY_STORAGE_MIN_FREE_BYTES`
available, the relay accepts **nothing new** until usage is 2 points below the mark again:

- no new database: syncs are refused (`POST /pinning/sync` answers `507`), the fast lane fetches no
  manifest, and the on-demand heads protocol takes in no database the relay does not hold;
- no new entry in a database it holds: OrbitDB's join is refused, and the peer offers the head again
  with its next heads exchange or write, so the skipped entries arrive once there is room;
- no new media pin, and no new block by any other path (the Helia blockstore refuses blocks it does
  not hold yet; the gateway's network fallback answers `507`).

What the relay holds is still served: held-open databases stay open, a database closed for want of a
follower is opened again, and peers can read every block on disk. The state is in
`/pinning/stats` `storageAdmission`, in `relay_storage_admission_frozen` and
`relay_storage_admission_refused_total{kind}` on `/metrics`, and in one log line when it changes.
The variables are in [Environment variables](./environment-variables.md#storage-limit).

---

### Operator removal and GC (`/admin/…`)

`operator-write`: callable only as the [operator gate](#configuring-the-gate) allows. Two steps, as
far apart as the plan wants them: an **unpin** removes one database's pins and makes its blocks GC
candidates, a **GC** deletes them. Both are **dry runs unless the body says `"dryRun": false`**
(or the query `?dryRun=false`), and both answer `202` with a job at once:

```json
{ "ok": true, "job": { "id": "6f1c0a52-…", "kind": "unpin-database", "target": "/orbitdb/zdpu…",
  "dryRun": true, "status": "queued", "createdAt": "…", "caller": { "via": "token", … } } }
```

Jobs run one at a time, in order. `GET /admin/jobs/<id>` shows one (`queued`, `running`, `done` with
a `result`, or `failed` with an `error`); `GET /admin/jobs` the last 50. Jobs are kept in memory until
the relay restarts; each is also written, when asked for and when finished, to an audit record in the
datastore (`/le-space/relay/operator/audit/…`) with who asked (`token` or `loopback`, the socket
address, `X-Forwarded-For`; never the token).

**`POST /admin/databases/<address>/unpin`** — `<address>` is the URL-encoded address
(`%2Forbitdb%2Fzdpu…`) or the bare hash (`zdpu…`).

1. A database that is the access controller of another kept database is not removed (the job fails
   and says which).
2. From then on the database is refused: no sync (`410`), no heads exchange, no join. The refusal is
   stored and survives a restart; `POST /admin/databases/<address>/readmit` lifts it.
3. It is closed, whether or not anybody follows it, and its entries, its manifest and the media only
   it refers to are unpinned. Its inventory record goes.
4. **Kept**: an access-controller database or `/ipfs/` access-controller block another kept database
   uses; media that the entries of any other kept database refer to (every kept database's entries
   are read for this, because the inventory learns media only from the newest entry of a batch, and
   if one of them cannot be read, no media is unpinned); every writer identity block.

The dry run reports the same without changing anything:

```json
{ "address": "/orbitdb/zdpu…", "entries": 1250,
  "accessController": null,
  "accessControllerBlock": { "cid": "bafy…", "shared": true },
  "media": { "unpin": 37, "kept": { "otherReferrers": 2, "unreadableDatabases": 0 }, "databasesRead": 41 },
  "identities": "kept (shared between databases, not attributable)",
  "estimatedBytes": 18734112 }
```

`estimatedBytes` counts the entries and the media roots; GC's dry run gives the exact figure.

**`POST /admin/gc`** — deletes the GC candidates that are still unpinned and not used by a kept
database (checked again under the blockstore's write lock), and the OrbitDB directories of removed
databases. Candidates of a database readmitted since are dropped, not deleted. Helia's own `gc()` is
not used: it would delete every unpinned block, and the relay keeps access-controller and identity
blocks of kept databases unpinned.

```json
{ "blocks": { "deleted": 1288, "bytes": 18911204 },
  "directories": { "deleted": 1, "bytes": 412331, "inUse": 0 },
  "skipped": { "pinnedAgain": 0, "inUse": 1, "readmitted": 0, "missing": 0 },
  "freedBytes": 19323535 }
```

```bash
A=$(printf %s "/orbitdb/zdpu…" | jq -sRr @uri)
curl -sS -X POST -H "Authorization: Bearer $RELAY_OPERATOR_TOKEN" "$BASE/admin/databases/$A/unpin"
curl -sS -H "Authorization: Bearer $RELAY_OPERATOR_TOKEN" "$BASE/admin/jobs/<id>"
curl -sS -X POST -H "Authorization: Bearer $RELAY_OPERATOR_TOKEN" -H 'Content-Type: application/json' \
  -d '{"dryRun":false}' "$BASE/admin/databases/$A/unpin"
curl -sS -X POST -H "Authorization: Bearer $RELAY_OPERATOR_TOKEN" "$BASE/admin/gc"
```

Errors: `400` `invalid_address` (not an OrbitDB address), `404` `job_not_found`, `501` when the
embedder's handler set has no operator jobs, `503` `operator_jobs_unavailable` while the replication
service is not running.

Not here: deletion by a database's owner, expiry by lease, trimming entries, and client-driven media
pins (S6). See `docs/internal/implementation-plan-storage-inventory-and-retention.md`.

---

### Other methods / paths

- **`OPTIONS`** — CORS preflight for any path; **204** (see example under [CORS](#cors)).
- Unknown path — **`404`** plain text `Not found`.

```bash
curl -sS -i "$BASE/no-such-route"
```

## Disabling the server

Set **`METRICS_DISABLED=true`** (or **`1`**). The CLI and library will not listen on
**`METRICS_PORT`**; all routes above are unavailable.

## Related docs

- [Environment variables](./environment-variables.md) (Metrics + CORS).
- [Ports](./ports.md) and [systemd deployment](../getting-started/systemd.md).
