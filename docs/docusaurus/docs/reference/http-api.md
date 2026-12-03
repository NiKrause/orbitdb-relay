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
| `operator-read` | `GET /metrics`, `GET /pinning/stats`, `GET /pinning/databases` (unfiltered) | see below |
| `operator-write` | `/admin/…` | see below |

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
  "syncQueue": {
    "waiting": 0,
    "active": 1,
    "activeTopics": [{ "topic": "/orbitdb/zdpu…", "runningMs": 1840 }],
    "queuedTopics": 1,
    "cooldownTopics": 0,
    "timedOutSyncs": 0
  },
  "timestamp": "2026-04-03T12:00:00.000Z"
}
```

**`syncQueue`** describes the queue behind pubsub-driven discovery, and is absent while the
replication service is not running.

- **`waiting`** / **`active`:** topic syncs queued for a slot, and running in one (two slots).
- **`activeTopics`:** which topics hold those slots and for how long, longest first. A
  topic sitting here for minutes is the database to investigate; before this existed,
  answering "which one is stuck?" meant reading the relay's journal on the host.
- **`queuedTopics`:** topics queued or running — a topic already in here is not enqueued again.
- **`cooldownTopics`:** topics held back after a sync timed out or failed (see
  `RELAY_ORBITDB_SYNC_COOLDOWN_MS`).
- **`timedOutSyncs`:** syncs whose slot was reclaimed on timeout. A rising count means some
  database cannot be synced; a jammed queue would otherwise be indistinguishable from an idle one,
  since `syncOperations` is incremented *inside* the sync that never starts.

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
- **`500`** — sync failed: `{ "ok": false, "error": "…" }`
- **`504`** — the sync did not finish within `RELAY_PINNING_SYNC_TIMEOUT_MS` and is **still
  running**: `{ "ok": false, "code": "sync_timeout", "error": "…" }`. Retry later rather than
  treating it as a failure; the retry coalesces onto the sync already in flight.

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
