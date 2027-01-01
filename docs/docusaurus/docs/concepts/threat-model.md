---
id: threat-model
title: Threat model
description: What a relay sees, what it cannot do, what it is exposed to, and what an operator can do about it.
---

# What a relay can and cannot do, and what it is exposed to

`orbitdb-relay` sits between the browsers of every app that uses it. It introduces peers, carries a connection when two browsers cannot reach each other, and keeps a copy of their OrbitDB databases so a device that comes later still finds them. This page has two readers: somebody whose app uses a relay and who wants to know what they hand it, and somebody who runs one and wants to know what the internet can do to it.

The relay adds availability. It is never the thing that keeps data secret or decides who may write: that is the app's work, and what each app does about it is in the app's own threat model ([deContact](https://github.com/NiKrause/deContact/blob/main/docs/how-it-works.md), [Belege](https://github.com/Le-Space/belege/blob/main/docs/threat-model.md), [Simple-Todo](https://github.com/NiKrause/simple-todo)).

## For people whose app uses a relay

### What a relay sees

- **Your IP address and peer ID**, and when you were connected.
- **Which databases you fetch and bring.** A database address is stable, so a relay can tell that the same database is opened from two places, and by which peers.
- **Every entry it replicates**, exactly as the app wrote it: who signed it, in which order, under which key. Whether it can read the content depends on the app alone. Simple-Todo's `main` writes plain text; deContact seals each card to the book's owner and leaves only what the access controller has to check.
- **Media an app pins beside its entries**, by CID.
- **Whatever an app chooses to tell it.** deContact tells a relay you entered as your own who your contacts are, so that it keeps their books; no other relay is told.

### What a relay cannot do

- **Write as you.** Every entry is signed, and the relay verifies it with the same identity provider and the same access controller as the app. It cannot forge an entry under another identity's key.
- **Let somebody in who may not write.** It runs the app's `canAppend`. An entry the access controller refuses is not replicated.
- **Read a relayed connection.** Traffic between two browsers through the circuit relay is encrypted end to end; the relay carries bytes.
- **Read what the app encrypted.** It holds no application key.

### What a relay can do, and you cannot prevent

- **Stop serving**, for everybody or for you. Use more than one relay; the apps dial several.
- **Withhold or delay** entries: hand a peer an older state of a database than it has. It cannot invent entries, only leave some out. A peer that also reaches the writer directly, or a second relay, gets them anyway.
- **Keep what it was handed.** A relay pins everything it replicates and releases nothing by itself. Deleting in the app adds an entry; the older ones stay on every relay that had them.
- **Record what it sees.** Logs are the operator's choice. A relay somebody else runs is a relay you trust with the list above.
- **Run other code than this repository.** Nothing a browser can check proves which version a relay runs. `/health` names a version and the peer ID; that is a statement, not a proof. Where it matters, run your own, or use one whose image is attested.

## For people who run a relay

### What reaches it

Anybody on the internet reaches the libp2p ports. No peer is authenticated before it connects, and none can be: a relay that only served known peers would introduce nobody.

| Surface | Who reaches it | What limits it |
| --- | --- | --- |
| WebSocket, TCP, QUIC, WebRTC listeners | anyone | connections per IP (`RELAY_WS_*`), total connections, pending upgrades |
| Circuit relay | anyone | reservations, bytes and duration per circuit (`RELAY_CIRCUIT_*`) |
| Pubsub and OrbitDB sync | any connected peer | only a topic that is a database's address; two sync slots and at most 8 syncs beside them, timeouts, a doubling cooldown per database; 512 topics subscribed to ahead of a sync |
| `GET /health`, `/multiaddrs` | anyone | public on purpose |
| `POST /pinning/sync`, `/pinning/has-entry`, `GET /ipfs/<cid>` | anyone | 20 requests in ten seconds and 4 at a time per IP; each can be switched off |
| `/metrics`, `/pinning/stats`, `/pinning/inventory/*`, unfiltered `/pinning/databases`, `/admin/…` | the operator | local callers only, or `RELAY_OPERATOR_TOKEN` |

### What it defends against

- **A malformed frame taking the process down.** A WebSocket frame the parser refuses closes that connection, not the relay ([#98](https://github.com/NiKrause/orbitdb-relay/pull/98)).
- **A promise rejection nobody handled taking the process down.** From 0.11.6 the relay counts it in `relay_unhandled_rejections_total`, logs it with its stack (one line a minute at most) and keeps running, where Node would end the process. The counter is the complete record; the log shows a sample. The work that rejected is not retried, and a real bug no longer restarts the relay: alert on the counter. `RELAY_UNHANDLED_REJECTIONS=exit` keeps Node's default. A synchronous exception still ends the process; there is no net for those.
- **Operator routes read through a proxy.** A caller counts as local only when the socket is loopback and the request carries no `X-Forwarded-For` ([#97](https://github.com/NiKrause/orbitdb-relay/pull/97)). A route that is not in the table is an operator route, so a new one cannot become public by omission.
- **Naming other people's databases.** The per-database protocols are answered but no longer announced in identify ([#83](https://github.com/NiKrause/orbitdb-relay/pull/83)); the full listing is off by default; asking about one address says only whether the relay holds it.
- **Publishing record contents.** HTTP answers carry an entry's hash, never its key or value ([#55](https://github.com/NiKrause/orbitdb-relay/pull/55)). `RELAY_PINNING_EXPOSE_RECORD_VALUES=1` brings them back for debugging; leave it off on a relay others use.
- **A name where an address belongs.** A pubsub topic, the address in a request and the access controller a manifest names are acted on only when they are a database's address: `/orbitdb/<hash>`, nothing after it, of the usual length. The relay opens no database by name, and looks at a database's manifest before OrbitDB opens it. A CID from outside is parsed only out of a text short enough to be one.
- **One peer or one database stalling the rest.** Syncs, manifest fetches and subscribes are bounded. A sync that gives its slot back runs on beside the two slots, at most 8 at a time (`RELAY_ORBITDB_SYNC_HANDED_BACK_MAX`), and the relay leaves a topic nobody is on any more, so that what it is subscribed to does not grow with everything ever announced. Reading heads costs time linear in the bytes received; a head is at most 4 MiB and must arrive within 30 s of waiting for it (about 140 KB/s for the largest); heads in progress draw on two pools of 64 MiB for the process and 16 MiB per remote peer, and when a pool is full the peer holding the most gives way, never one that holds less; 4 heads streams per connection, database and direction; bitswap answers from the local blockstore only, so a block nobody serves does not block the others ([#71](https://github.com/NiKrause/orbitdb-relay/pull/71)).
- **Entries from identities that prove nothing.** Identities are verified by signature. Two advisories against the passkey provider were about exactly this ([GHSA-326j-4cc3-4rrg](https://github.com/Le-Space/orbitdb-identity-provider-webauthn-did/security/advisories/GHSA-326j-4cc3-4rrg), [GHSA-7j39-c465-x35x](https://github.com/Le-Space/orbitdb-identity-provider-webauthn-did/security/advisories/GHSA-7j39-c465-x35x)); a relay on an older provider accepts what the app would refuse.
- **Announcing addresses of its own network.** Private and link-local addresses are filtered from what libp2p announces, not only from `/multiaddrs` ([#48](https://github.com/NiKrause/orbitdb-relay/pull/48)).

### What it does not defend against

- **Filling its disk.** Any peer may bring a database with a controller the relay knows, and a database with `write: ['*']` takes entries from everybody. The relay measures what it holds; it has no quota and deletes nothing yet (#11). Watch the disk, and consider a relay that keeps books for a known circle only, as deContact's does with `RELAY_OWNER_DIDS`.
- **Being used as an open gateway.** `/ipfs/<cid>` is unauthenticated and by default fetches from the public IPFS network what the relay has not pinned. Switch it off (`RELAY_IPFS_GATEWAY=off`), or embed the library with `pinningHttp.fallbackMode: 'pinned-only'`, unless you mean to offer that.
- **Being used as free transport.** The circuit relay carries any two peers, up to 10 GiB and 20 minutes per circuit by default. Lower the limits if the bill is yours.
- **Cooperating peers keeping out large heads.** Peers that each hold a little less than another peer can keep that peer's heads out, such as a card with a large photo, for as long as they keep sending. OrbitDB does not retry a refused heads exchange, so those heads stay out until the next exchange or a later change. It takes many connections: about 64 MiB divided by what each holds, hundreds for heads of a few hundred KB, tens for heads of 1 MB or more. A head is never kept out for a peer that holds less than its sender.
- **Many addresses.** The per-client limits count by IP. Somebody with many addresses is not one client.
- **Holding what you would rather not hold.** The relay cannot read sealed entries and does not inspect plain ones. What users bring is on your disk.
- **A stolen disk.** The relay's private key and everything it replicated lie unencrypted under `DATASTORE_PATH`. Whoever has the key is the relay: same peer ID, same registration.
- **A controller you registered.** `RELAY_ACCESS_CONTROLLERS` loads code that runs inside the relay and decides what it accepts. Register only what you trust, in the app's version.
- **Version drift.** A relay with another `@orbitdb/core`, access controller or identity provider than the app either refuses valid entries or accepts invalid ones. Update relay and app together.

### What it tells third parties

- **Aleph**: its addresses, when it registers so that apps find it.
- **`libp2p.direct` and Let's Encrypt**: its public IP and peer ID, for the AutoTLS certificate. That certificate is public in the transparency logs.
- **The public IPFS network**: its presence, through the bootstrap peers and the DHT unless both are off, and the CIDs it looks for.

## What an operator can do

- Keep `METRICS_HOST` on loopback, and set `RELAY_OPERATOR_TOKEN` before a proxy publishes an operator route.
- Set `METRICS_CORS_ORIGIN` to the apps' origins instead of `*`.
- Switch off the routes the apps do not use.
- Keep `DATASTORE_PATH` on an encrypted volume, and back up the key apart from the data.
- Leave the logging switches off unless you are looking for something, and say in your privacy policy what you keep.
- Run the released version, and update together with the apps that use it.

Weaknesses in the relay itself: security@le-space.de, not a public issue.
