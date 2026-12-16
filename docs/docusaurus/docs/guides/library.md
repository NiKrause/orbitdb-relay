---
id: library
title: Using as a library
description: Import startRelay or mount orbitdbReplicationService and the pinning HTTP handler in your own code.
---

# Using as a library

`orbitdb-relay` is published to npm and can be used as a library, not just a CLI. There are two
ways to consume it:

- **`startRelay()`** — the full relay runtime (this is what the CLI runs).
- **`orbitdbReplicationService()`** — mount the OrbitDB replication + Helia pinning logic inside an
  existing libp2p node.

```bash
npm install orbitdb-relay
```

## `startRelay()`

`startRelay()` is the compatibility wrapper used by the CLI and the existing tests. It builds the
whole runtime (libp2p, Helia, OrbitDB, event handlers, and the HTTP server) and returns a handle
with a `stop()` method and the relay's `libp2p`, `ipfs` (Helia) and `orbitdb`:

```ts
import { startRelay } from 'orbitdb-relay'

const relay = await startRelay({ testMode: false })
// the relay is started: add a protocol of your own, for example
await relay.libp2p.handle('/my-app/1.0.0', (stream, connection) => { /* … */ })
// … later …
await relay.stop() // relay.ipfs and relay.orbitdb are null from here on
```

`startRelay()` also listens for `unhandledRejection` on the process until `stop()`: a promise
rejection nobody handled is counted and logged, and the relay keeps running. That covers your own
code in the same process too. Pass `unhandledRejections: 'exit'` (or set
`RELAY_UNHANDLED_REJECTIONS=exit`) to keep Node's default.

It reads the same [environment variables](../reference/environment-variables.md) as the CLI.

`startRelay({ peerRelays: { named, discover, max, … } })` sets the [peer relays](../concepts/peer-relays.md)
in code; each field given replaces what `RELAY_PEERS` and `RELAY_PEER_*` set.

## Reusable building blocks

The package also exports building blocks for embedded consumers:

- `orbitdbReplicationService()` — the OrbitDB replication + Helia pinning libp2p service.
- `peerRelayService()` — other relays to stay connected to, and how a relay is told from an app
  (see [Peer relays](../concepts/peer-relays.md)). `startRelay()` mounts it as `peerRelays`.
- `connectivityDebugProtocolsService()` — opt-in test/debug echo + bulk protocols
  (`/connectivity-echo/1.0.0`, `/connectivity-bulk/1.0.0`).
- `createPinningHttpRequestHandler()` and `PinningHttpServer` — serve `/health`, `/multiaddrs`,
  `/pinning/*`, and `/ipfs/*` from your own HTTP server.

## Mount the replication service

`orbitdbReplicationService()` plugs the OrbitDB replication and Helia pinning logic directly into
any libp2p node that provides a `pubsub` service:

```ts
import { createLibp2p } from 'libp2p'
import { LevelDatastore } from 'datastore-level'
import { LevelBlockstore } from 'blockstore-level'
import { gossipsub } from '@chainsafe/libp2p-gossipsub'
import { identify, identifyPush } from '@libp2p/identify'
import { orbitdbReplicationService, withoutOrbitdbHeadsAnnouncements } from 'orbitdb-relay'

const datastore = new LevelDatastore('./tmp/ipfs/data')
const blockstore = new LevelBlockstore('./tmp/ipfs/blocks')

await datastore.open()
await blockstore.open()

const libp2p = await createLibp2p({
  datastore,
  services: {
    identify: withoutOrbitdbHeadsAnnouncements(identify()),
    identifyPush: withoutOrbitdbHeadsAnnouncements(identifyPush()),
    pubsub: gossipsub(),
    orbitdbReplication: orbitdbReplicationService({
      datastore,
      blockstore,
      orbitdbDirectory: './tmp/orbitdb'
    })
  }
})

await libp2p.services.orbitdbReplication.syncAllOrbitDBRecords('/orbitdb/...')
```

Ownership rules:

- `orbitdbReplicationService()` expects **caller-owned** `datastore` and `blockstore`.
- Stopping the libp2p node stops the replication service, OrbitDB, and its Helia instance.
- The caller still closes `datastore` and `blockstore` **after** `libp2p.stop()`.
- Wrap `identify()` and `identifyPush()` with `withoutOrbitdbHeadsAnnouncements()`. OrbitDB
  registers one `/orbitdb/heads/<address>` protocol per database, and the replication service
  answers one for every database it knows. Announced, they grow identify past the clients' 8 KiB
  limit after about 100 databases, push the whole list to every peer each time a database opens
  or closes, and tell every peer which databases the node holds. The node still answers them;
  OrbitDB dials them directly and never reads identify.

For the complete mount walkthrough (transports, requirements, lifecycle, troubleshooting), see
[libp2p integration](./libp2p-integration.md).

## Peer directory note

Since `0.9.7`, subscription changes retain an in-memory database-topic-to-peer hint.
`POST /pinning/sync` may reconnect those known subscribers after opening the database so OrbitDB's
native heads protocol can recover a newer writer head. No application records travel through this
directory — see [Peer recovery](../concepts/peer-recovery.md).
