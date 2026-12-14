---
id: peer-relays
title: Peer relays
description: How a relay finds other relays, stays connected to a few of them, and what it gives to and takes from them.
---

# Peer relays

A relay can stay connected to a few other relays. An app that reaches one relay then gets a
database that only another relay holds.

There are two halves, and they are switched differently:

- **Dialling other relays is off unless you set it.** A relay with neither `RELAY_PEERS` nor
  `RELAY_PEER_DISCOVERY` dials no other relay.
- **Recognising other relays is on by default.** Every relay of this version announces that it is
  a relay, and does not take a database because a peer that announces the same is subscribed to it
  (see below). This also holds between two relays that meet without either dialling the other on
  purpose, for example over a shared discovery topic. Two relays that were run as copies of each
  other therefore stop copying after the upgrade; `RELAY_PEER_PROTOCOL=off` on both restores the
  earlier behaviour.

The short version:

> A relay fetches a database from another relay when an app that reaches it asks for that database,
> and it gives another relay a database it holds. It does not take a database because another relay
> has it.

OrbitDB does the exchange, as between any two peers: heads over `/orbitdb/heads/<address>`, blocks
over bitswap. Every entry is checked by the database's access controller as before, also when it
comes from a peer relay.

## Where peer relays come from

| Source | Variable | Which addresses are dialled |
| --- | --- | --- |
| Relays you name | `RELAY_PEERS` | every one, whatever its address |
| The list of announced relays on Aleph | `RELAY_PEER_DISCOVERY=aleph` | public IP addresses only |

`RELAY_PEERS` is a comma-separated list of multiaddrs, each ending in `/p2p/<peer id>`. These
relays are always dialled and are not counted against `RELAY_PEER_MAX`.

The Aleph list is read with `@le-space/aleph-bootstrap`, the package the apps use, and scoped by
`RELAY_PEER_ALEPH_PROFILE` (default `orbitdb-relay`) and, if set, `RELAY_PEER_ALEPH_REGISTRATION_ID`.
It is read at start and again every `RELAY_PEER_REFRESH_MS` (default 15 minutes). A read may take
30 seconds; when it fails or takes longer, the last list is kept. The relay reads the first 5
pages of the channel (50 posts each, all profiles counted) and keeps at most 256 relays and 8
addresses of each. A relay further down the channel is not seen.

**The list is open: anybody can add an entry.** The relay therefore treats every listed relay as
unknown:

- It dials at most `RELAY_PEER_MAX` of them (default 8), chosen at random.
- It dials public IP addresses only, in one of these forms: `/ip4|ip6/<address>/tcp/<port>`,
  `…/tcp/<port>/ws`, `…/udp/<port>/quic-v1`, `…/udp/<port>/webrtc-direct/certhash/<hash>`, each
  followed by `/p2p/<peer id>`. Host names (`/dns…`, `/dnsaddr`, `/tls/sni/<name>`), circuit
  addresses, and loopback, private, link-local, shared and multicast addresses are not dialled.
  With an IP address the address dialled is the address that was checked, and no name is looked
  up for a list entry. A relay that is reachable by host name only can be named in `RELAY_PEERS`.
- An address has to name the peer its entry is for, and the peer that answers has to be that peer.
- It never dials itself.
- An entry decides nothing about a peer that is connected already. Such a peer keeps its
  connection whatever the list says. It takes a place if it is a relay, and is otherwise left as
  it is.
- A listed peer counts as a peer relay only once a dial to it has completed and it answered.

**What the list holds today.** A relay deployed behind a TLS proxy announces TLS WebSocket
addresses only (`/dns4/<name>/tcp/443/tls/ws`, `/dns6/…`, `/ip4/<ip>/tcp/<port>/tls/sni/<name>/ws`),
which is what browsers dial. All of these are dialled by name, so this relay dials none of them. On
14 December 2026 the list held two current relays of the profile `orbitdb-relay`, and none had an
address this relay dials: with `RELAY_PEER_DISCOVERY=aleph` alone a relay reads the list and
connects to nobody (`candidates: 0` in `/pinning/stats`). The list becomes useful once relays also
announce an address a server can dial by IP, for example `/ip4/<ip>/tcp/<port>`. Until then, name
the relays in `RELAY_PEERS`.

One read of the list can lead to at most 256 relays × 8 addresses being tried over time, never
more than `RELAY_PEER_MAX` relays at once, and each relay that did not answer waits out its backoff
before it is tried again.

`RELAY_PEER_MAX` bounds how many connections the list can cause. It does not make the choice
representative: the candidates are the relays in the newest posts of an open channel, and a relay
that answers keeps its place for as long as it stays connected, also after it has left the list.
Places are not rotated.

## Which relays keep their place

A listed relay keeps its place when it **answers**:

1. the connection opens,
2. identify completes within 10 seconds,
3. the peer speaks gossipsub (`/meshsub/…`) — the exchange between relays is driven by pubsub
   subscriptions, so a peer without it cannot serve a database,
4. the peer is a relay: it announces `/orbitdb-relay/peer/1.0.0` (see below) or the circuit relay
   hop protocol, which orbitdb-relay versions older than this feature announce too.

A listed relay that does not answer loses its place to another candidate and is not dialled again
before a backoff has passed: 1 minute after the first failure, doubling with each further one, up
to 1 hour. The connection the relay opened for the attempt is closed. A relay you named keeps its
place and is tried again with the same backoff.

A peer relay whose connection drops is dialled again after a second. If that fails, a listed relay
is replaced as above. A connection that lasted less than a minute does not count as a good one:
from the second such loss on, the relay waits out the backoff before it dials again.

Kept peer relays carry the peer store tag `orbitdb-relay-peer` (value 100). When the relay is over
`RELAY_MAX_CONNECTIONS`, libp2p closes connections with the lowest tag values first, so peer relays
go last; one that is closed all the same is dialled again.

## What a relay tells a peer relay, and what it takes from it

A relay of this version announces the protocol `/orbitdb-relay/peer/1.0.0` in identify. Nothing is
spoken on it; it says "I am a relay". A relay treats a peer as a peer relay when

- the peer announces that protocol, whoever dialled whom, or
- you named it in `RELAY_PEERS`, or
- the relay dialled it from the list and it answered.

A peer's subscriptions can reach the relay before identify has told it what the peer announces.
The relay then waits for identify, for every peer, up to 10 seconds. A peer whose identify has not
completed by then is treated as an app.

A peer that says it is a relay gets less from this relay, not more: the databases it is subscribed
to are not taken. That is why the announcement needs no proof. A peer that does not say so is
treated like any other peer, as before.

What a peer relay learns from this relay is what any connected peer learns: the pubsub topics of
the databases this relay holds open (one topic per database, the topic is the database address).
The relay does not announce its `/orbitdb/heads/…` protocols to anybody.

What happens when a peer relay is subscribed to a database:

| This relay … | Then |
| --- | --- |
| holds it open | nothing to do: OrbitDB exchanges by itself |
| holds it on disk, not open (after a restart) | opens it and publishes its heads to the topic, so that the peer gets it |
| does not hold it | leaves it alone: no manifest is fetched, no sync is queued |

"Holds on disk" is decided without asking the network: the storage inventory has a record of the
database, or its manifest is in the local blockstore.

A database the relay does not hold is fetched from a peer relay once an app that reaches this relay
subscribes to it. That is the ordinary path for any database an app brings; the peer relay is then
one more peer that has it.

The heads are published after opening because the peer subscribed before the database was open
here: OrbitDB starts a heads exchange when it sees a new subscription, and there is none to see.

Set `RELAY_PEER_PROTOCOL=off` to neither announce the protocol nor recognise peers by it. Relays
this relay dialled itself are still treated as peer relays.

## What it says about itself

`GET /pinning/stats` (an operator route) carries counts, no addresses and no peer ids:

```json
"peerRelays": {
  "connected": 3,
  "named": 1,
  "max": 8,
  "candidates": 12,
  "backedOff": 2,
  "recognised": 4,
  "listReadAt": "2026-12-13T10:00:00.000Z"
}
```

| Field | Meaning |
| --- | --- |
| `connected` | peer relays this relay dialled and holds a place for, connected now |
| `named` | relays from `RELAY_PEERS` |
| `max` | places for relays from the list |
| `candidates` | relays on the list as last read |
| `backedOff` | candidates waiting out a backoff |
| `recognised` | connected peers that announce the peer protocol, whoever dialled |
| `listReadAt` | when the list was last asked for, `null` before the first time |

The log `le-space:relay:peer-relays` (shown with `DEBUG=le-space:relay:*`) has a line for each list read, each relay connected, each one that did
not answer, and each one lost.

## Limits

- **Relays older than this feature** do not announce the peer protocol and apply no such rule. One
  that this relay dials is treated as a peer relay here, but it still takes the databases this
  relay is subscribed to, as it takes them from any peer.
- **`RELAY_REQUIRE_ORBITDB_HEADS_PROTOCOL`** disconnects inbound peers that announce no
  `/orbitdb/heads/*` protocol. A relay announces none, so a relay with this switch on cannot be
  dialled by a peer relay.
- **The app has to have opened the database before.** A relay learns that an app wants a database
  from the app's subscription to its topic, and an app subscribes once it has opened the database,
  for which it needs the manifest. An app that has only the address of a database, and reaches a
  relay that does not hold it, does not get it: the relay does not fetch a block because a peer
  wants it. A contact's app, which had the database on an earlier visit, gets the changes.
- **A database nobody opens is not found.** A peer relay learns of a database from the topic this
  relay is subscribed to, and a relay subscribes to the databases it holds open. After a restart a
  database is on disk and not open until an app or a peer relay subscribes to it.
- **A relay serves what it holds, not what its peer relays hold.** An app that asks relay A for a
  database gets it when A or one of the relays A is connected to holds it; A does not ask further.
- **How many databases one peer can announce** is bounded by gossipsub, see below.
- **Two relays in one process** are not supported: OrbitDB keeps its identity keystore in
  `./orbitdb/identities` of the working directory.

## Pubsub bounds

A peer tells the relay which topics it is subscribed to, one topic per database. gossipsub bounds
this in two places; both can be set, and both stay at gossipsub's own default when unset.

| Variable | gossipsub option | Default | In databases |
| --- | --- | --- | --- |
| `RELAY_PUBSUB_MAX_SUBSCRIPTIONS` | `decodeRpcLimits.maxSubscriptions` | 5,000 | a message that names more than 5,000 subscriptions is not read at all |
| `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` | `maxTopicBytesPerPeer` (gossipsub 17 and later) | 1 MiB | the first 968 databases of a peer are kept, later ones are dropped without a message |

Each subscription is charged the length of its topic plus 1,024 bytes. An OrbitDB topic is 59
characters, so one database costs 1,083 bytes and 1 MiB holds 968 of them.

What raising them costs:

- `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` is memory the relay may spend **for each connected peer**.
  To let a peer relay announce 10,000 databases, set it to about 11 MB (10,000 × 1,083). Every
  connected peer may then use that much, an app as well as a relay: with the default
  `RELAY_MAX_CONNECTIONS` of 1,024 the upper bound goes from 1 GiB to about 11 GiB.
- `RELAY_PUBSUB_MAX_SUBSCRIPTIONS` is how much one message may make the relay decode and handle
  at once. A relay that sends all its subscriptions to a new peer in one message needs it at least
  as high as the number of databases it holds open.

This package installs gossipsub 16, which has `decodeRpcLimits.maxSubscriptions` and no per-peer
topic bound: every topic a peer subscribes to is kept, and `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER`
has no effect. The relay says so at start when the variable is set.
