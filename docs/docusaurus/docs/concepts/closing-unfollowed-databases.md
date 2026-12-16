---
id: closing-unfollowed-databases
title: Closing databases nobody follows
description: How a relay closes a database that no connected app follows, what stays on its disk, and how the database is opened again.
---

# Closing databases nobody follows

A relay holds a database open once it has entries for it. Open means: OrbitDB replicates it, the
relay is subscribed to its pubsub topic, and it answers the database's heads protocol. Each open
database costs memory, open files and one subscription, and the relay names all its subscriptions
to every peer that connects.

Without the settings below a relay never closes such a database. A relay that has been running
for a while holds open every database it ever received an entry for, whether or not anybody
connected still uses it.

With the settings, the relay closes a database that **nobody connected follows**.

> Closed is not deleted. The entries, the inventory record and the media pins stay on the relay's
> disk. The database is opened again when a connected app follows it. This is the state every
> database is in after the relay has restarted.

Both settings are off until set. With neither set, the relay behaves as before and no timer runs.

| Variable | Default | What it does |
| --- | --- | --- |
| `RELAY_HELD_OPEN_QUIET_MS` | *(unset: off)* | Close a held-open database once nobody connected has followed it, and it has not been used, for this many milliseconds. |
| `RELAY_HELD_OPEN_MAX` | *(unset: off)* | Hold at most this many databases open. Above it, the least recently used database that may be closed is closed first. |

A whole number above zero switches a setting on. Anything else (`0`, empty, not a number) leaves it
off.

## What "follows" means

A database is followed while a **connected peer that is not another relay is subscribed to its
topic**. An app subscribes to a database's topic when it opens the database, and the subscription
ends when the app closes the database or disconnects.

- A database that is followed is never closed, neither by the quiet time nor by the cap. The cap
  can therefore be exceeded: if more databases are followed than `RELAY_HELD_OPEN_MAX` allows,
  they all stay open.
- The subscription of another relay ([peer relay](./peer-relays.md)) does not count. Two connected
  relays that hold the same database open would otherwise keep each other from ever closing it.
  A peer counts as an app until it is known to be a relay.
- A database counts as used when the relay holds it open, when an entry arrives, when a sync or a
  heads exchange works on it, and when any peer subscribes to it. The quiet time is measured from
  the later of the last use and the last time it was followed.

The relay looks at its open databases every quarter of the quiet time, at least every 30 seconds
and at most every 250 ms, so a database is closed at most a quarter of the quiet time late. With
only a cap set it looks every 30 seconds, and one second after a sync has taken it over the cap.

## The path that keeps working

In the terms of an address-book app, where an address book is one database and its topic is the
database address:

1. Alice changes her card. Her app writes it into Bob's book, so her app follows Bob's book. While
   she is connected, the relay holds the book open and gets the entry.
2. Alice and Bob are both offline. Nobody connected follows Bob's book, so the relay closes it
   after the quiet time. The entry is on its disk.
3. Bob comes back. His app follows its own book. The relay opens the book again and gives him the
   entry.

While both are connected the book stays open and a change passes through as before.

## How a database is opened again

By the paths a restarted relay uses:

- **A peer subscribes to its topic.** The relay queues a sync for the topic, which opens the
  database from disk. The relay subscribes to the topic again, the app sees that and exchanges
  heads with the relay, and the relay publishes the database's heads once the sync is done. A
  database that holds entries is then held open again.
- **A peer dials its heads protocol.** The relay opens the database for that exchange and holds
  it open if it has entries.
- **A peer relay subscribes to its topic.** As for any database a relay holds on disk: it is
  opened and its heads are published, so the peer relay gets it. See
  [Peer relays](./peer-relays.md). If no app follows it, it is closed again after the quiet time.

A sync from the queue takes one of two slots and at least five seconds when no entry arrives
during it. The app has its entries earlier than that, as soon as the relay has opened the database
and exchanged heads; the slot matters when many apps come back at the same time.

As a second way in, each look also queues a sync for a closed database that has a follower but is
not open, for example because its topic was held back after a failed sync.

## What is not dropped at a close

- A database is not closed while a heads exchange for it is running or an entry is being joined,
  while a sync, an on-demand heads exchange or a `POST /pinning/has-entry` scan works on it, or in
  the 300 ms after its last use.
- The relay asks again who follows the database right before the close. From that moment the
  database no longer counts as held open, so a peer that subscribes now gets a sync queued, and
  that sync waits until the close has finished before it opens the database again.
- OrbitDB's Sync is stopped first, so no new heads exchange reaches the instance that is being
  closed. Exchanges it had already taken are finished and their entries stored. A heads exchange
  dialled from then on is answered by the instance that is opened next.
- Entries that arrived in the last moment get their media pinned and the replication proof
  recorded before the close.

An app that is connected while its database closes and opens again sees the relay leave and
rejoin the topic, and exchanges heads with it again. An entry the app published in between is in
the app's heads and arrives with that exchange.

## Access-controller databases

A database whose access controller is itself an OrbitDB database (`orbitdb`, `orbitdb-deferred`) is
held open together with that database, and OrbitDB closes both together.

- The access-controller database is never closed by itself while an open database reads it.
- A database is not closed while its access-controller database is also read by another open
  database, or while a sync of another database works on it.
- One follower of either keeps both.

Databases with an access controller that is not a database (`ipfs`, and controllers an app brings,
such as an address book's) have no such partner.

## What changes for a client

- `POST /pinning/has-entry` reads a closed database's entry from the relay's disk without opening
  the database: `source: "blockstore (database closed)"`, `hasEntry` true when the entry is on
  disk and belongs to that database, false when it is not. That says "the relay holds this
  entry"; for an open database the answer still comes from the database's current state. A
  database the relay does not hold on disk answers `hasEntry: null`, `database-not-open`, as
  before.
- The relay is not subscribed to the topic of a closed database. A message published to that topic
  by a peer that is not connected to the relay's mesh for it does not reach the relay; the entry
  arrives with the heads exchange once the database is open again.
- Nothing else. `POST /pinning/sync` opens a closed database like any other.

## Seeing it work

`GET /pinning/stats` has `heldOpen`:

```json
"heldOpen": { "open": 12, "closedNow": 340, "closedQuiet": 512, "closedCap": 0, "reopened": 172 }
```

- `open`: databases held open now.
- `closedNow`: databases closed for want of a follower and not opened since.
- `closedQuiet` / `closedCap`: closes since the relay started, by reason.
- `reopened`: databases opened again after such a close.

`GET /metrics` has `relay_held_open_databases` (read on the scrape),
`relay_held_open_closed_total{reason="quiet"|"cap"}` and `relay_held_open_reopened_total`. The two
counters appear with the first close and the first reopen.

The sync log (`ENABLE_SYNC_LOGS=1`) has one line for each close and each reopen.

## Choosing values

There is no recommended value yet. The cost of an open database and the time a reopen takes under
load are measured by the app's load test, not here. To start with:

- A quiet time well above the time an app takes to reconnect after a short interruption, so a
  database is not closed and opened again for a page reload. Ten minutes (`600000`) is a careful
  first value.
- A cap only as a second line: it closes databases regardless of how recently they were used, as
  long as nobody follows them.

## What was tested

`mocha/unfollowed-databases.mjs` (the choice and the close, without a network) and
`mocha/unfollowed-databases-relay.mjs` (real relay processes and clients):

- The three steps above, with 150 other databases on the relay that are closed at the same time
  and stay closed when Bob comes back.
- An app that arrives while its database is being closed, at several moments of the close: the app
  gets the entries the relay holds, and the relay gets the entries the app wrote meanwhile.
- With the databases closed the relay process has fewer open files and a smaller heap, and names
  no subscription for them to a peer that connects. Measured in that test, for 151 databases:
  1,258 open files while they were open and 43 after the close (8 for each database), heap after
  a collection 61 MB and 56 MB, resident memory 216 MB and 180 MB. The process does not hand all
  freed memory back to the system, so the resident figure understates what is free again.
- Two connected relays that hold the same database both close it; an app that then comes to one
  of them gets an entry only the other one has.

A mocha run carries a few hundred databases. For the load test with 1,000 and more:

- time from an app's subscription to its entries when many apps come back at once and all their
  databases are closed (two sync slots);
- memory, open files and connection time with all databases open, and after the quiet time;
- many databases with a quiet time shorter than the apps' reconnect interval, so closes and
  reopens overlap all the time, checking that every entry written is on the relay at the end.
