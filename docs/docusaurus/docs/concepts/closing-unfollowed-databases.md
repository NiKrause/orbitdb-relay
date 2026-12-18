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

A value of digits only (`600000`) above zero switches a setting on; `0` or empty leaves it off.
Any other value (`10m`, `1e3`, `0.5`, `1,000`, `600_000`, `-5`) is not taken: the relay says so on
stderr at startup, naming the variable, and the setting stays off. An embedder that passes the
`heldOpen` option (`{ quietMs, max, sweepMs }`) gets a `TypeError` for a field that is not a whole
number (`sweepMs` must be above `0`).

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
- A database counts as used when the relay holds it open, when an entry or a message on its topic
  arrives, when a sync or a heads exchange works on it, and when any peer subscribes to it. The
  quiet time is measured from the later of the last use and the last time it was followed.

### When the relay cannot tell what a peer follows

The relay knows a peer's subscriptions from what the peer's gossipsub tells its gossipsub. An app
that (re)connects sends all its subscriptions in one message, and gossipsub does not read a message
over its bounds: more than 5,000 subscriptions by default, fewer when
`RELAY_PUBSUB_MAX_SUBSCRIPTIONS` is set lower. Such a message is dropped whole, and the app,
still subscribed, does not send its subscriptions again.

The relay notices those messages. While a connected peer whose subscriptions it could not read is
connected, **every database counts as followed and nothing is closed**: what that peer follows is
not known, and "not known" is never taken for "not followed". Once the peer has disconnected,
closing resumes. `GET /pinning/stats` counts such peers (`peersWithUnreadableSubscriptions`), and
the sync log says once a minute that nothing is closed for that reason.

The relay does not open closed databases for such a peer: it cannot know which ones it follows.
That is what a restarted relay does as well. So keep `RELAY_PUBSUB_MAX_SUBSCRIPTIONS`, if you set
it, above the number of databases an app holds open.

The relay looks at its open databases every quarter of the quiet time, at least every 30 seconds
and at most every 250 ms, so a database is closed at most a quarter of the quiet time late. With
only a cap set it looks every 30 seconds, and one second after a sync or a reopen has taken it over
the cap.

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

- **A peer subscribes to its topic.** The relay opens the database from disk (and its
  access-controller database first, if that is an OrbitDB database) and holds it open again
  straight away; it had the entries when it closed it. The relay subscribes to the topic again,
  the app sees that and exchanges heads with the relay, and the relay publishes the database's
  heads. Up to eight such reopens run at a time, beside the sync queue. One that cannot be
  opened this way is left to a sync from the queue, as any other topic.
- **A peer dials its heads protocol.** The relay opens the database for that exchange and holds
  it open if it has entries.
- **A peer relay subscribes to its topic.** As for any database a relay holds on disk: it is
  opened and its heads are published, so the peer relay gets it. See
  [Peer relays](./peer-relays.md). If no app follows it, it is closed again after the quiet time.

A sync from the queue takes one of two slots and waits up to five seconds for an entry. A database
that comes back with nothing new sends none, so reopening through the sync queue cost about 2.5 s
per database: 1,000 databases coming back at once would have taken about 40 minutes to be held
open again. Hence the reopen beside the queue.

**After a restart** every database is closed, whether these settings are on or not, and the
relay opens a followed one the same way, beside the queue (#130). This applies to a database the
inventory records a sync of that was not empty, and whose manifest is in the local blockstore;
any other database is left to the sync queue. Before, 1,000 databases took about 40 minutes
after a restart, against 24 s to have 90 % of them open again while running; with the fix, 90 %
of 300 were open again 9.4 s after a restart, where they had taken 11 minutes
([Scaling](./scaling.md#coming-back)). The test is `mocha/reopen-after-restart.mjs`.

As a second way in, each look also reopens a closed database that has a follower but is not open,
for example because the subscription was missed or its reopen failed. One that does not open is
tried again after a second, then two, four and so on, up to five minutes, for as long as it is
followed.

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
- Stopping Sync drops the messages on the topic it had not started on yet (they wait behind a
  running heads exchange, which can take seconds). The relay keeps the messages of the last minute
  on the topic of each held-open database (at most 32 messages and 256 KiB) while closing is switched on, and applies
  them to the database after Sync is stopped and before it is closed. An entry the database
  already has is skipped; the access controller decides on a new one as always.
- Entries that arrived in the last moment get their media pinned and the replication proof
  recorded before the close.

An app that is connected while its database closes and opens again sees the relay leave and
rejoin the topic, and exchanges heads with it again. An entry the app published in between is in
the app's heads and arrives with that exchange.

## Access-controller databases

A database whose access controller is itself an OrbitDB database (`orbitdb`, `orbitdb-deferred`)
reads that database, and OrbitDB opens it once: every open database that reads it gets the same
instance, and closing any one of them closes it. So the access-controller database and every open
database that reads it are **one group**, closed together or not at all:

- The group is closed when none of its databases is followed, its most recently used database has
  been quiet for the quiet time, and nothing works on any of them. The readers are closed first;
  the access-controller database is closed once, with the last reader.
- It is not closed while one of its readers is open for a moment without being held open (a sync
  or an on-demand heads exchange has it), or while one of them is being opened. One follower of
  any of them keeps them all.
- For the cap the group counts as many databases as it has open.
- A database opened while its access-controller database is being closed waits for the close.
  OrbitDB opens the access-controller database by itself inside its own open, where the relay
  cannot make it wait, so the relay reads the database's manifest first and waits before it asks
  OrbitDB. A database whose manifest cannot be read waits for every close running, and no close
  begins until its open has finished.

OrbitDB's default gives each database an access-controller database of its own, which is a group of
two. Databases with an access controller that is not a database (`ipfs`, and controllers an app
brings, such as an address book's) are a group by themselves.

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
"heldOpen": {
  "open": 12,
  "closedNow": 340,
  "closedQuiet": 512,
  "closedCap": 0,
  "reopened": 172,
  "peersWithUnreadableSubscriptions": 0
}
```

- `open`: databases held open now.
- `closedNow`: databases closed for want of a follower and not opened since.
- `closedQuiet` / `closedCap`: closes since the relay started, by reason.
- `reopened`: databases opened again after such a close.
- `peersWithUnreadableSubscriptions`: connected peers whose subscriptions the relay could not read;
  nothing is closed while this is above `0`.

`GET /metrics` has `relay_held_open_databases` (read on the scrape),
`relay_held_open_closed_total{reason="quiet"|"cap"}` and `relay_held_open_reopened_total`. The two
counters appear with the first close and the first reopen.

The sync log (`ENABLE_SYNC_LOGS=1`) has one line for each close and each reopen.

## Choosing values

There is no recommended value yet. The load test below measures synthetic books; an app's own
load test measures its own. To start with:

- A quiet time well above the time an app takes to reconnect after a short interruption, so a
  database is not closed and opened again for a page reload. Ten minutes (`600000`) is a careful
  first value.
- A cap only as a second line: it closes databases regardless of how recently they were used, as
  long as nobody follows them.

## What was tested

`mocha/unfollowed-databases.mjs` (the choice and the close, without a network; every guard of
the close has a test that fails without it) and `mocha/unfollowed-databases-relay.mjs` (real
relay processes and clients):

- The three steps above, with 150 other databases on the relay that are closed at the same time
  and stay closed when Bob comes back. Bob wrote into his book while offline and writes nothing
  more when he is back: his entry reaches the relay by the heads exchange alone.
- An app that arrives while its database is being closed, at several moments of the close, with
  and without writing on arrival: the app gets the entries the relay holds, and the relay gets
  the entries the app wrote meanwhile.
- An app whose subscriptions the relay cannot read after it reconnects (the bound lowered to 5):
  its databases stay open, and what it writes then reaches the relay.
- Two databases that read one access-controller database: closed together, opened again together.
- Two connected relays that hold the same database both close it; an app that then comes to one
  of them gets an entry only the other one has.

### Load test

`bench/held-open-load.mjs` runs the relay as shipped (`dist/cli.js`) with
`RELAY_HELD_OPEN_QUIET_MS=5000` and synthetic apps (`bench/lib/app.mjs`) on one machine: 1,000
books from 40 apps with 25 books each, plus Alice. Measured on 16 December 2026, Node 22:

| Step | Result |
| --- | --- |
| All 1,000 books open, every app connected, twice the quiet time | none closed; 8,082 open files, resident memory 451 MB |
| Bob offline, Alice writes into Bob's book | on the relay at once |
| Every app offline | all 1,000 books closed 11 s after the last app left; 43 open files, resident memory 463 MB |
| Bob, who wrote into his book while offline, comes back and writes nothing more | Bob has Alice's change after 0.31 s, the relay has Bob's entry after 0.31 s, his 25 books are open again after 0.33 s |
| All 40 apps come back at once | all 1,000 books open again after 19 s |
| Three rounds per app: leave, write into each book while offline, come back after 0.6 to 1.4 times the quiet time, maybe write while connected | 4,175 entries written, 111 closes and 111 reopens meanwhile; every entry on the relay 16 s after the last round, none missing |

Before a closed database was reopened beside the sync queue, the step where all apps come back
went at about 0.4 books a second (each reopen waited about 5 s in one of two sync slots for an
entry that never came); 1,000 books would have taken about 40 minutes.

Six rounds of closing and reopening the same 100 books (a relay test process, heap read after a
collection): heap 56 to 58 MB with them closed, 60 to 61 MB with them open, 43 and 847 open files;
nothing grows from round to round.

What goes down with the books that are closed:

- **Open files**, by about eight for each database: 8,082 to 43 for 1,000.
- **The list of subscriptions** the relay names to every peer that connects: to none for a closed
  database.
- **Heap**, a little: about 40 kB for each database after a collection (61 MB to 57 MB for 151).
- **Resident memory does not reliably go down.** In the load test it rose a little after the
  close (451 MB to 463 MB). In the relay tests with 151 databases it fell from about 211 MB to
  175 MB in some runs and not at all in others. The process does not hand freed memory back to
  the system on its own schedule; what is freed is used again before the process grows.

deContact's own load test (#234) measured about 1 MB of memory for each open book with its app's
books; that was not repeated here. The books here hold a few small entries each.
