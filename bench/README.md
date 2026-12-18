# Relay benchmark

The measured part of the benchmark in [#117](https://github.com/NiKrause/orbitdb-relay/issues/117): synthetic apps against the real relay (`dist/cli.js`), with every sample written to JSONL. It is a work in progress. The Aleph stage (relays at 1, 2 and 4 compute units) comes after the local one.

Build first: `pnpm run build`.

## Files

| File | What it does |
|---|---|
| `lib/app.mjs` | A synthetic app: libp2p (WebSockets, Noise, Yamux, gossipsub, pubsub discovery every 5 s), Helia, OrbitDB. |
| `lib/collector.mjs` | Samples the relay: `/proc/<pid>` (RSS, CPU, file descriptors), `/health` and `/pinning/stats`. |
| `generator.mjs` | Many synthetic apps in one process, driven over IPC. |
| `run-local.mjs` | Starts the relay pinned to `--cores` CPUs with `taskset`, starts the generators on the others, and runs a scenario. |
| `model.mjs` | The scale model: relays, compute units and credits for a number of people, from coefficients that each say where they come from. `node bench/model.mjs --help`; `--from-results <jsonl>` fits the per-app cost to a `connections` run. |
| `repro-concurrent-arrivals.mjs` | Apps that open their books at the same moment (see below). |
| `held-open-load.mjs` | 1,000 books with `RELAY_HELD_OPEN_QUIET_MS` set: closed when nobody follows them, opened again, nothing lost (see below). |
| `results/` | JSONL output: one `run` line, `sample` lines every 2 s, one `step` line per step. Not committed. |

## Running it

```sh
node bench/run-local.mjs --scenario connections --cores 1 --steps 25,50,100,200 --hold 60
node bench/run-local.mjs --scenario books --cores 1 --steps 100,500,1000 --entries 20
node bench/run-local.mjs --scenario books --cores 1 --steps 100,300,1000 --entries 41 --entry-bytes 1500 --quiet-ms 30000
```

`--quiet-ms` turns on closing databases nobody connected follows (`RELAY_HELD_OPEN_QUIET_MS`). The books scenario then has followers come back for every book, all at once and `--follow-per-app` (25) books to an app, first while the books are closed and again after a restart, and measures how long until the relay holds them all open. Without `--quiet-ms` only the return after the restart is measured.

The relay runs with the limits per client IP raised, because every synthetic app comes from 127.0.0.1. The limits for all clients together, `RELAY_MAX_CONNECTIONS` (1024) included, stay as they are. A relay on Aleph that synthetic apps load from a few generator hosts needs the same.

## Two app stacks

`--app-stack decontact` (the default) is deContact's Helia: bitswap and nothing else (`src/lib/network/p2p-operations.js` there). `--app-stack harness` adds `withHTTP`, as the clients of this repository's tests do. Locally the gateways and the delegated router of `withHTTP` cannot be reached and fail at once. On Aleph they could be reached, so a run there uses `decontact`.

## Apps that arrive at the same moment

`repro-concurrent-arrivals.mjs` starts the relay and N apps. Each app dials the relay, opens a book and writes one entry. The script then reports every second, for 30 s:

- how many books the relay has synced;
- how many book topics the relay has subscribed to;
- the relay's sync queue.

At the end the writers go offline, and fresh apps read each book through the relay alone.

```sh
node bench/repro-concurrent-arrivals.mjs 10 parallel decontact
node bench/repro-concurrent-arrivals.mjs 10 sequential decontact
```

A book counts as synced once the relay holds its entry (`/pinning/databases?address=` names an entry count or a last record), not as soon as it has opened the book.

### What was found (2026-12-15, Node 22)

The first runs of this script ([#118](https://github.com/NiKrause/orbitdb-relay/issues/118)) showed 0 of 10 books synced when 10 apps arrived at once, with 0.11.2, 0.11.6 and stage 1 alike. That was the bench, not the relay:

- **The synthetic apps answered bitswap slowly.** This repository locked `@helia/bitswap` 4.0.6. Its ledger read each block a peer wanted through Helia's networked blockstore, so a want for a block the app lacked became the app's own want, and the blocks it did have waited behind it until that want gave up. The relay asks every connected app for every manifest it looks for, so it got none. Bitswap 4.0.9 fixed it (it asks `has` first). The relay had worked around it since #66 (`withRelayBitswap` in `src/services/orbitdb-replication-service.ts`); the apps had not. The relay and the apps now run 4.0.20, as deContact does.
- **The script counted a book as synced too early.** It counted the relay's record, which exists as soon as the relay has opened the book. With the writers offline a moment later, a book whose entry was still on its way was lost.

10 apps at once, with bitswap 4.0.20, 6 runs: in 3 all 10 books were synced within 3 s; in 3 one or two books were still missing after 30 s, and unreadable with the writers offline. 10 apps one after another: all synced within 2 s.

Two races were left. deContact patches both in its own install (`patches/` there); the relay now fixes them in its own code (CHANGES.md, "Many apps arriving at once"):

- `@helia/bitswap` (still in 4.0.22): a want listens for its block only after it was sent. A block that comes back meanwhile is dropped, and the want waits until its timeout. The relay's want list listens first (`src/services/bitswap-want-race.ts`).
- `@orbitdb/core` 4.0.4: OrbitDB starts a heads exchange only on a `subscription-change`. The relay subscribes to a book's topic before it opens the book, so a writer that dialled the exchange in between was refused and never sent its head again. Once the relay has opened a book, OrbitDB now exchanges with the peers already subscribed (`withSubscriberExchange` in `src/services/orbitdb-replication-service.ts`), as deContact's patch does on every open ([orbitdb/orbitdb#1255](https://github.com/orbitdb/orbitdb/issues/1255)).

10 apps at once, with both fixes, 44 runs: in 43 all 10 books were synced within 3 s and readable with the writers offline. In one, two books were still missing after 30 s; the relay's sync queue was held for that long by two syncs, and the cause is not known yet.

## Closing books nobody follows, with 1,000 books

`held-open-load.mjs` starts the relay with `RELAY_HELD_OPEN_QUIET_MS` (default 5000) and 40 apps with 25 books each, in this process. It holds every book open while the apps are connected, has Alice write into Bob's book while Bob is offline, takes every app offline until all books are closed, brings Bob back (he wrote while offline and writes nothing more), brings all apps back at once, and then runs rounds in which each app leaves, writes into its books, and comes back around the quiet time, so that books are being closed as apps arrive. At the end every entry written is asked of the relay with `POST /pinning/has-entry`.

```sh
node bench/held-open-load.mjs --books 1000 --per-app 25 --quiet-ms 5000 --rounds 3 --out results/held-open.json
```

Results and what they show: `docs/docusaurus/docs/concepts/closing-unfollowed-databases.md`, "Load test".

