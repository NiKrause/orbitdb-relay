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
| `repro-concurrent-arrivals.mjs` | Apps that open their books at the same moment (see below). |
| `results/` | JSONL output: one `run` line, `sample` lines every 2 s, one `step` line per step. Not committed. |

## Running it

```sh
node bench/run-local.mjs --scenario connections --cores 1 --steps 25,50,100,200 --hold 60
node bench/run-local.mjs --scenario books --cores 1 --steps 100,500,1000 --entries 20
```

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

- **The synthetic apps answered bitswap slowly.** This repository locked `@helia/bitswap` 4.0.6. Its ledger read each block a peer wanted through Helia's networked blockstore, so a want for a block the app lacked became the app's own want, and the blocks it did have waited behind it until that want gave up. The relay asks every connected app for every manifest it looks for, so it got none. Bitswap 4.0.9 fixed it (it asks `has` first). The relay had worked around it since #66 (`withLocalBitswapLedger` in `src/services/orbitdb-replication-service.ts`); the apps had not. The relay and the apps now run 4.0.20, as deContact does.
- **The script counted a book as synced too early.** It counted the relay's record, which exists as soon as the relay has opened the book. With the writers offline a moment later, a book whose entry was still on its way was lost.

10 apps at once, with bitswap 4.0.20, 6 runs: in 3 all 10 books were synced within 3 s; in 3 one or two books were still missing after 30 s, and unreadable with the writers offline. 10 apps one after another: all synced within 2 s.

Two races are left. deContact patches both in its own install (`patches/` there):

- `@helia/bitswap` (still in 4.0.22): a want listens for its block only after it was sent. A block that comes back meanwhile is dropped, and the want waits until its timeout.
- `@orbitdb/core` 4.0.4 ([orbitdb/orbitdb#1260](https://github.com/orbitdb/orbitdb/pull/1260), [#1261](https://github.com/orbitdb/orbitdb/issues/1261)): on opening a database the heads are exchanged with the peers already subscribed, and the heads handler is registered before subscribing. Without it a writer that saw the relay subscribe before the relay's book was open never sends its head again.

With deContact's two patches applied to the relay and the apps alike, 12 of 12 runs synced all 10 books within 3 s. They are not applied in this repository: a pnpm patch does not reach an install from npm, and the relay's tests run against OrbitDB as published (the relay frames heads streams itself, `src/services/orbitdb-heads-framing.ts`). The fix for the relay belongs in its own code or upstream.
