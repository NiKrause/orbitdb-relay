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

The first runs stalled ([#118](https://github.com/NiKrause/orbitdb-relay/issues/118)): after 30 s, 0 of 10 books were synced or readable. The cause was the synthetic apps, not the relay.

- **The bug.** @helia/bitswap before 4.0.9 answers a peer's want by reading Helia's networked blockstore. A want for a block the app lacks becomes the app's own want, with no deadline, and every block queued for that peer waits behind it.
- **Why several apps trigger it.** The relay sends each want to every connected app. So every app got stuck on the other apps' manifests and never sent the relay its own.
- **Why the apps had it.** This repository installs 4.0.6, so the bench apps had the bug.
- **Who does not have it.** The relay works around it since 0.10.11 (#66, `withLocalBitswapLedger`). deContact's browsers run 4.0.20.
- **The fix in the bench.** `lib/app.mjs` now answers from the local blockstore, as 4.0.9 does.

With that, on 2026-12-15:

- **10 apps at once:** all books synced within 3–5 s. The queue's two slots take about two books a second.
- **Readable afterwards:** 9 or 10 of 10, with the writers offline.
