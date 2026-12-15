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

Seen on 2026-12-15 with Node 22. Each figure is the state after 30 s:

| Relay | 4 apps at once (harness) | 10 apps at once (decontact) | 10 apps one after another (decontact) |
|---|---|---|---|
| 0.11.6 with stage 1 (this branch) | 0/4 synced | 0/10 | 5/10 |
| 0.11.6 (`main`, 9a55ce8) | 0/4 | 0/10 | 9/10 |
| 0.11.2 | 0/4 | 0/10 | 6/10 |

Whether the relay holds the books, whatever its sync history says, was measured on this branch: with the writers offline, fresh apps that reach only the relay could read 0 of 10 books after the parallel run and 8 of 10 after the sequential one.

A single app is synced within 1 s. With several apps, the queue's two slots stay held by syncs, and the relay's bitswap wants for blocks that no connected peer has end in `Want was aborted`. The same happens with apps in separate processes: with five at once, two were not synced after 30 s and the other three took 16 s. The cause is not known yet. A relay that restarts while many browsers are connected meets exactly this situation.
