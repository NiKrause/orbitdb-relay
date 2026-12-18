---
id: scaling
title: "Scaling: what one relay carries"
description: Measured cost of connected apps and of open and closed databases on one relay, how long databases take to open again, and a model of how many relays a number of people needs.
---

# Scaling: what one relay carries

These figures come from the benchmark in `bench/`. The relay is the one that ships (`dist/cli.js`); the apps are synthetic (`bench/lib/app.mjs`), with deContact's libp2p and Helia stack. Everything ran on one machine:

- a container with 4 cores of the 2.3 GHz class and 16 GB;
- Node 22;
- the relay pinned to one core with `taskset`;
- the generators of synthetic apps on the other three.

The plan behind the benchmark and the discussion are in [#117](https://github.com/NiKrause/orbitdb-relay/issues/117).

What a local run does not show:
- the internet between apps and relay;
- several relays;
- real phones;
- the CPU of cards being written all the time.

Above about 300 apps the generators, not the relay, are the limit. Measuring relays on Aleph VMs of 1, 2 and 4 compute units is the next step.

## Apps connected to one relay

S1, measured 2026-12-15 with 0.12.0, `run-local.mjs --scenario connections`. Each app opens a book with one entry, connects to the relay alone and stays online. Figures are at rest, after a 30 s hold.

| Apps | Relay memory | Relay CPU (one core) | Book synced, median / p95 |
|---|---|---|---|
| none | 168–173 MiB | | |
| 25 | 206–213 MiB | 3.5 % | 4.4 / 6.8 s |
| 50 | 247–273 MiB | 5–8 % | 4.8 / 7.4 s |
| 100 | 367–375 MiB | 12–15 % | 7.9 / 8.9 s |
| 150 | 394–427 MiB | 21–24 % | 11.5 / 13.8 s |
| 200 | 408–430 MiB | 25–30 % | 17.7 / 21.9 s |

- **Cost of one connected app:** about 1.25 MiB and 0.15 % of a core, fitted over three runs. That includes the app's book, so the connection alone costs less.
- **While books arrive:** the relay uses 75–92 % of its core. The sync queue (two at a time) takes about two books of one entry a second, and about one book of 41 entries a second.
- **No books lost:** with 0.12.0, 200 of 200 books were synced, with no OrbitDB errors and no disconnects. The build before it, without the two fixes for many apps arriving at once, lost 4 of 150.
- **The discovery topic.** An app connected to one relay alone gets only part of the discovery records within one 5 s round:
  - 95 % with 25 apps;
  - about 60 % from 100 apps up.

  gossipsub forwards to its mesh (at most `D_hi` = 12 peers) and tells a quarter of the others per heartbeat. Records repeat every 5 s, so everybody is still heard of, but each app's load grows with every app on the topic.

## Books on one relay

S2, measured 2026-12-18 with 0.12.3, `run-local.mjs --scenario books`. Each book has 41 entries of 1.5 KB, as many as deContact writes for a person with 20 contacts. Writers arrive 96 at a time and stay until the relay holds their first and last entry. Two runs:
- [closing](./closing-unfollowed-databases.md) on (`RELAY_HELD_OPEN_QUIET_MS=30000`), with 100, 300 and 1,000 books;
- closing off, with 100 and 300 books.

| | Closing on (all books closed) | Closing off (all books open) |
|---|---|---|
| Memory with 100 / 300 / 1,000 books | 216 / 394 / 432 MiB | 376 / 437 MiB |
| Open files | 44–49 | 837 / 2,443 |
| Disk | about 175 KB a book | the same |

- **An open book costs about 0.3–0.4 MiB.** That is 0.31 MiB between 100 and 300 open books. After a restart it was 184 MiB with 1,000 books closed and 578 MiB with 990 of them open and 42 followers connected.
- **A closed book costs about 0.015 MiB.**
- **Open files:** about eight per open book, none for a closed one.
- **Memory does not go back.** After 990 books were closed again the relay stayed at 644 MiB. The peak counts: while books arrive (high-water mark 455 MiB with 1,000 books) and while everybody is back (629 MiB). Size a relay for its busiest hour. Closing saves open files and subscriptions, not memory.

### Coming back

Followers came back for every book at once, 25 books to an app.

| | Half open | 90 % open | Open at the end |
|---|---|---|---|
| 1,000 books the running relay had closed | 12 s | 24 s | 990 |
| 1,000 books after a restart, closing on | 21 min | 38 min | 990 |
| 300 books after a restart, closing off | 6.3 min | 11.4 min | 299 |

- **After a restart, books open again at about 0.4 a second,** one by one through the sync queue, whether closing is on or not. The reopen queue, eight at a time, takes only the databases the running process closed itself: [#130](https://github.com/NiKrause/orbitdb-relay/issues/130).
- **The books that did not open:** 10 of 1,000 and 1 of 300. That is as many as the syncs that failed while their writers stayed connected; a failed sync is not retried while the writer stays connected and quiet: [#131](https://github.com/NiKrause/orbitdb-relay/issues/131).
- **Not explained yet:** after the restart with closing on, 1 of 5 fresh readers had all entries of a book within 120 s. In the other runs all 5 had them.

## How many relays: the model

`node bench/model.mjs` turns these figures into relays, compute units and Aleph credits for a number of people. Every coefficient names where it comes from (`--coefficients` overrides any, `--help` lists the options).

Two ways of placing books:
- **`all`** is how deContact works today. An app dials every relay registered on Aleph and hands every book it holds open to each, so every relay holds every book.
- **A number k** is where #117 points: each book on k relays.

With closing on, a relay holds open only the books someone follows. A book is followed while its owner or one of its contacts has the app open: 1 − (1 − online)^(contacts + 1) of the books.

| Contacts | 1 % online | 5 % online | 10 % online | 20 % online |
|---|---|---|---|---|
| 20 | 19 % | 66 % | 89 % | 99 % |
| 50 | 40 % | 93 % | 99.5 % | 100 % |
| 200 | 87 % | 100 % | 100 % | 100 % |

The table assumes 10 % of people online at once, 50 contacts each and closing on. A relay may use 75 % of its memory, 70 % of each vCPU and 65,536 open files. One Aleph compute unit is 1 vCPU, 2 GiB and 20 GiB of disk, at 14,250 credits an hour.

| Placement | People | Relays × CU | Books per relay (open) | Memory | Open again after a restart | Credits a month |
|---|---|---|---|---|---|---|
| all | 1,000 | 1 × 1 | 1,000 (995) | 728 MiB | 43 min | 10.4 M |
| all | 10,000 | none fits | 10,000 (9,954) | 5.4 GiB | 7 h | – |
| 3 relays a book | 10,000 | 12 × 1 | 2,500 (2,488) | 1.5 GiB | 106 min | 125 M |
| 3 relays a book | 100,000 | 56 × 2 | 5,357 (5,332) | 3.0 GiB | 3.8 h | 1.2 G |
| 3 relays a book | 1,000,000 | 553 × 2 | 5,425 (5,400) | 3.0 GiB | 3.8 h | 11.5 G |

What it says:

1. **"all" stops at a few thousand people.** With 10,000 people the memory would fit 4 CU. But each relay would hold about 9,950 books open: more open files than 65,536, and more books than the 8,192 an app hears of from one relay (deContact's `RELAY_BOOKS`). More relays add redundancy, not capacity.
2. **k relays a book grows linearly.** A relay of 2 CU carries about 5,400 books; memory runs out first.
3. **Closing does not help during the day.** With 10 % online and 50 contacts almost every book is followed. It helps at night and for people with few contacts.
4. **Restarts are the operational risk until #130 is fixed.** A relay with 5,000 followed books needs hours until all of them are open again. At the speed of a running relay's reopen queue it would be about two minutes.
5. **The shared discovery topic is the first limit.** If an app should take at most 20 records a second, about 100 open apps and 3 relays can share one topic: about 1,000 people at 10 % online. Beyond that apps have to publish there rarely or not at all (#117, stage 4).

## Running it yourself

Build first with `pnpm run build`, then:

```sh
node bench/run-local.mjs --scenario connections --cores 1 --steps 25,50,100,150,200 --hold 30
node bench/run-local.mjs --scenario books --cores 1 --steps 100,300,1000 --entries 41 --entry-bytes 1500 --quiet-ms 30000
node bench/model.mjs --people 1000,100000 --contacts 50 --online 0.1 --placement all,3
node bench/model.mjs --from-results bench/results/<run>.jsonl   # fit the cost per app to your own run
```

Every sample and step is written to `bench/results/` as JSONL. [`bench/README.md`](https://github.com/NiKrause/orbitdb-relay/blob/main/bench/README.md) describes the scripts.
