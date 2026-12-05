# S4 — Measure, then decide

S4 of `implementation-plan-storage-inventory-and-retention.md`. This step produces a
document, not code: real figures from the public relay, so the quotas of S5 and the
pricing of the two `retain` modes are chosen from measurements instead of guesses.

It is deliberately open-ended. One row is a baseline, not an answer; the decision needs
growth over a known period.

## Method

Until S3 (#101) is deployed, the figures are taken by hand over SSH, the same way S3 will
take them automatically. That is on purpose: the hand-measured row is also the check on
S3's first automated one.

    D=/var/lib/orbitdb-relay          # DATASTORE_PATH on the Aleph VM
    for p in ipfs/data ipfs/blocks orbitdb .local; do
      printf '%s ' "$p"; find "$D/$p" -type f -printf '%s\n' | awk '{s+=$1} END {print s}'
    done
    df -B1 --output=target,size,used,avail "$D"
    curl -s localhost:9090/pinning/stats

Since 0.11.4 the relay reports the same figures itself (`storage` in `/pinning/stats`,
`relay_storage_bytes` in `/metrics`). The hand row stays as the check on it.

Five traps, all of which produced a wrong number on the first attempt:

- **`du -sb "$D"/*` misses dotfiles.** It reported 20 MB while the tree holds 322 MB.
  The 300 MB difference is in `$D/.local` (see the finding below). S3's walk uses
  `readdir`, which includes dotfiles, so its `other` bucket catches this; a shell glob
  does not.
- **The HTTP API is not reachable from outside** since #99 and relay-button #270 took it
  off the proxy. Measure over SSH with `curl localhost:9090/...`, not over HTTPS.
- **`du -sb` counts directories, and `orbitdb/` is mostly directories.** Its apparent
  size includes 4 096 B per directory entry. `orbitdb/` holds 662 directories for 1 734
  files: **2.73 MB of directory entries against 0.16 MB of file data**. S3 counts file
  bytes only, so the two methods disagree by exactly that. The commands above sum file
  sizes; the baseline below was taken with `du` and is corrected in place.
- **`du` with several paths skips the ones it already counted.** `du -sb "$D" "$D/orbitdb"`
  prints only `$D`, because the subdirectory was already part of it. Measure each path in
  its own call.
- **The version label lies.** The VM reported 0.11.2, but the image is built from `main`,
  not from a tag (rootfs build 2026-12-03 08:06Z). Its `dist/` already held the operator
  gate (S1, #93), the inventory (S2, #96) and the proxy fix (#97), which is why the
  inventory reaches back to 2026-12-03 08:48Z and why `/pinning/stats` answered 403
  through Caddy. Read `dist/`, not `package.json`, to know what a VM runs.

## Baseline, 2026-12-05T07:24Z

Host `45.144.209.37:38186`, hostname `mqevjt4a2hd4l6uvyehdayloz3dxnelwfjzhxtbdmw4u2shdpmya`,
peer `12D3KooWGZJm5ck84TCFhFex8RDjPgCVJxZrA4fzu3m12bVo89DR`, relay labelled **0.11.2**
(built from `main` between 0.11.2 and 0.11.3, see the traps), service up
since 2026-12-03T08:29:52Z (**~47 h**). Every file in the data directory is younger than
that, because a `deploy_vm` run always starts on an empty disk.

| Figure | Value |
| --- | --- |
| Relay data, total | **22.02 MB** (22 024 518 B) |
| `ipfs/blocks` (Helia blockstore) | 11.02 MB, 10 files |
| `ipfs/data` (datastore: peer key, inventory later) | 5.85 MB, 8 files |
| `orbitdb` | 2.99 MB by `du`, of which ~2.7 MB are directory entries (see the traps) |
| `.local` (**not** relay data, see below) | 300.67 MB, ~24 800 files |
| Disk | 20.92 GB total, 2.15 GB used, 17.87 GB free |
| RAM | 2.08 GB total, 520 MB used, 1.56 GB available |
| `totalPinned` (databases synced by this process) | 163 |
| `syncOperations` / `failedSyncs` | 374 / **157** |
| `pinnedMediaCids` | **empty** |
| Measurement cost, relay data only | **10 ms** |
| Measurement cost, whole tree incl. `.local` | 606 ms |

### Growth

22.02 MB in 47 h ≈ **11.2 MB/day** for 163 databases, so roughly **4 GB/year** against a
20.9 GB disk. That is the first real number, and it is a weak one: a single interval on a
relay whose VM is 2 days old, with no load of its own making. The `orbitdb` directory by
file mtime gives 85 KB on 12-03 and 198 KB on 12-04, which is a proxy only — a rewritten
file moves to a later day.

**Next measurement needs no code**: the same commands on the same VM, a week apart, as
long as nobody redeploys. A redeploy resets the disk and the series starts over, which is
itself one of the things #11 is about.

## Second row: the upgrade to 0.11.4, 2026-12-05T09:50Z

0.11.4 went onto the same VM **in place**, not by a `deploy_vm` run, because a redeploy
starts on an empty disk with a new PeerId and would have ended this series. The lockfile
is identical between 0.11.2 and 0.11.4 and `package.json` differs only in `version`, so
the upgrade replaced `dist/` and `package.json` with the published tarball (integrity
`sha512-TcVgb3…XEQg==`, the provenance-attested one) and kept `node_modules`. The old
`dist/` is in `/opt/orbitdb-relay-0.11.2-backup` for a rollback. Same PeerId afterwards,
no restart loop, `/health` public, the operator routes still 403 from outside.

The hand row was taken at 09:49:58Z, the service was restarted at 09:50:20Z, and S3's
first snapshot followed at 09:50:21Z:

| Figure | Hand, file bytes | S3, first snapshot | Note |
| --- | --- | --- | --- |
| `ipfs/data` (datastore) | 5.98 MB | 6.76 MB | LevelDB log written during the restart |
| `ipfs/blocks` (blockstore) | 11.04 MB | 11.03 MB | |
| `orbitdb` | 0.16 MB data + 2.73 MB dirs | 0.28 MB | S3 counts files only; compaction after the restart |
| `other` (pnpm store and the rest) | 300.67 MB (`du`) | 295.69 MB, 24 839 files | `du` again includes directories |
| **Relay data** (the three directories) | **17.18 MB** | **18.08 MB** | the difference is the restart; the baseline's 22.02 MB included ~2.7 MB of directory entries |
| Measurement cost | 6 ms (relay data) | 258 ms (whole tree) | |
| `heliaPinned` | — | **868** | the first pin count this relay has reported |
| Databases in the inventory | — | 164 (150 via pubsub, 14 via pinning sync) | |

So S3 agrees with the hand method once both count the same thing. Two corrections follow
for the baseline: the relay holds **17–18 MB**, not 22 MB, and `orbitdb/` is almost empty —
its 1 734 files hold 160 KB. Growth is unchanged in kind: **~8.5 MB/day** on the corrected
figure (17.2 MB in 49 h).

Final counters of the old process, which the restart reset: `syncOperations` **375**,
`failedSyncs` **157**, `totalPinned` 164. `failedSyncs` had not moved since the baseline
row 2.5 hours earlier, while `syncOperations` had gone up by one.

The restart also changes how the next rows read. LevelDB rewrites its log on start, so a
figure taken minutes after a restart is not a growth figure. Rows 3 and 4 are due on
2026-12-12 and 2026-12-19.

## Findings

### 1. 93 % of the storage directory is a pnpm store, not relay data

`$D/.local/share/pnpm/store/v10` holds **300.67 MB** in ~24 800 files. `DATASTORE_PATH` is
also the service user's `HOME`, so pnpm put its global content-addressable store inside
the relay's data directory.

Why it matters beyond the tidiness: any quota computed from the storage directory's size
would be **94 % wrong**, every `deploy_vm` re-downloads those 300 MB, and the figure
drowns the one that is actually about retention. A fix belongs in relay-button's rootfs
(point `HOME` or `PNPM_HOME`/`XDG_DATA_HOME` somewhere outside the data directory) — not in
this repo. Until then, `other` in S3's output is the number to watch, and it should be
~0 B on a relay whose only payload is the three measured directories.

### 2. Volume is not today's problem — not knowing is

The relay holds 22 MB for 163 databases after two days. The storage panic behind #11 is
therefore not about running out of disk this quarter; at 11 MB/day the disk lasts about
five years. What is actually broken is that nothing is released and nothing can be
accounted for, which is why S1-S3 come before any limit. A quota chosen today would
either never fire or fire for the wrong reason.

This also means **S5's values can wait for a longer series** without risk, and the
urgency sits with S6/S7 (giving pins an owner, and being able to delete at all) rather
than with caps.

### 3. 42 % of sync operations fail

`failedSyncs` 157 against `syncOperations` 374, cumulative over 47 h. It affects how the
other figures read: a database counted in `totalPinned` is not necessarily one the relay
successfully holds.

**Not overload.** The VM has one vCPU and 2 GB, and over its 49 hours it averaged 0.7 %
CPU (1 297 s of CPU time), load 0.00, CPU pressure stalls 443 s in total, memory pressure
0, no OOM kill, the service never restarted, event-loop lag at most 77 ms, 250 MB RSS.
And the failures had stopped: `failedSyncs` stood still for the last 2.5 hours. Overload
cannot be ruled out for a short burst nobody recorded, but nothing points to it.

**Why it is still unknown.** The image logs a failed sync only with
`LOG_LEVEL_DATABASE=true`, which was off, so the journal holds none of the 157 errors; and
`orbitdb_sync_total{status="failure"}` never reaches `/metrics`, because
`@libp2p/prometheus-metrics` clears the registry when libp2p starts (the reason S3's
gauges register lazily). The time of each failure is therefore lost too.

**What the inventory says.** Of the 164 databases, 93 never had an entry recorded (73 with
`entryCount` 0, 20 with none), and 121 of them first appeared within four hours on
2026-12-03 (09–13Z). That shape — many databases, most of them empty, arriving in one
burst — fits short-lived clients that announce a database and leave before the relay can
fetch its heads, more than a struggling relay. It is a hypothesis; no CI run of this
repo, orbit-blog or relay-button falls into that window, so the clients are not
identified.

`LOG_LEVEL_DATABASE=true` is now set on the VM (2026-12-05, with the upgrade), so every
failure from here on is in the journal with its error:

    journalctl -u orbitdb-relay -o short-iso | grep -A3 'Failed to sync database'

### 4. No media has ever been pinned on this VM

`pinnedMediaCids` is empty and the journal shows no media-pin line in 4 000 lines. So the
"unbounded" class in the plan's three-class table is, on this relay, currently **zero** —
the media retention that S6/S7 are built for has no live subject yet. Either the apps are
not storing media through this relay, or the field inspection that is supposed to find it
is not matching. Worth establishing before S6 replaces that mechanism, because it changes
whether S6 is a fix or a feature.

## Still open

- Rows 3 and 4, by hand and from S3, on 2026-12-12 and 2026-12-19 — as long as nobody
  redeploys the VM.
- Why syncs fail: read the logged errors once some have accumulated.
- Why no media is pinned.
- `orbitdb_sync_total` missing from `/metrics`: the same lazy registration S3 uses would
  fix it.
- `bytes by class` and `how much of it has no owner` from the plan's S4 text cannot be
  answered until S2 is deployed: 0.11.2 has no inventory, so there is no origin and no
  owner recorded for anything currently held.
