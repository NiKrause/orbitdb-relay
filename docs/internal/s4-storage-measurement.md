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
    du -sb "$D" "$D/ipfs/data" "$D/ipfs/blocks" "$D/orbitdb"
    df -B1 --output=target,size,used,avail "$D"
    curl -s localhost:9090/pinning/stats

Three traps, all of which produced a wrong number on the first attempt:

- **`du -sb "$D"/*` misses dotfiles.** It reported 20 MB while the tree holds 322 MB.
  The 300 MB difference is in `$D/.local` (see the finding below). S3's walk uses
  `readdir`, which includes dotfiles, so its `other` bucket catches this; a shell glob
  does not.
- **The HTTP API is not reachable from outside** since #99 and relay-button #270 took it
  off the proxy. Measure over SSH with `curl localhost:9090/...`, not over HTTPS.
- **The live relay is older than the code being planned for.** It runs 0.11.2, which has
  neither the operator gate (S1) nor the inventory (S2), both of which are in 0.11.3. So
  `/pinning/stats` has no `inventory`, no `pins` and no `storage` block yet, and
  `totalPinned` is a sync history of the current process.

## Baseline, 2026-12-05T07:24Z

Host `45.144.209.37:38186`, hostname `mqevjt4a2hd4l6uvyehdayloz3dxnelwfjzhxtbdmw4u2shdpmya`,
peer `12D3KooWGZJm5ck84TCFhFex8RDjPgCVJxZrA4fzu3m12bVo89DR`, relay **0.11.2**, service up
since 2026-12-03T08:29:52Z (**~47 h**). Every file in the data directory is younger than
that, because a `deploy_vm` run always starts on an empty disk.

| Figure | Value |
| --- | --- |
| Relay data, total | **22.02 MB** (22 024 518 B) |
| `ipfs/blocks` (Helia blockstore) | 11.02 MB, 10 files |
| `ipfs/data` (datastore: peer key, inventory later) | 5.85 MB, 8 files |
| `orbitdb` | 2.99 MB, 1 724 files |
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

`failedSyncs` 157 against `syncOperations` 374, cumulative over 47 h. The journal's last
2 000 lines carry no matching failure line, so these are older or logged differently —
unresolved, and worth its own look. It affects how the other figures read: a database
counted in `totalPinned` is not necessarily one the relay successfully holds.

### 4. No media has ever been pinned on this VM

`pinnedMediaCids` is empty and the journal shows no media-pin line in 4 000 lines. So the
"unbounded" class in the plan's three-class table is, on this relay, currently **zero** —
the media retention that S6/S7 are built for has no live subject yet. Either the apps are
not storing media through this relay, or the field inspection that is supposed to find it
is not matching. Worth establishing before S6 replaces that mechanism, because it changes
whether S6 is a fix or a feature.

## Still open

- Deploy #101 and compare its automated figures against the row above. Expect `other` to
  show the 300 MB until the rootfs fix lands, and `heliaPinned` to be the first honest pin
  count this relay has ever reported.
- A second and third hand-measured row, a week apart, for a growth figure that is worth
  pricing against.
- Why 42 % of syncs fail, and why no media is pinned.
- `bytes by class` and `how much of it has no owner` from the plan's S4 text cannot be
  answered until S2 is deployed: 0.11.2 has no inventory, so there is no origin and no
  owner recorded for anything currently held.
