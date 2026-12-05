# Storage Inventory and Retention Plan

This plan sequences the storage half of #11 into shippable steps and connects it
to the metering the business roadmap (#53) needs. It does not restate #11: that
issue already holds the full target picture, the threat model and the effort
estimates. What was missing was an order of work that produces something usable
at each step, and the observation that #11 and #53 need the same measurement
layer and do not reference each other.

## Starting position (verified 2026-12-02, v0.11.1)

Nothing the relay pins is ever released, and there is no code path that could
release it:

- `@orbitdb/core` stores entries with `IPFSBlockStorage({ ipfs, pin: true })`
  (`database.js:100`) and manifests the same way (`manifest-store.js:20`). The
  relay injects no `entryStorage`/`headsStorage`, so it inherits both.
- In that storage, `del()` and `clear()` are empty functions, and there is no
  `pins.rm` call anywhere in the package.
- The relay calls `pins.add` (`src/services/database.ts:2094`) and
  `pins.isPinned` (`:1115`). There is no `pins.rm`, no quota, no TTL, no GC.
- `helia.gc()` only collects *unpinned* blocks. While entries, manifests and
  media stay pinned it reclaims nothing, so "add a GC call" is not a fix.

So the effective retention policy today is: keep everything for the lifetime of
the VM, and lose everything when the VM is replaced. On Aleph every `deploy_vm`
run creates a new VM with an empty disk; `totalPinned` was observed going
93 -> 6 -> 2 across redeploys. Both halves of that are unmanaged, and the second
half contradicts the product in #53, which sells continuous availability.

We also cannot currently answer *what* we hold:

- `pinnedDatabasesByAddress` and `pinnedImageCids` (`src/services/database.ts:309`,
  `:316`) are a plain `Map` and `Set` in memory, lost on restart.
- `PinnedDatabaseRecord` carries `address`, `lastSyncedAt`, `entryCount`,
  `lastRecord`, `snapshotSource` — no bytes, no first-seen time, no origin, no
  pin count.
- So `/pinning/stats` and `/pinning/databases` are a sync history of the current
  process, not an inventory. #11 already says this; it is repeated here because
  it is the reason this plan starts where it does.

Already in place since #11 was written: the plain HTTP server binds loopback by
default (`DEFAULT_HTTP_HOST`, `src/config/http-exposure-env.ts`), the full
database listing is off by default (`RELAY_PINNING_LIST_ALL`), `lastRecord` is
redacted by default (`src/config/pinning-exposure-env.ts`), and `/pinning/sync`,
`/pinning/has-entry` and `/ipfs/*` each have an off switch. There is still no
authentication on any route.

## The product decision this plan is blocked on

Deleting oplog entries is not an operational cleanup, it is a change of promise.
A peer that replicates a database from the start needs the entry chain; dropping
old entries makes the relay useless for that peer while remaining fine for one
that only wants to stay in sync. #53 already carries this as an open decision
("presence versus history — they are separately priced services, not tiers of
one") and it is unticked.

This plan therefore touches **media** first and leaves **entries** alone until
that decision is made. Manifests and access-controller blocks stay pinned
permanently in every variant: they are tiny, and losing one makes the database
unopenable.

Three data classes, three rules:

| Class | Size | Deleting it costs | Rule here |
| --- | --- | --- | --- |
| Manifest + access controller | bytes | database can no longer be opened | pin forever |
| Oplog entries | the bulk | newcomers cannot replicate from scratch | untouched until presence-vs-history is decided |
| Media CIDs | unbounded | the referencing entry keeps a dangling CID | first candidate for retention |

Media is also where acquisition itself is wrong today: the relay finds media by
inspecting other people's entries for CID-shaped fields and pins what it finds.
#53 already wants to replace that with an explicit `/pinning/*` call from the
client. An owner for a pin is exactly what retention needs, so that item and
this one are the same work.

## Retention key: lease, not age

Age is the wrong criterion. An untouched database may be the archive somebody
pays for; a database from this morning may be a passing peer's noise. Bind
retention to an owner with an expiry instead — which is the `Grant { active,
validUntil, maxBytes, maxDatabases }` sketch already in #11. Unsponsored content
gets a short default lease, sponsored content gets what was paid for.

The point of preferring this over a TTL is that it is one mechanism for two
problems: it is the quota of #11 Phase 2 and the billable unit of #53 Stage 3.
A TTL would be a second, separate mechanism that answers neither.

## Order of work

Each step is meant to be one reviewable PR and to stand on its own.

### S1 — Operator route classes and an auth gate

`public` (`/health`), `operator-read` (`/metrics`, `/multiaddrs`, inventory),
`operator-write` (`/pinning/sync`, later unpin and GC). Bearer token from env,
constant-time compare; when no token is configured, operator routes bind
loopback only and say so at startup rather than failing open silently.

Closes #11 Phase 1 items 1-2. Prerequisite for every later step, because each
adds operator data or a mutating action.

### S2 — Persistent inventory

A datastore-backed record per database and per media CID: address, first seen,
last access, origin (pubsub topic / explicit `/pinning/sync` / configured
allowlist), authorizing identity when known, pin count, bytes. Survives restart
and becomes the source of truth that `pinnedDatabasesByAddress` and
`pinnedImageCids` currently stand in for.

Closes the last bullet of #11 Phase 2. This is also the row that #53's metering
needs, which is the join between the two issues.

### S3 — Read endpoints and metrics

`GET /admin/storage` (process, host and filesystem figures, directory sizes for
Helia blocks/datastore and OrbitDB, cached rather than scanned per request) and
`GET /admin/pins` (paginated, reconciled against `pins.ls`, labelled by class so
"sync history", "held open" and "Helia pin" are not conflated). Prometheus
counters for disk free, blockstore size, pin counts.

Closes #11 Phase 4 items 1-2 and the metrics bullet.

### S4 — Measure, then decide

Run S1-S3 on the public relay for a known period and report real figures: bytes
by class, growth per day, how much of it has no owner. Only then pick quota
values and answer presence-versus-history. A quota chosen without this either
never fires or takes down production.

This step produces a document, not code, and it is the reason the inventory
comes before the limits. In progress in `docs/internal/s4-storage-measurement.md`
— the first baseline (2026-12-05) is hand-measured over SSH, because the live
relay still runs 0.11.2 and has neither the gate nor the inventory.

### S5 — Admission control and hard quotas

`ReplicationPolicy.authorize(...)` ahead of `subscribe`, manifest fetch,
`orbitdb.open`, scan and pin; file/env allowlist first, no chain dependency.
Hard caps on admitted databases, held-open databases (LRU/TTL), bytes per
database and per identity, and a global high-water mark that stops new work.

Closes #11 Phase 2. Values come from S4.

### S6 — Client-driven media pinning

Replace field inspection with an explicit, authenticated pin request carrying an
owner and a lease. Keep inspection behind a flag for the existing apps until
they are migrated.

Closes the corresponding #53 item and gives every media pin an owner, which S7
needs.

### S7 — Controlled unpin and GC

Separate, authenticated, audited, serialized against sync/pin jobs, with a dry
run and a job id; `POST /admin/databases/:address/unpin`, `POST /admin/gc`,
`GET /admin/jobs/:id`. Reference counting for CIDs shared between databases.
Expired leases from S6 are the first input; entries only if S4 decided presence.

Closes #11 Phase 3-4 and the acceptance criterion that unpin and GC are distinct
and dry-runnable.

## Deviation from the order in #11

#11 recommends: 1. network/API auth, 2. admission policy and quotas,
3. persistent inventory and metrics, 4. modes, unpin and GC.

This plan keeps auth first but swaps 2 and 3, so measurement lands before
limits. The reason is in S4: the quota values in #11 Phase 2 are numbers nobody
can currently supply. The risk this trades against is that the relay stays
unlimited for longer, which is acceptable because the HTTP surface already binds
loopback by default and the Aleph deployment is being replaced regularly anyway;
it would not be acceptable on a relay exposed on `0.0.0.0` without a proxy, and
S1 is what makes that case safe.

## Not in this plan

- The smart-contract registry (#11, optional, explicitly after everything else).
- The libp2p protocol replacement for the pinning REST calls (#61).
- Backups. "We keep your history" (if S4 chooses it) implies a backup story that
  does not exist today and is not part of retention.
