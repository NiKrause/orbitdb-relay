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

## The product decision, made 2026-12-05

Deletion is wanted — by the operator *and* by the owner of a database. Deleting
oplog entries is still not an operational cleanup: a peer that replicates a
database from the start needs the entry chain, and dropping old entries makes the
relay useless for that peer while remaining fine for one that only wants to stay
in sync. But that is a reason to make it a choice attached to a database, not a
reason to exclude it.

So the question #53 carries as "presence versus history" does not get one global
answer. It becomes a field on the lease below, per database, set by whoever
sponsors it. S4 then measures what each mode costs instead of deciding which one
we sell.

Three operations, previously conflated here and not the same thing:

1. **An owner deletes their own database.** Everything goes: entries, manifest,
   access-controller blocks, attributed media, inventory record. No promise to a
   third party is broken, because the owner *is* the promise. Nothing blocks the
   design of this.
2. **A lease expires, or an operator drops a database the relay pinned for
   others.** The same deletion, a different trigger, and the one that needs an
   audit trail and a dry run, because the relay is deciding about data that is
   not its own.
3. **Trimming entries of a database the relay keeps.** Only this one changes the
   promise, and only for a database whose owner chose `retain: 'presence'`.

Manifests and access-controller blocks stay pinned for as long as the database is
kept, in every mode: they are tiny, and losing one makes the database unopenable.
They go with operation 1 or 2, never with 3.

Three data classes, three rules:

| Class | Size | Deleting it costs | Rule here |
| --- | --- | --- | --- |
| Manifest + access controller | bytes | database can no longer be opened | kept while the database is kept, dropped only with the whole database |
| Oplog entries | the bulk | newcomers cannot replicate from scratch | dropped with the database; trimmed only under `retain: 'presence'` |
| Media CIDs | unbounded | the referencing entry keeps a dangling CID | first candidate for retention, and the first to get an owner |

Media is also where acquisition itself is wrong today: the relay finds media by
inspecting other people's entries for CID-shaped fields and pins what it finds.
#53 already wants to replace that with an explicit `/pinning/*` call from the
client. An owner for a pin is exactly what retention needs, so that item and
this one are the same work.

**When media actually gets deleted**, once S6 and S7 are in: when its lease
expires without renewal, when the owner revokes the pin, or when the database it
is attributed to is deleted — and never while another kept database still
references the same CID, which is what the reference counting in S7 is for.
Today the answer is "never": there is no `pins.rm` call in the relay or in
`@orbitdb/core`, so the only deletion event that exists is the Aleph VM being
replaced.

## Who may ask for a deletion

Operations 1 and 3 come from an owner, so they need an identity, not an operator
token. `RELAY_OPERATOR_TOKEN` authorizes *us*; it cannot authorize a user against
their own database, and handing it to a browser would hand every user every
other user's delete button.

Three candidates, in the order of what they cost:

- **The database's own access controller.** The relay already verifies OrbitDB
  identities for writes (`src/access/shared.ts`, `verifyDelegationWriterIdentity`)
  and it has the access controller open for every database it pins. A signed
  delete request from an identity that controller would admit as a writer needs
  no new stack and no new key material. This is the recommendation.
- **The libp2p protocol of #61** (`/le-space/pin/1.0.0`, authenticated by the
  remote peer id). The right *transport* for an app-facing call: no second
  origin, no CORS, and it works on the AutoTLS address where the HTTP API does
  not. But a peer id authenticates the connection, not the ownership — a
  browser's peer id is ephemeral and unrelated to the OrbitDB identity that wrote
  the entries. So this carries the request; it does not authorize it.
- **UCAN.** Not in this plan, and nothing in any of our repos uses it today. It
  buys exactly one thing the other two do not: an owner can delegate deletion to
  a third party, offline and verifiably, without the relay knowing the owner. If
  we want that, UCAN should *replace* the `Grant` sketch below rather than sit
  beside it — a UCAN is already a capability with an expiry and an audience,
  which is what the lease is. This is a prerequisite for S6, not for S3.

## Retention key: lease, not age

Age is the wrong criterion. An untouched database may be the archive somebody
pays for; a database from this morning may be a passing peer's noise. Bind
retention to an owner with an expiry instead — the `Grant { active, validUntil,
maxBytes, maxDatabases }` sketch already in #11, plus the `retain: 'history' |
'presence'` field the decision above moved onto it. Unsponsored content gets a
short default lease, sponsored content gets what was paid for.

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

No new `/admin/` route. The relay has no `/admin/` endpoint today, and the class
exists in S1 only so that the first one cannot be added ungated; the first
genuine one is the unpin of S7. The read surface of this step extends what is
already there:

- `GET /pinning/stats` (`operator-read`) also reports storage: directory sizes
  for the Helia blockstore, the datastore and the OrbitDB directory, disk free
  and total, the S2 inventory summary, and pin counts **labelled by class**, so
  "sync history", "held open", "inventory record" and "Helia pin" are four
  numbers and not one. Measured on a cached interval, never scanned per request,
  and the snapshot carries its own age and the cost of taking it — S4 needs to
  know what the measurement itself costs on a 2 GB VM.
- `GET /pinning/inventory/databases` and `GET /pinning/inventory/media`
  (`operator-read`, paginated by cursor) serve the S2 records themselves,
  reconciled against `pins.ls` so a pin that exists only in Helia and a record
  that exists only in the inventory are both visible as such.
- Prometheus gauges for the same figures: disk free, blockstore bytes, pin counts
  per class, inventory counts.

Closes #11 Phase 4 items 1-2 and the metrics bullet.

### S4 — Measure, then decide

Run S1-S3 on the public relay for a known period and report real figures: bytes
by class, growth per day, how much of it has no owner, and what the measurement
itself costs. Only then pick quota values and price the two `retain` modes. A
quota chosen without this either never fires or takes down production.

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

**Done ahead of the rest of S5 (2026-12-14): the bound on held-open databases.**
`RELAY_HELD_OPEN_QUIET_MS` and `RELAY_HELD_OPEN_MAX`, both off until set
(`src/config/held-open-env.ts`, `src/services/unfollowed-databases.ts`,
`DatabaseService.closeUnfollowedDatabase`). It is the LRU/TTL named above, with
one difference from a hard cap: a database a connected app follows is never
closed, so the cap can be exceeded. It bounds what the relay holds *open*, not
what it holds: a closed database keeps its blocks, inventory record and media
pins, and nothing is unpinned or deleted, so it does not depend on the lease of
S7. It does not need the admission policy either, because it only closes.
Still open in S5: admission (`ReplicationPolicy.authorize`), the caps on
admitted databases and on bytes, and the global high-water mark. The values for
the two settings come from the app's load test, as the other values come from
S4. Operator page: `docs/docusaurus/docs/concepts/closing-unfollowed-databases.md`.

**Done ahead of the rest of S5 (2026-12-30): the global high-water mark.**
`RELAY_STORAGE_HIGH_WATER_PERCENT` (on at 90 %), `RELAY_STORAGE_MIN_FREE_BYTES`
(`src/services/storage-admission.ts`). At the mark the relay takes in nothing
new: no database, no entry in a database it holds (the join is refused), no
media pin, no block by any path (the Helia blockstore is gated). It keeps
serving what it holds, and thaws 2 points below the mark. The value is the
operator's choice of 2026-12-30, not an S4 result. Still open in S5:
admission (`ReplicationPolicy.authorize`) and the caps on admitted databases
and on bytes per database and per identity.

### S6 — Client-driven media pinning

Replace field inspection with an explicit, authenticated pin request carrying an
owner and a lease. Keep inspection behind a flag for the existing apps until
they are migrated.

Closes the corresponding #53 item and gives every media pin an owner, which S7
needs.

### S7 — Controlled unpin and GC

The three operations from the decision above, each authenticated, audited,
serialized against sync and pin jobs, with a dry run and a job id:

- **Owner deletes their own database** — signed by an identity the database's own
  access controller admits (see "Who may ask for a deletion"). Drops entries,
  manifest, access controller, attributed media and the inventory record.
- **Operator unpin and GC** — `POST /admin/databases/:address/unpin`,
  `POST /admin/gc`, `GET /admin/jobs/:id`, `operator-write`. The first real
  `/admin/` routes.
- **Entry trimming** — only for a database whose lease says `retain: 'presence'`,
  and only on the owner's request. Keeps manifest and access controller.

Reference counting for CIDs shared between databases, so deleting one database
cannot take media another kept database still references. Expired leases from S6
are the first automatic input.

Closes #11 Phase 3-4 and the acceptance criterion that unpin and GC are distinct
and dry-runnable.

**Done (2026-12-30): operator unpin and GC.** `src/services/operator-jobs.ts`,
routes as above plus `POST /admin/databases/:address/readmit` and
`GET /admin/jobs`. Dry run by default, one job at a time, audit records in the
datastore. A removed database is refused like a full disk refuses a new one,
and stays refused across restarts. The reference counting is not a count: for
media, every other kept database's entries are read at unpin time (the
inventory's referrers are incomplete, because OrbitDB emits `update` only for
the head of a joined batch); access-controller databases and `/ipfs/` blocks
are checked against every kept manifest; identity blocks are never deleted.
Helia's `gc()` is not used, because it deletes every unpinned block and the
relay keeps access-controller and identity blocks unpinned. Still open in S7:
the owner's deletion, entry trimming, and leases as the automatic input.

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
