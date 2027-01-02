# Changes

## v0.12.11

A WebSocket whose other end is gone is closed, and its client gets its place back (#155). Such sockets stayed until the relay restarted, and an address that had collected 64 of them would have been refused. In the image, the relay can forget its old registrations on Aleph again.

### Fixed: a WebSocket whose other end was gone stayed open, and kept its client's place
- When the relay gave up a connection that no longer answered (a phone that fell asleep, a browser without a network), libp2p stopped counting it, but its socket stayed open: `@libp2p/websockets` ended it with close code 1006, which may not be sent, and the call threw (libp2p/js-libp2p#3625). Nothing closed it until the other end did or the relay restarted.
- Such a socket kept one of the 64 places a client has (`RELAY_WS_MAX_OPEN_PER_IP`), so an address could be refused with 429 although nobody was connected from it. Two relays that had run for two days held 102 and 81 sockets; of the 81, 57 came from one address, and none had received anything for a day.
- A connection that was opened and never sent anything stayed as well. It is closed after 15 s now.
- `@libp2p/websockets` is raised to 10.1.31, which has both corrections.
- Test: `mocha/dead-websocket-lines.mjs` (both cases fail with 10.1.17).

### Fixed in the image: a relay could not forget its old registrations
- The image is built with NiKrause/relay-button#302. The script that renews a relay's registration on Aleph also tried to forget the one the deploy had posted in the relay's name from its own account. Aleph lets only the sender forget a post and rejected the whole request, so old registrations stayed and the refresh unit failed on every run, although the registration itself was renewed. The relay now forgets only what it sent itself.
- A relay that is updated in place keeps the old script until `/usr/local/sbin/orbitdb-relay-bootstrap-refresh.py` is replaced as well.

## v0.12.10

A block an app asked for before the relay had it is answered once the relay has it (#153). Somebody let into a private project in pad could stay locked out because it was not. The relay acts only on what is a database's address, leaves topics nobody needs any more, and bounds the syncs that run on beside the two slots (#151, #152). `POST /pinning/sync` and `POST /pinning/has-entry` now answer 400 to an address or a hash that cannot be one.

### Fixed: a block an app asked for before the relay had it could stay unanswered
- An app that opens a database while its entries are still on their way to the relay asks the relay for blocks it does not hold yet. `@helia/bitswap` 4.0.20 looks for such a block once, and again when Helia announces it. Helia 7.1.0, which the lockfile pinned beside it, announces a block before it stores it: a second look that came first found nothing. The relay then answered no later want of that app for the block either, until the app connected anew.
- With the store on disk the look mostly came late enough: between two nodes 1 of 20 and 1 of 30 blocks were lost in two runs. Seen in pad as somebody who was let into a private project and stayed locked out of it. In a browser test with a relay made to store 3 s late it was every time, 13 of 13; with Helia 7.1.16 never, 0 of 5.
- Helia is 7.1.16 now, released together with bitswap 4.0.20, which stores first (ipfs/helia#1145).
- `multiformats` is raised to 14.0.7 with it. Otherwise `ipfs-unixfs-exporter` got a copy of its own, took no CID made by the relay's copy ("Path must be string or CID"), and `/ipfs/<cid>` answered 502; `mocha/pinning-http.mjs` caught it.
- Test: `mocha/late-block-answer.mjs` (fails with Helia 7.1.0).

### Hardened: the relay acts only on what is a database's address
- A pubsub topic, the `dbAddress` and `entryHash` of a request, the access controller a manifest names and a reference to media in a record are chosen by others. The relay took a topic for a database when it began with `/orbitdb/`. It now acts only on `/orbitdb/<hash>` with nothing after it, in base58 and of the usual length, that OrbitDB takes for an address (`isDatabaseAddress` in `src/services/database-address.ts`), and parses a CID only out of a text short enough to be one. For anything else nothing is logged, remembered, fetched, subscribed to, queued or opened.
- Before a database is opened, the relay reads its manifest and looks at the access controller it names, and at the manifest of an access-controller database as well, at most four deep (`assertOpenable`). A database whose manifest names something the relay would not open is not opened, and the fast lane does not follow it. An open that fails for want of a manifest fails after the same 30 s as before.
- `POST /pinning/sync` and `POST /pinning/has-entry` answer `400 invalid_address` for a `dbAddress` that is none, `has-entry` answers `400 invalid_entry_hash` for a hash too long to be one, and `GET /ipfs/<cid>` answers `400 invalid_cid` for a text too long to be a CID, each before the relay does anything with it. A client that sent `/orbitdb/<hash>` sees no change.
- Tests: `mocha/database-address.mjs`, `mocha/orbitdb-sync-queue.mjs` ("a topic that is not the address of a database"), `mocha/pinning-http.mjs`, `mocha/peer-relays.mjs` (a name longer than a host name). Tests that made up an address as `/orbitdb/some-name` now make one up with `fakeAddress()` (`mocha/lib/fake-address.mjs`).

### Fixed: two connected relays held each other's sync slots
- A relay subscribes to a topic as it begins a sync, before it has anything of the database. The rule of 0.12.9 took any subscriber for somebody who may have the database, another relay too. Two connected relays that were each asked for a database nobody serves therefore kept their slots for the 30 s OrbitDB asks, as before 0.12.9. A known peer relay's subscription no longer counts, nor does a peer relay whose subscriptions could not be read. An app's still does, and so does a peer not yet known to be a relay.
- For a topic only another relay is subscribed to, the relay opens a database it has a copy of, as before, and takes no slot for one of which it has the manifest alone.
- A copy is a sync that found entries. A database that was opened and found empty is none, and `POST /pinning/sync` leaves a record in the inventory when a sync has a proof, no longer before it begins: such a record said the relay had a database that nobody might ever give it. A record keeps the origin `pinning-sync` when the request brought the database in.
- Tests: `mocha/orbitdb-sync-queue.mjs` ("gives its slot back when only another relay is subscribed to it", "takes no slot for another relay when it has the manifest alone"), `mocha/database-address.mjs` ("a copy of a database", "a sync somebody asks the relay for").

### Fixed: a slot given back was one more sync at work, without a bound
- A sync cannot be stopped, so one that gives its slot back runs on until OrbitDB stops asking. Nothing bounded how many did. At most 8 run on that way now (`RELAY_ORBITDB_SYNC_HANDED_BACK_MAX`; `0`: no slot is given back). Above that a sync keeps its slot until it ends or times out, as before 0.12.9.
- The next sync of a topic whose earlier pass gave its slot back and is still at work waits for that pass, in a slot again, and gets what it ends with. Until now it joined the pass through the database service and counted as completed after 5 s, whatever became of the pass, so a failure was not run again.
- `/pinning/stats` → `syncQueue` has `detached` (syncs at work without a slot), `handedBackSyncs` and `awaitedTopics`.
- Tests: `mocha/orbitdb-sync-queue.mjs` ("gives back only so many slots at a time", "is waited for again, not begun again, when it is announced again", "is run again when the pass it waited for again fails").

### Fixed: the relay never left a topic
- The relay subscribes to a topic ahead of a sync, so that an app sends its heads before the database is open here. It never left one. Every topic anybody announced stayed among its subscriptions, which go to each peer that connects in one message, and stayed visible to other relays.
- It now leaves a topic when no sync of it waits or runs, no app is subscribed to it, and OrbitDB is not subscribed to it. gossipsub tells of no topic when a peer disconnects, so the relay looks every 30 s (`RELAY_ORBITDB_TOPIC_LEAVE_MS`) and at the end of each sync. It subscribes ahead of at most 512 databases; above that a sync runs without the early subscription, and OrbitDB subscribes when it opens the database.
- gossipsub keeps no count of who asked for a topic, and OrbitDB subscribes when it opens a database. The relay therefore asks the pubsub OrbitDB is given whether OrbitDB is on a topic (`withSubscriberExchange` → `subscribedByOrbitdb`) and never leaves one it is on. An app that calls `setupOrbitdbReplicationHandlers` itself passes that as `orbitdbSubscribed`; without it no topic is left, as before.
- Nothing is left while a peer is connected whose subscriptions could not be read. The watch for those is installed with gossipsub in every relay now, not only when databases are closed for want of a follower (`src/config/libp2p.ts`).
- Tests: `mocha/orbitdb-sync-queue.mjs` ("a topic the relay subscribed to ahead of a sync"), `mocha/abandoned-sync-slot.mjs` (a running relay leaves a visitor's topics and stays on the one of a database it holds open), `mocha/heads-exchange-on-open.mjs`, `mocha/peer-relays.mjs`.

### Tests: one that did not test its guard
- "is not given up by a database service that cannot tell what it has" (`mocha/orbitdb-sync-queue.mjs`) passed without the guard it names. It now begins with nobody subscribed, which is where the guard decides.

### Fixed: the rule for databases nobody has any more also holds for an app's own access controllers
- 0.12.9 lets the relay pass over a database it does not have and nobody connected follows. That now covers databases with an access controller of their own (`/<type>/<cid>`, as deContact's address books have) as well. They are opened with their manifest and the block with the controller's rules, so the manifest alone no longer counts as having the database.
- What counts is a copy: the database is open, or a sync found entries in it (`DatabaseService.hasCopy()`; see the entries above for what changed after this one was written). Without one, and with no app connected that follows it, a database is passed over, or gives its place back within about a second. As before, that is no setback, and nothing is passed over when the relay cannot tell.
- The fast lane fetches the rules of such a controller together with the manifest. Until now it did so only for OrbitDB's own controllers, and logged `no /ipfs/ access controller to fetch` for the others. A peer can therefore open such a new database from the relay before its first sync, as it could the others.
- Tests: `mocha/abandoned-sync-slot.mjs` (with a running relay), `mocha/orbitdb-sync-queue.mjs` and `mocha/manifest-fast-lane.mjs`.

### Tests: a count of sighted relays depended on how busy the machine was
- `mocha/peer-relays.mjs` ("keeps a bounded number of sighted relays…") makes 260 keys while each sighting expires after 200 ms of real time. On a busy machine the first ones had expired before the last came in (`173 !== 256`). The test now holds the clock while the records come in and moves it on itself.

### Corrected: a size in the entry for 0.12.9
- The entry on `/health` gave 1990 bytes for what a dialing node receives. By the relay's own estimate it is 2974 (5490 less 34 heads protocols of 74 bytes), which is what a relay with 0.12.9 reports.

## v0.12.9

Three waits are gone that kept a database from reaching the relay although a connected app had it: two in how bitswap asks peers for blocks, one in the queue of databases to sync (#148). deContact had them fixed with pnpm patches (NiKrause/deContact#349), which only a relay installed from its repository gets. `/health` no longer counts heads protocols the relay keeps out of identify, so it stops warning about an identify size that was never reached (#147).

### Fixed: a want that came up while a new peer was being given the want list never reached that peer
- Bitswap gives a peer that connects its whole want list, and enters it among its peers once that send is through. What was wanted in between went to the other peers, and nothing sent it to the new one afterwards: when only that peer had the block, the want ended with its timeout, 30 s for a database OrbitDB opens.
- The relay's want list now sends such a peer what is missing as soon as it is entered (`sendLateWantsToNewPeer` in `src/services/bitswap-want-race.ts`). A block given up during that send and wanted again later is asked of the peer too.

### Fixed: one peer that no longer answered held back every want to all the others
- Bitswap waited until each round of wants was through to every peer before it sent the next. A send to a peer that is gone without a goodbye (a phone that fell asleep, a closed browser) ends after 10 s, and until then no other peer was asked for anything new.
- Each peer is now sent to by itself (`sendToEachPeerByItself`). A peer still being sent to is passed over and gets what came up meanwhile afterwards, so there is never more than one such send per peer: bitswap sends to at most 50 peers at a time, and one send per want would let a single silent peer take all of those places. A want given up on its way to a peer is cancelled there once it has arrived.
- Both changes are made only while bitswap's own methods have the shape they correct (`@helia/bitswap` 4.0.6 to 4.0.23). A bitswap fixed upstream, or patched as deContact's is, keeps its own.
- Tests: `mocha/bitswap-want-race.mjs`, "a want that comes up while a new peer is being given the list" and "a peer that no longer answers" (each shows the case as bitswap ships it, and with the change).

### Fixed: databases nobody has any more kept the others waiting
- The relay syncs two databases at a time. When whoever announced one left before the relay had its manifest, nobody could give it to the relay, but OrbitDB asked for it for 30 s all the same and the sync kept its place for about 35 s. A few visitors who only looked in kept everybody else's databases waiting.
- A database whose manifest is not on disk and whose topic no connected peer is subscribed to is now passed over when its turn comes. When its last subscriber leaves while it is being synced, its place is free again within about a second. Neither counts as a setback: there is no cooldown, and the next message or subscription syncs it at once.
- Nothing is passed over when the relay cannot tell: while a peer is connected whose subscriptions gossipsub refused to read, or with a pubsub that cannot name a topic's subscribers.
- Tests: `mocha/orbitdb-sync-queue.mjs`, "a database nobody connected has any more", and `mocha/abandoned-sync-slot.mjs` with a running relay (both fail without the fix; in the second, the next app's database is not held after 20 s).

### Fixed: `/health` counted heads protocols the relay does not announce
- `GET /health` sized `identify` with one `/orbitdb/heads/<address>` protocol per database, although the relay keeps those out of identify. Measured on a running 0.12.7 relay: `/health` said 49 protocols and 5490 of 8192 bytes, while a node that dialed it received 15 protocols, 2974 bytes by the same estimate. Each database added about 74 bytes, so after roughly 36 more `/health` would have said `overLimit: true` with nothing wrong.
- `protocolCount`, `estimatedBytes`, `ratio` and `overLimit` now cover what identify sends. `orbitdbHeadsProtocolCount` still gives the number of heads protocols the relay answers. `/health`, the `relay_identify_*` gauges and the warning in the log share one function (`summariseRelayIdentifyPayload` in `src/services/identify-payload.ts`); the gauges and the warning were already right.
- An app that mounts `createPinningHttpRequestHandler()` on its own libp2p node has to wrap `identify()` and `identifyPush()` with `withoutOrbitdbHeadsAnnouncements()`, as the README says, for these numbers to be true of it.
- Tests: `mocha/pinning-http.mjs` (fails without the fix).

## v0.12.8

The relay stops taking in new data when its disk is 90 % full, and an operator can remove one database and free its space, each step with a dry run, a job id and an audit record. Two steps of the storage plan: the global high-water mark of S5 and the operator part of S7 (#144). Media in entries that a sync brings in behind the newest one is pinned as well; until now the relay only saw the newest (#145).

### Added: a storage limit, on at 90 %
- When the disk holding the storage directory is 90 % used (as `df` counts it) or has fewer than `RELAY_STORAGE_MIN_FREE_BYTES` available, the relay accepts nothing new until usage is 2 points lower: no new database (syncs are refused, `POST /pinning/sync` answers `507 storage_full`), no new entry in a database it holds (OrbitDB's join is refused; the peer offers the head again later and the skipped entries come with it), no new media pin, and no new block by any other path (the Helia blockstore refuses blocks it does not have yet). What it holds is still served.
- `RELAY_STORAGE_HIGH_WATER_PERCENT` (`90`, `0` off), `RELAY_STORAGE_MIN_FREE_BYTES` (off), `RELAY_STORAGE_ADMISSION_INTERVAL_MS` (`30000`, `statfs` only). `/pinning/stats` `storageAdmission`, `relay_storage_admission_frozen`, `relay_storage_admission_refused_total{kind}`.
- **On a machine whose disk is already 90 % full every relay started there refuses everything new.** Set `RELAY_STORAGE_HIGH_WATER_PERCENT=0` there; the mocha suite does (`.mocharc.cjs`). Limits per database or per identity are not part of this.
- Tests: `mocha/storage-admission.mjs` (a running relay frozen and thawed with fake disk figures), `mocha/operator-admin-http.mjs` (`507`).

### Added: operator removal and GC
- `POST /admin/databases/<address>/unpin`: the database is refused from then on (stored, survives a restart; `POST /admin/databases/<address>/readmit` lifts it), closed whether or not somebody follows it, and its entries, manifest and the media only it refers to are unpinned; its inventory record goes. A database another kept database uses as its access controller is not removed. Kept: an access-controller database or `/ipfs/` block another kept database uses, media the entries of any other kept database refer to, writer identity blocks.
- `POST /admin/gc` deletes the blocks that lost their pin and that nothing kept uses (checked again under the blockstore's write lock), and the removed databases' OrbitDB directories. Helia's own `gc()` is not used: it would delete the access-controller and identity blocks the relay keeps unpinned.
- Both are dry runs unless the body says `"dryRun": false`, answer `202` with a job, and run one at a time. `GET /admin/jobs/<id>`, `GET /admin/jobs`. Every job is written to an audit record in the datastore when asked for and when finished, with who asked (never the token). `operator-write`, behind the operator gate.
- Shared media is found by reading the entries of every other kept database, not from the inventory: the relay learns media from OrbitDB's update events, and OrbitDB emits one only for the newest entry of a batch it joins, so the inventory does not know every database that refers to an image. The inventory now keeps all referrers it does see (`dbAddresses`), for the report.
- Not here: deletion by a database's owner, lease expiry, entry trimming, client-driven media pins (S6).
- Tests: `mocha/operator-jobs.mjs` (dry run changes nothing; unpin and GC with a shared access-controller block and an image another database refers to in an entry the inventory never saw; an `orbitdb` access-controller database goes with the one database reading it, and one another database reads is not removed; a removed database stays refused across a restart), `mocha/operator-admin-http.mjs`.

### Fixed: media in entries behind a joined head was never pinned
- An app wrote two entries to an `events` database before it connected to the relay: y1 with `imageCid`, then y2 without media. The relay synced and held the database, but never pinned y1's CID and did not attribute it to the database in its inventory. Seen while writing `mocha/operator-jobs.mjs`, where the CID was pinned only because a second database referred to it in its head entry.
- The relay learns media from OrbitDB `update` events (`watchDatabaseUpdates`, and the `updates` path of `syncAllOrbitDBRecordsWithResult`). OrbitDB (4.0.4) emits `update` only for the entry handed to `log.joinEntry`: the head. The entries that join fetches by walking `next` and `refs` are added to the log without an event, and the `db.all()` fallback runs only when no update arrived at all. So media in any entry of a batch but its head was never seen.
- The relay now collects each entry a join adds to the log, by wrapping `persist` on the log's entry storage, which OrbitDB's `addVerified` calls once per newly verified entry, after the access controller and signature checks (`watchJoinedEntries` in `src/services/database.ts`). They are read back and scanned for media in batches of 250 ms, 256 at a time, and once more before a database is closed. The work grows with the entries a join brought in, never with the size of the database: no `db.all()` per update.
- Tests: `mocha/joined-entry-media-pinning.mjs` (fails without the fix: the relay holds the database, and y1's CID is still not pinned after 60 s; with it, the CID is pinned and the database is among its referrers).

## v0.12.7

A relay reservation that an app renewed lasts its whole time again, also after the app was reloaded. Until now the relay could drop it early and answer `NO_RESERVATION`, while the app still showed itself as reachable (#142).

### Fixed: a renewed relay reservation ended early, and a reloaded app's by the timer of the one before
- The relay answered `NO_RESERVATION` for an app that was connected, held a reservation it had just renewed, and showed itself as reachable. Measured from outside on a relay with 0.12.4: an app that had been reloaded was reachable for about 5 minutes after each renewal and not for the next 10, over and over.
- `@libp2p/circuit-relay-v2` (4.2.9 to 4.2.22) times reservations with `retimeable-signal` 1.0.1. From the second renewal on, the timer of the renewal before keeps running (achingbrain/retimeable-signal#27) and ends the reservation 20 minutes after that one. The timer also deletes whatever reservation the peer has by then: since 0.11.0 the relay releases a reservation when its peer disconnects (#47), but left its timer running, so an app that came back under the same peer id lost its new reservation to it, and each later one to the timer before.
- Each reservation now has one timer of its own, which a renewal moves and which ends that reservation only (`withReservationTimers` in `src/services/reservation-timers.ts`). The release on disconnect stops it.
- Tests: `mocha/reservation-timers.mjs` (fails without the fix).

## v0.12.6

A sync that failed is run again while an app is still subscribed to its topic, the app answers that sync, and the failure pad's private projects ran into no longer happens. Two races that the faster answers brought up more often are fixed too: the relay's open of an access-controller database lost to OrbitDB's own open of it, and the on-demand heads exchange held a database without its access-controller database (#139).

### Fixed: a failed sync waited for the next message on its topic
- A sync ran only on a message or a subscription on the topic. When it failed, an app that had written everything before the relay looked sent neither again, and the relay never held its database, although the app stayed connected and subscribed. Seen in pad's browser suite (`e2e/private-project.spec.js`, `/pinning/has-entry` never true within 120 s): the relay's open of a private project's access-controller database failed with `LoadBlockFailedError` for the controller's `/ipfs/` block, and nothing tried again.
- `DatabaseService.syncAllOrbitDBRecords` logged the error and returned as if it had synced, so the sync queue could not tell. It now answers `false` for a pass that ran and failed.
- The queue runs such a sync again while an app (a connected peer that is not a known relay) is subscribed to the topic and the relay holds the database's manifest: after 5, 10, 20, 40 and 60 s, then it waits for a message or subscription as before. `RELAY_ORBITDB_SYNC_RETRY_MS` (first wait, `5000`) and `RELAY_ORBITDB_SYNC_RETRIES` (`5`, `0` switches it off). A message or subscription in the meantime still syncs at once. A sync that timed out keeps its cooldown and is not run again this way. `/pinning/stats` `syncQueue` has `retryingTopics`.
- Tests: `mocha/failed-sync-retry.mjs` (an app withholds the controller block until the relay's first sync has failed, then sends nothing on the topic; it needs this fix and the next one), and the rules in `mocha/orbitdb-sync-queue.mjs`. `mocha/storage-usage.mjs` reads `orbitdb_sync_total{status="failure"}` as a number: the counter is shared by the whole mocha run, and the old pattern (`[2-9]\d*`) took 10 to 19 for a failure.

### Fixed: an app ignored every later want for a block it once did not have
- Running the sync again was not enough: each retry asked the app for the controller block and never got it, although the app had it again. Bitswap never sends a cancel (`sendMessages` in `@helia/bitswap` 3.2.3 to 4.0.22 skips every entry marked `cancel`), so the app kept the relay's first want. A Helia peer that answered it with "don't have" marks it `haveBlock: false` and looks in its blockstore again only when a block is put there, and Helia's `put` (7.1.0) announces the block to bitswap before it stores it, so that look missed too. Every later want of the relay for the block met the old one and was not looked at, for as long as the connection lasted.
- The relay now cancels a want it gives up on at the peers it was sent to, and its next want is looked at afresh. The cancel goes out only when no other want of the relay waits for the block: bitswap shares one entry among them, and until now the first want to end (the fast lane's, after 5 s) cancelled the entry for the rest. A want that comes in just after its entry was cancelled is sent again instead of riding on it.
- Tests: `mocha/bitswap-want-race.mjs`, "a want that ends unanswered" (fails without the fix), and `mocha/failed-sync-retry.mjs`.

### Fixed: the relay's open of a database failed while OrbitDB opened it too
- OrbitDB (4.0.4) opens an `orbitdb` controller's database by itself, inside `open()` of each database that reads it, and remembers a database only once its open has finished. When the relay opened the controller database while OrbitDB was opening it for another database (for the on-demand heads exchange, say), both created its LevelDB, and the relay's open failed with `NotOpenError: Database failed to open` (`LEVEL_LOCKED`), and with it every sync that waited on that open. Seen in pad's CI run 50730027674 (04:48:34 UTC). In this branch's full mocha run, the first syncs in `mocha/shared-access-controller-release.mjs` failed 40 ms after they began, in four runs of seven (none of two on `main`: the want list now answers at once what used to wait, so the two opens meet more often). With this fix, the relay's open met the lock at that very moment, waited, and the syncs went through.
- The relay now opens it again while the lock is held: after 50 ms, doubling, for at most 5 s (`openLevelLockedAgain` in `src/services/database.ts`). Once OrbitDB's open has finished, it hands out the same database. Any other error is not tried again.
- Tests: `mocha/level-locked-open.mjs` (fails without the fix).

### Fixed: the on-demand heads exchange held a database without its access-controller database
- A sync pass holds a database open together with the database its `orbitdb` access controller reads. The on-demand heads handler held only the database. When it got there first, while the sync's open of the controller database was failing or still running, the relay held the database without its controller database: until a later sync pass held both, or for good when none came, since a failed sync is not run again for a database held open. `mocha/shared-access-controller-release.mjs` ("the relay does not hold the controller database open") and `mocha/shared-access-controller.mjs` ("the shared access-controller database is no longer held open", one run in five on `main` alone) failed on it now and then.
- The handler now holds the controller database first, then the database (`holdAccessControllerDatabaseOf` in `src/services/database.ts`). A controller database that cannot be opened is logged, and the database is held as before.
- Tests: `mocha/on-demand-hold.mjs` (fails without the fix).

### Fixed: a want that came in just after its block arrived waited for nothing
- Why the sync failed in pad: the relay asks for the same block from several places at once (fast lane, sync, on-demand heads exchange). Helia asks bitswap only when the block is not in the local blockstore, so a `get` that looked while the block was on its way reached bitswap's want list after the block had arrived and before it was stored. In `@helia/bitswap` 4.0.20 that want rode on the entry the arrival had marked `cancel` and was never sent, or, a few milliseconds later, was sent to a peer that does not send a block again within 5 s. It ended after OrbitDB's 30 s with "Want was aborted". In pad's CI logs the fast lane had stored that very block just before: 103 ms after first sight in run 50658843047, and in run 50730027674 the failing get ended exactly 30.0 s after the block arrived, while another open of the same database had succeeded 12 ms after it.
- The relay's want list keeps each block that answers a want for 10 s (at most 64 blocks, 8 MiB) and answers a want for it in that time with it (`src/services/bitswap-want-race.ts`). A block nobody asked for is not kept.
- Tests: `mocha/bitswap-want-race.mjs`, "a want that comes in just after its block arrived" (fails without the fix).

### Tests: two checks read a state a moment too early
- `mocha/unfollowed-databases-relay.mjs` ("closes them together once nobody follows them") read `stats.closedQuiet` as soon as `heldOpen` was 0. A close takes its group out of `heldOpen` when it begins and counts it when it has finished, after heads still in flight. The test now waits for the count too (`closed 0` in two runs of this branch, and the close finished a few seconds later).
- `mocha/peer-relay-replication.mjs` ("the first relay restarted…") read relay M's entries as soon as Carol had the changes. Carol's heads exchanges with M wait for M's open of the card and run the moment it is open, so she can have the changes a few hundred ms before M's sync receives them as an update and holds the card. The test now waits up to 30 s for M, as it already did for relay O (`0 !== 3` in two runs of this branch; M held the card 300 to 500 ms later).

## v0.12.5

A writer of type `did` passes only when the `did:key` its id names signed it; until now any id passed, and the relay kept entries under ids their writers did not hold (#137). The Aleph image runs the relay on IPv6, on its own address (#136).

### Security: a `did` identity passed with any id
- `@orbitdb/identity-provider-did` 1.0.2 returned `true` before its JWS check had finished, and never compared the key that signed with the identity's id. A writer of type `did` could therefore claim any id, the owner of a private database, a `did:nostr` or another `did:key` included, and the relay accepted, pinned and served its entries.
- The relay pins `@orbitdb/identity-provider-did` to `1.0.3-c9d7d4b.0`, which waits for the check and requires the signer to be the id (upstream orbitdb/orbitdb-identity-provider-did#6), and registers `did` with a guard of its own, `verifyDidIdentity`: only `did:key` ids, and an error is a refusal. The verification fallback uses the same guard.
- Test: `mocha/did-identity.mjs` (fails without the fix: the relay accepts each forged identity).

### Aleph image: the relay is on IPv6, on its own address
- The image is built and deployed with relay-button 0.13.3 (pinned to the commit of its tag; before: 0.13.0). The relay in it listens on IPv6 and announces the VM's IPv6 address on its own ports, the AutoTLS WebSocket among them, and its registration lists that address beside the others. Before, the image kept the relay off IPv6 (`RELAY_DISABLE_IPV6=1`), and a browser without IPv4 could reach it only through the 2n6.me name. A relay that runs already is unchanged until it is deployed again.
- Whether inbound IPv6 reaches the relay's ports depends on the node. `aleph-deploy.yml` takes `vm_announce_public_ipv6` (default on); switch it off for a node that drops it. A deploy cannot tell: GitHub runners have no IPv6, and the probe reports those addresses as not checked.
- A deploy waits until the 2n6.me gateway reports the VM's route as active before it probes the proxy address, and probes again what did not answer. Before, a run could be red although the relay answered on every other path.

## v0.12.4

The relay verifies and keeps entries written under a Nostr identity (#134). It no longer closes the access-controller database of a database it holds open when it lets go of another database that shares it (#132). The Aleph image now closes databases nobody follows after 10 minutes (#128).

- The relay verifies and keeps entries written under a Nostr identity (type `nostr`, `@le-space/orbitdb-identity-provider-nostr` 0.1.1): a key in a NIP-07 browser extension vouches for the browser's OrbitDB key with one signed statement. Until now OrbitDB on the relay threw on that type, and a database with such entries did not sync there. The relay accepts a statement for any app (`configureNostrIdentity({ anyApp: true })`; an embedder that wants fewer calls `configureNostrIdentity({ apps })` after the relay started); each app accepts only its own.
- `deploy/orbitdb-relay.env.example`, and so the Aleph image, sets `RELAY_HELD_OPEN_QUIET_MS=600000`: such a relay closes a database no connected app has followed or used for 10 minutes, and opens it again from disk when an app follows it. A relay set up from an older copy of the file is unchanged.

### Fixed: a released database closed the access-controller database of one held open
- OrbitDB closes the database of an `orbitdb` or `orbitdb-deferred` access controller together with each database that reads it, and every reader shares one instance of it. When two databases shared one and the relay closed one of them at the end of a sync that found nothing, or after an on-demand heads exchange (`releaseOpenDatabase`), the controller database closed under the other one, which stayed open. From then on that database's controller received no grants: an entry from a writer allowed after the close was refused.
- The relay now leaves such a controller database open (`closeReleasedDatabase`). A released database whose controller database another open database reads, is held open itself or is used by a running sync is closed without it; a released database that is itself the controller database of another open one is not closed, and goes with that one. The `orbitdb-deferred` controller has a `release()` that detaches its listeners from the shared database without closing it.
- Test: `mocha/shared-access-controller-release.mjs` (fails without the fix: the relay refuses the allowed writer's entry).

### Docs and tests
- `mocha/heads-framing-peers.mjs`: an app arriving with two heads delivers both to a relay that holds the database open. `mocha/shared-access-controller.mjs`: two databases that read one access-controller database both open on a fresh relay (#127). Both cover failures fixed in earlier releases.
- The docs say relay or node where they said server (#129).

## v0.12.3

Fixes to closing a database nobody connected follows (0.12.2), and much faster reopening (#125). Still off unless `RELAY_HELD_OPEN_QUIET_MS` or `RELAY_HELD_OPEN_MAX` is set. Who enabled it on 0.12.2 should update.

### Closing a database nobody connected follows: what 0.12.2 got wrong, and faster reopening
Still off unless `RELAY_HELD_OPEN_QUIET_MS` or `RELAY_HELD_OPEN_MAX` is set; a relay without them behaves as 0.12.1.
- A connected peer whose subscriptions the relay could not read (one message with more than gossipsub reads, `RELAY_PUBSUB_MAX_SUBSCRIPTIONS`) keeps every database open until it disconnects: what it follows is not known, and that is not taken for "not followed". In 0.12.2 such a peer's databases could be closed while it still followed them, and an entry it then wrote did not reach the relay. The tracker runs only when closing is on.
- A database whose access controller is an OrbitDB database is closed together with that database and every other open database that reads it, or not at all; the group counts as that many databases for the cap. In 0.12.2 such databases were never closed once two of them were open.
- An open of a database, or of one that reads the same access-controller database, reads the manifest first and waits for a running close of either to end; if the manifest cannot be read, it holds back every close until it is done.
- At a close, the messages on the topic that OrbitDB's Sync had queued but not started (which stopping it drops) are applied from the relay's own copy of the last minute's messages (at most 32 messages and 256 KiB per database).
- A closed database that is followed again is opened from disk and held open straight away (up to eight at a time, beside the sync queue; a sync from the queue if that fails), and its heads are published. Through the queue alone this took about 2.5 s a database, so 1,000 returning books took about 40 minutes; now 19 s in the load test. While it does not open, it is tried again after 1 s, 2 s, ... up to 5 min.
- A value of either setting that is not digits only (`10m`, `1e3`, `0.5`) is reported on stderr and leaves the setting off; the `heldOpen` option of an embedder throws a `TypeError` for a field that is not a whole number.
- `/pinning/stats` `heldOpen` has `peersWithUnreadableSubscriptions`.
- Load test: `bench/held-open-load.mjs`. The concept page has the measured figures: open files go down from 8,082 to 43 for 1,000 closed databases; resident memory does not reliably go down.

## v0.12.2

The relay can close a database that no connected app follows, after a quiet time (`RELAY_HELD_OPEN_QUIET_MS`) and above a cap (`RELAY_HELD_OPEN_MAX`). Off unless set: with neither variable a relay behaves as 0.12.1. A closed database stays on disk and is opened again when an app follows it.

### The relay can close a database nobody connected follows
- Off unless set. `RELAY_HELD_OPEN_QUIET_MS` closes a held-open database once nobody connected has followed it, and it has not been used, for that long. `RELAY_HELD_OPEN_MAX` holds at most that many databases open; above it the least recently used one that may be closed goes first. With neither set, nothing is closed and no timer runs.
- Closed is not deleted: entries, inventory record and media pins stay on disk, the relay leaves the database's topic, and the database is opened again when a connected app subscribes to the topic or dials its heads protocol. This is the state every database is in after a restart. Until now a relay held open every database it ever received an entry for.
- "Follows" means a connected peer that is not another relay is subscribed to the database's topic. A followed database is never closed, so the cap can be exceeded. A peer relay's subscription does not count, or two connected relays holding the same database would keep each other from ever closing it; a peer relay that subscribes still gets a database the relay holds on disk, as before.
- Nothing on its way is dropped at a close: not while a heads exchange, a join, a sync or a `/pinning/has-entry` scan is running or the database was used in the last 300 ms; followers are asked for again right before the close; OrbitDB's Sync is stopped first and the exchanges it had taken are finished; an open of the same database waits for the close to end. A database is not closed while its access-controller database is shared with another open database; the access-controller database goes with the one database that reads it.
- A closed database that is followed again is opened by the sync its follower's subscription queues, with its heads published afterwards; each look also queues that sync for a closed database that has a follower and is not open.
- `/pinning/stats` has `heldOpen` (`open`, `closedNow`, `closedQuiet`, `closedCap`, `reopened`); `/metrics` has `relay_held_open_databases`, `relay_held_open_closed_total{reason}` and `relay_held_open_reopened_total`.
- `POST /pinning/has-entry` for a database that is not open but held on disk (closed this way, or not opened since a restart) reads the entry from the local blockstore without opening the database: `source: "blockstore (database closed)"`, `hasEntry` true only if the entry is there and its log id is the database's address. Before, it answered `null`, `database-not-open`; that answer remains for a database the relay does not hold.
- Tests: `mocha/unfollowed-databases.mjs`, `mocha/unfollowed-databases-relay.mjs`. Docs: `docs/docusaurus/docs/concepts/closing-unfollowed-databases.md`.

## v0.12.1

The relay names itself and its version when a peer identifies it (#121), so an app can show which version a relay runs.

### The relay names its version when identified
- libp2p identify's `agentVersion` is now `orbitdb-relay/<version> node/<version>` (`relayUserAgent` in `src/config/libp2p.ts`), where it was libp2p's own `js-libp2p/<version> node/<version>`. An app that connects to a relay has it in its peer store after identify (metadata `AgentVersion`) and can show which version the relay runs.

### Tests
- `mocha/relay-user-agent.mjs`: the relay's libp2p config carries the agent version; an app that dials a node with it reads it from the `peer:identify` event and from its peer store.

## v0.12.0

Relays find each other on the pubsub discovery topic and dial AutoTLS addresses (#117, stage 1); many apps arriving at once no longer cost the relay books (#118, #119); `@helia/bitswap` 4.0.20.

**Behaviour change:** a relay with `RELAY_PEER_DISCOVERY` unset now dials the relays it sees on its discovery topic. `RELAY_PEER_DISCOVERY=off` keeps the earlier behaviour.

### Peer relays from the discovery topic
- A relay reads the signed `@libp2p/pubsub-peer-discovery` records on its discovery topics (`PUBSUB_TOPICS`, default `todo._peer-discovery._p2p._pubsub`) and dials the relays it sees there, sharing the `RELAY_PEER_MAX` places with the Aleph list. Until now it received those records too, whenever an app connected to two relays forwarded them, and libp2p put the other relay in its peer store; libp2p dials nobody it discovers, so the two were never connected unless an operator named one in `RELAY_PEERS`.
- `RELAY_PEER_DISCOVERY` is now a list: `pubsub` (the default when unset), `aleph`, `pubsub,aleph`, `off`. **Behaviour change:** a relay with nothing set now dials relays it sees on the topic; `RELAY_PEER_DISCOVERY=off` restores the earlier behaviour.
- A record counts only if gossipsub verified its signature and it carries its author's key; the relay's own is ignored. At most 256 sighted relays are kept, each forgotten `RELAY_PEER_SIGHTING_TTL_MS` (default 10 minutes) after its last record. A sighted relay keeps its place only if it announces `/orbitdb-relay/peer/1.0.0`; the circuit hop protocol is enough for named and listed relays only.
- `/pinning/stats` `peerRelays` has `sighted`.

### AutoTLS addresses are dialled
- The rule for addresses from an open source (the Aleph list, the discovery topic) also takes `/ip4|ip6/<ip>/tcp/<port>/tls/sni/<name>/ws/p2p/<peer id>` when `<name>` is `<ip>.<peer id>.libp2p.direct` for exactly that public IP and peer id, which is what relays behind AutoTLS announce. The WebSocket transport dials it as `wss://<name>:<port>`; `libp2p.direct` answers with the IP in the name, so the address dialled is the one checked. Other host names stay refused. With this, `RELAY_PEER_DISCOVERY=aleph` connects to today's deployed relays, which announce such an address and none other a server could dial.

### Tests
- `mocha/peer-relays.mjs`: discovery records (signature, author, topic, size, addresses), the bound and expiry of sighted relays, the shared places, the AutoTLS rule (with a deployed relay's address), `RELAY_PEER_DISCOVERY` as a list.
- `mocha/peer-relay-discovery.mjs`: three relays in their own processes and an app on the discovery topic connected to all three. The two that watch the topic connect; the one that does not dials nobody; a database only one of them holds reaches an app that reaches the other alone, while the app on the topic holds nothing of it.

### Many apps arriving at once
With ten apps that opened their books at the same moment, the relay missed one or two of the books in about half the runs of `bench/repro-concurrent-arrivals.mjs` (#118). Two causes, both fixed in the relay's own code; deContact patches the same in its install. Since then 43 of 44 runs synced every book within 3 s.
- **`@helia/bitswap` 4.0.20** (from 4.0.6), as deContact runs it. 4.0.9 stopped answering a peer's want through the networked blockstore; the relay had worked around that since #66 and keeps the workaround.
- **A want listens before it is sent.** Bitswap (up to 4.0.22) waited for a wanted block only after the want was sent, and a block that came back in between was dropped; the open then hung until the sync timeout, holding one of the two places of the sync queue. The relay replaces `addEntry` on its want list with the same steps in the other order (`src/services/bitswap-want-race.ts`), only while bitswap's own still sends first.
- **Heads exchanged with the peers subscribed before a database was opened.** The relay subscribes to a database's topic as soon as an app does and opens the database later in its queue. An app that dialled the heads exchange in between was refused and did not try again, and OrbitDB 4.0.4 starts no exchange with a peer subscribed before the open. Now, once the relay has opened a database, OrbitDB is handed a `subscription-change` for each peer subscribed to it, and exchanges with those it has not exchanged with yet (`withSubscriberExchange` in `src/services/orbitdb-replication-service.ts`).

### Tests
- `mocha/bitswap-want-race.mjs`: bitswap's own want list loses a block that arrives during the send and, changed by the relay, takes it, for a block and for a presence; a want still ends with its signal; a want list that listens first is left alone; the relay runs the change.
- `mocha/heads-exchange-on-open.mjs`: with OrbitDB as published, a node that subscribed before it opened a book never gets the entry of a writer that tried the exchange in between, and gets it once it exchanges with the subscribers; the listeners OrbitDB registered are the only ones handed the events; the relay calls it for every database it opens.

## v0.11.6

`@orbitdb/core` 4.0.4; heads that OrbitDB lost in the heads exchange now arrive; relays find each other and stop copying each other's databases; an unhandled promise rejection no longer ends the relay; deContact's access controller 0.1.1.

**Run the same `@orbitdb/core` in relay and app.** A relay on another version than the app can refuse valid entries or accept invalid ones (threat model, "Version drift"). deContact's app moves to 4.0.4 in its own change and ships with this release; update relay and app together.

### OrbitDB 4.0.4
- `@orbitdb/core` goes from `^4.0.2` to `4.0.4`, pinned exactly so that relay and app can name the same version. From 4.0.3: a `LastWriteWins` tie of equal clock id and time is broken by entry hash rather than by argument order, so every replica picks the same winner (a relay on 4.0.2 and an app on 4.0.4 can disagree on which of two such writes wins); `joinEntry` no longer fetches entries it already has; the heads exchange also runs on limited (relayed) connections. From 4.0.4: Helia 7 support, `@ipld/dag-cbor` 10 and `multiformats` 14 (the versions the relay already uses; OrbitDB no longer brings its own older copies, though `@ipld/dag-cbor` 9 and `multiformats` 13 stay in the tree through other packages), checks of the Helia node at start, Sync that starts only on a started node with pubsub and undoes a partial start, storages closed after a failed open, and in documents and keyvalue stores ids `0` and `''` and keys named like `Object.prototype` members.
- The relay's tests pass on 4.0.4 unchanged, apart from a stand-in libp2p in one unit test that now has to say it is started. The relay's Helia carries the dag-cbor codec and is started before OrbitDB, and the libp2p facade OrbitDB sees reports `started`.
- 4.0.4 does not have the heads framing below (orbitdb/orbitdb#1265 is open), so the relay keeps its own.

### Fixed: heads lost in OrbitDB's heads exchange
- OrbitDB (4.0.2 to 4.0.4) sends the heads of a log one after another on `/orbitdb/heads/<address>`, with nothing between them, and reads every stream chunk as exactly one head (orbitdb/orbitdb#1261). A log with two heads, as two people who wrote before they met have, often arrives as one chunk and fails with `CBOR decode error: too many terminals`; a head larger than the muxer's message, such as a contact card with a photo, arrives in several and fails with `not enough data for type`. Either way the heads were lost, and the exchange is not repeated.
- The relay now frames every heads stream it hands OrbitDB, received or dialled: the bytes are collected and passed on one CBOR item at a time, at most 4 MiB a head, and a stream that ends inside a head is reported as an error with the heads before it kept.
- Its cost is bounded. Time is linear in the bytes a stream delivers, however they are cut: the scan keeps its place between chunks and skips the contents of strings.
- A head must arrive within 30 s of waiting for it, or its stream is ended and what it held is given back at once. Only time spent waiting on the peer counts, not the time OrbitDB spends on the heads before it. A head of the largest size (4 MiB) needs about 140 KB/s; a card with a photo of a few hundred KB, about 10 KB/s.
- Memory: a stream gives back what it no longer needs once a head is complete. Its first 64 KiB come from a pool of 64 MiB for the whole process, the rest from a second pool of 64 MiB, and all streams of one remote peer hold at most 16 MiB. When a pool is full, a stream of the peer that holds the most of it gives way, and only to a peer that would then hold less; a peer that holds less than the others always gets its head in. What remains: peers that cooperate can keep out the heads of a peer that holds more than each of them, such as one sending a card with a large photo, by each holding a little less, for as long as they keep sending. OrbitDB does not retry a heads exchange that was refused or ended, so those heads stay out until the next exchange (a reconnect, a new subscription, a re-announce) or until a later change carries a newer head. It takes many connections that keep sending: about 64 MiB divided by what each holds, so hundreds to keep out heads of a few hundred KB, and tens for heads of 1 MB or more.
- Heads handlers take at most 4 streams per connection, database and direction (libp2p's defaults are 32 in and 64 out). Nothing changes on the wire, and an OrbitDB that splits heads itself (orbitdb/orbitdb#1265) gets one head per chunk from it.
- The same fix as deContact's patch of `@orbitdb/core` 4.0.2 (NiKrause/deContact#279), done in the relay's own code (`src/services/orbitdb-heads-framing.ts`): a pnpm patch would reach neither installs from npm nor the Aleph image, which installs without a `patches/` directory.
- The fix is on the relay's receiving side. An app on unpatched OrbitDB 4.0.4 or older that gets two heads from the relay still loses them; deContact's app carries the patch.
- Coverage: `mocha/heads-framing.mjs` (deContact's cases, against OrbitDB 4.0.4's own Sync) with timing and memory bounds, and `mocha/heads-framing-peers.mjs`: two peers write before they meet, one brings both heads to the relay and a third gets both from it; and a peer with two heads whose heads reach the relay only on the stream the relay dials. Without the fix the relay misses the entries in both.

### deContact's access controller 0.1.1
- `@le-space/orbitdb-access-controller-decontact` goes from `^0.1.0` to `^0.1.1`. An address book now takes writers of deContact's identity type only (`webauthn`, a passkey), the owner included: an entry written under any other identity type is refused by the relay as by the app. A book created with `deletes: 'invited'` also asks a contact's delete of their own card to carry the owner's invitation; no such book exists yet.
- The relay already registers the passkey identity provider, so books written by the app replicate as before. `mocha/decontact-access-controller.mjs` now writes with a software passkey, and checks that a `publickey` owner is refused.

### Peer relays: relays find each other, and do not copy each other
- Opt-in. `RELAY_PEERS` names relays to stay connected to; `RELAY_PEER_DISCOVERY=aleph` also takes up to `RELAY_PEER_MAX` (default 8) relays from the open list of announced relays on Aleph, chosen at random, public IP addresses only (no host names), never the relay itself. A list entry does nothing to a peer that is connected already. Relays on the list that announce TLS WebSocket addresses only, as today's deployments do, are not dialled: until they also announce an address a server dials by IP, `RELAY_PEERS` is the way that works. A relay that does not answer (connection, identify, gossipsub, is a relay) loses its place to another candidate and waits out a backoff; a lost one is dialled again. With nothing set, no relay is dialled.
- A relay announces `/orbitdb-relay/peer/1.0.0` in identify. A database that a peer relay is subscribed to is not taken because of that: held open, OrbitDB exchanges by itself; held on disk, it is opened and its heads are published so the peer gets it; not held, it is left alone. Until now two connected relays fetched every database of each other (`mocha/peer-relay-replication.mjs` shows it). A peer that does not announce the protocol is served as before. This half is on by default, also for a relay that dials nobody: two relays that were run as copies of each other stop copying after the upgrade. `RELAY_PEER_PROTOCOL=off` switches the announcement and the recognition off.
- An app that reaches one relay gets a database another relay holds, open or on disk after a restart, and later changes pass between the two.
- `/pinning/stats` has `peerRelays` (counts only).
- `RELAY_PUBSUB_MAX_SUBSCRIPTIONS` and `RELAY_PUBSUB_MAX_TOPIC_BYTES_PER_PEER` set gossipsub's bounds on what one peer may announce; unset, gossipsub's defaults stay. The second needs gossipsub 17 or later and has no effect with the gossipsub 16 this package installs.
- New dependency `@le-space/aleph-bootstrap` (`^0.13.0`, relay-button 0.13.0), loaded only when the Aleph list is switched on. 0.13.0 checks a registration before choosing it and can be told which owners to trust; it changes nothing in how the relay reads the list. Docs: `docs/docusaurus/docs/concepts/peer-relays.md`.

### A promise rejection nobody handled no longer ends the relay
- `startRelay()` listens for `unhandledRejection`: each one is counted in the new `relay_unhandled_rejections_total` and logged with its stack, at most one line per minute carrying the number it stands for. The listener is removed by `stop()`. New `src/services/unhandled-rejection-guard.ts`; its header says how this differs from an `uncaughtException` net, which the relay still does not have.
- What it does not do: the work whose promise rejected is not retried, and whatever it held is not cleaned up for it; a restart did that before. A synchronous exception still ends the process. The counter is registered again on each scrape, so a rejection counted while libp2p was starting keeps its count.
- The counter is the complete record; the log is a sample. A burst followed by quiet logs its first line only, and the number it stood for shows in the counter alone. Several relays in one process share one listener, so a rejection is counted once. While any relay in the process runs with `log`, the process keeps running, also for a relay started with `exit`: `exit` only means that relay adds no listener.
- `RELAY_UNHANDLED_REJECTIONS=exit` (or `startRelay({ unhandledRejections: 'exit' })`) keeps Node's default, the process ending; any other value keeps the relay running. Alert on the counter: a rejection that used to restart the relay is now only visible there and in the log.

### `startRelay()` returns the relay's handles
- The runtime now carries `libp2p`, `ipfs` (Helia) and `orbitdb` beside `stop()`, so an embedding application can, for example, `libp2p.handle()` a protocol of its own right after start. `ipfs` and `orbitdb` are `null` once the relay stopped. `orbitdbReplicationService` exposes `orbitdb` the same way. Additive; existing callers are unaffected.

### Fixed: `relay_storage_inventory_total` never had a value
- The gauges read the storage-usage snapshot, which carries no inventory summary, so `relay_storage_inventory_total` was registered but empty on every relay since 0.11.4. The unit test handed the gauges a hand-built snapshot with an `inventory` field and passed. The relay now merges `inventory.summary()` into what the gauges read, and the wiring test checks `/metrics` of a running relay instead (it fails without the fix).

### Deployments are recorded again
- A deploy of a published image from `aleph-deploy.yml` now records itself in the deployer address's list of successful deployments (`uc-go-peer-successful-deployments`), with `vm_name`, `deployed_at`, `rootfs_version` and `rootfs_item_hash`, so relay-button's "deploy the latest relay" finds it. Before, a deploy recorded itself only together with pruning, and deploys were run without it, so the newest record was from 17 November.
- Pruning is gone from this workflow: the `retain_successful_deployments` input is removed, and a dispatch records and removes nothing. Pruning kept the N newest records of the deployer address whatever their `vm_name`, and for every other recorded instance erased the VM on its CRN and forgot the instance and its rootfs and site items, other relays included; a mistaken number could not be undone.
- The record is a read, change and write of one aggregate: if the API answers "not found" for it at that moment, or two deploys record at the same time, earlier records can be dropped. No VM is touched by that.
- With nothing trimmed, the record grows with every deploy (about 0.4 KB each); it will need trimming per `vm_name` in relay-button some day.
- Keep the deployer address of orbitdb-relay separate from any address whose deploys prune, for example with relay-button's own workflows set to a number above 0: their pruning would erase this relay's VMs.
- A deploy of an existing image (`rootfs_item_hash` given, no publish) is still not recorded; that condition is in relay-button's reusable workflow.
- `aleph-retention.yml`, which only removes deployments, now runs only with a number of 1 or more (no default) and the typed confirmation `erase other deployments`; it keeps the N newest records of the deployer address whatever their `vm_name`, and for every other recorded instance erases the VM on its CRN and then forgets it, other relays included. That cannot be undone. Before, it ran with a default of 1, and 0 would have removed every recorded instance, the newest included.
- The Aleph image is built with relay-button 0.13.0 (pinned to the commit of its tag). Over the commit used before it adds that a registration also lists the relay's plain TCP and QUIC addresses for servers; the build, deploy and recording steps are unchanged.

### Docs and tests
- New concept page: a threat model, for people whose app uses a relay and for people who run one (`docs/docusaurus/docs/concepts/threat-model.md`).
- A paper concept for paid pinning over Lightning (`docs/internal/concept-paid-pinning-lightning.md`): any Lightning wallet pays, credit per owner DID. Nothing of it is built.
- `blockstore-core` and `datastore-core` are declared as dev dependencies; two test files import them, and `pnpm test` stopped at load on a fresh install.

## v0.11.5

Two additions to `/metrics` for a dashboard: the host the relay runs on, and the sync counters that were never actually exported.

### Host memory and load
- New gauges `relay_host_memory_bytes{kind="total"|"available"}`, `relay_host_load_average{period="1m"|"5m"|"15m"}` and `relay_host_cpus`. Until now `/metrics` described only the relay process (`process_resident_memory_bytes`), which cannot answer whether a 2 GB VM is full: Caddy, the page cache and the bootstrap refresher share it.
- `available` is `os.freemem()`, which libuv reads from `MemAvailable` on Linux (checked on the production VM against `/proc/meminfo`): memory a new allocation gets without swapping, page cache included. `MemFree` alone would look alarming on any healthy Linux host.
- Read from the kernel on each scrape: three cheap calls, no directory walk.

### Fixed: `orbitdb_sync_*` never reached `/metrics`
- `orbitdb_sync_total`, `orbitdb_sync_duration_seconds` and `relay_inbound_rejected_missing_orbitdb_heads_total` were registered at import, and `@libp2p/prometheus-metrics` clears the registry while libp2p starts. So every relay counted its failed syncs and never exported them — which is why the 42 % failure rate in S4 had no timeline. They are now re-registered on the scrape; the metric objects survive the clear, so counts from before it are kept.

### Fixed: trusted publishing never actually ran
- The first dispatches after the trusted publisher was configured on npmjs.com all failed, and each failure looked like a different problem. What they had in common: npm never obtained a credential from the OIDC exchange.
- `actions/setup-node` with `registry-url` writes `//registry.npmjs.org/:_authToken=${NODE_AUTH_TOKEN}` into an `.npmrc` **and** exports its own placeholder `NODE_AUTH_TOKEN=XXXXX-XXXXX-XXXXX-XXXXX`. npm authenticated with the placeholder, and the registry answered `E404 Not Found - PUT https://registry.npmjs.org/orbitdb-relay` — which reads like a missing package rather than a bad credential. The provenance statement is signed and written to the Sigstore transparency log *before* the PUT, so the run looked like it had reached the registry on good credentials and been refused by the publisher configuration.
- Removing `registry-url` did not fix it and made it worse in an instructive way: npm then stopped at `ENEEDAUTH` without attempting an exchange at all, and never got as far as provenance. npm runs the OIDC exchange only for a registry it has configured.
- So both are needed: `registry-url` stays, and `NODE_AUTH_TOKEN` is cleared on the publish step, which leaves npm with a configured registry and no credential — the state in which it exchanges the workflow's `id-token: write` credential for a short-lived publish token. The reasoning is in the workflow, with the run ids, so neither half gets removed as redundant.
- `npm publish` now runs with `--loglevel verbose`, and a step prints the preconditions (npm version, the `.npmrc`, the configured registry, whether the OIDC request URL exists). The exchange is otherwise invisible: all three failures had to be diagnosed from what npm did *not* say.

## v0.11.4

The relay can finally say how much it holds, and the plan it is following now allows that to be deleted. No behaviour change for existing clients: the new figures ride on `/pinning/stats`, the new listings are operator-only, and nothing is unpinned or released yet.

### Storage read endpoints and metrics (S3)
- `GET /pinning/stats` now also reports **what the relay holds and how big it is**: directory sizes for the Helia blockstore, the LevelDB datastore and the OrbitDB directory, filesystem total/free/available, the persistent inventory summary, and pin counts.
- `pins` keeps four claims apart instead of adding them up: `syncHistory` (this process), `heldOpen`/`openDatabases` (handles open now), `inventory*` (the durable record) and `heliaPinned` (Helia's pin set, the only one on disk). A relay that has just restarted reports `0, 0, 0, 120, 4213`, and that is correct — reading any single one as "what the relay holds" is what made `totalPinned` useless as a storage figure.
- New `GET /pinning/inventory/databases` and `GET /pinning/inventory/media` (`operator-read`, `cursor`/`limit`) serve the inventory records themselves; media records carry `pinnedInProcess`, reconciled against this process's pin set, so a CID the inventory calls pinned but Helia has lost is visible.
- **No measurement on the request.** New `src/services/storage-usage.ts` walks the directories on an interval (`RELAY_STORAGE_USAGE_TTL_MS`, default 5 min) and both `/pinning/stats` and `/metrics` only read its cache. A directory walk over the blockstore is thousands of `lstat` calls; refreshing it per request would make these the most expensive routes on the relay and hand anyone who can reach them a way to load the box by polling. Concurrent refreshes share one walk, and a stale snapshot is served with `stale: true` and `ageMs` rather than making the caller wait.
- The storage root is walked with the three measured subtrees excluded and reported as `other`, rather than measured whole: it contains them, so measuring it whole would double every `lstat` call for a figure that overlaps the others. Anything unexpected under the storage directory still shows up, and each byte is counted exactly once.
- Honest nulls throughout: a directory that could not be read reports `bytes: null` with the error, never `0` — a figure nobody could measure and an empty directory must not look the same to whoever is about to pick a quota from it. `truncated: true` marks a walk that hit its entry budget, so the number is a lower bound. Symlinks are counted as the link and never followed, so a link out of the blockstore cannot attribute someone else's bytes to the relay and a link back in cannot double-count.
- `durationMs` reports what the measurement itself cost. That figure is one of S4's answers: the question is whether this is affordable on a 2 GB Aleph VM, and guessing it would defeat the purpose.
- Prometheus gauges from the same cache: `relay_storage_bytes{directory}`, `relay_disk_bytes{kind}`, `relay_pins_total{class}`, `relay_storage_inventory_total{kind}`, `relay_storage_snapshot_timestamp_seconds`, `relay_storage_measure_duration_seconds`. Unmeasurable figures are left unset and label sets are cleared each scrape, so a directory that stops being measurable stops being reported instead of showing its last known size forever. Staleness is a **timestamp**, not an age, so `time() - metric` keeps rising on its own once measurement stops — an age gauge freezes at the last value, which is the one case it exists to make visible.
- Still **no `/admin/` route**. The relay has none; the class exists only so the first one cannot be added ungated, and that first one is the unpin of S7.
- Coverage: `mocha/storage-usage.mjs` (17 cases — nested sizes, symlinks, the entry budget, unreadable directories, `statfs`, the cache's staleness and single-walk guarantees, a re-entrant read from `readPinCounts`, and the gauges' unset/reset behaviour), new cases in `mocha/pinning-http.mjs` (the listings, `503` vs `501` vs `404`) and `mocha/operator-auth.mjs` (the route class), plus a wiring case in `mocha/storage-inventory-wiring.mjs` that asserts a running relay measures its own files and that two `getStats()` calls share one snapshot.
- Third step of `docs/internal/implementation-plan-storage-inventory-and-retention.md`; refs #11.

### Decided: deletion is wanted, per database
- The plan's blocking product question ("presence versus history") is answered in `docs/internal/implementation-plan-storage-inventory-and-retention.md`: deletion must be possible, and the choice between keeping the full entry chain and keeping only current state becomes a `retain` field on the lease, per database, rather than one global policy. S4 now measures what each mode costs instead of deciding which one we sell.
- The plan separates three operations that were conflated: an owner deleting their own database (nothing blocks its design), a lease expiring or an operator dropping a database pinned for others (needs the audit trail and dry run), and trimming entries of a database the relay keeps (the only one that changes a promise). S7 is restated accordingly.
- Also recorded: who may *ask* for a deletion. `RELAY_OPERATOR_TOKEN` authorizes us, not a user against their own database. The recommendation is a request signed by an identity the database's own access controller admits — the relay already verifies those (`src/access/shared.ts`) and holds the controller open for every database it pins. The libp2p protocol of #61 is the right transport but authenticates a peer id, not ownership. UCAN is not in the plan and nothing here uses it; it buys delegation to a third party without the owner online, and if we want that it should replace the `Grant` sketch rather than sit beside it, since a UCAN already *is* a capability with an expiry.

## v0.11.3

Two security fixes for the public relay: one malformed WebSocket frame no longer stops it, and the routes that report what it holds answer the operator only. Also an inventory of what the relay holds that survives a restart.

### Security: an unmasked WebSocket frame no longer stops the relay
- An inbound frame `ws` refuses to parse — one a client sent unmasked, an invalid opcode, a reserved bit — is reported by emitting `'error'` on the `ws` `WebSocket`, a Node `EventEmitter`. `@libp2p/websockets` subscribes to `close` and `message` through the DOM-style API and never to `error`, so Node rethrew it and the process exited: `RangeError: Invalid WebSocket frame: MASK must be set` (`WS_ERR_EXPECTED_MASK`). Two bytes from anybody who can reach the WebSocket port, before any authentication — an unauthenticated remote denial of service for every other user. The live public relay died this way three times.
- New `src/services/websocket-error-guard.ts`: `guardWebSocketProtocolErrors` wraps the listeners' `WebSocketServer.handleUpgrade` — the one place every upgrade passes, plain or TLS, also after AutoTLS replaced the HTTPS server — and attaches an `'error'` handler to each socket it hands out. `ws` has already begun the 1002 close by then, so the handler leaves that handshake alone and only terminates a socket some other error left open. It composes with the per-client limiter's wrap of the same method in either order.
- Deliberately **not** a `process.on('uncaughtException')` net: that would also swallow genuine bugs elsewhere in the relay and leave it running in a state nobody checked. What the catch-all would have covered is made visible instead — the guard reports how many listeners it reached, and the relay warns at startup when a `/ws` listener exists that it did not.
- Refusals are logged at most one line per minute, carrying the number of refusals that line stands for, so a flood is visible in the journal without flooding it, and counted in `relay_websocket_protocol_errors_total{code}` whether logged or not. That counter registers on first use, because `@libp2p/prometheus-metrics` calls `register.clear()` while libp2p starts and drops anything registered at import time.
- Coverage in `mocha/websocket-frame-errors.mjs`: the relay runs as a child process, a raw TCP connection completes the HTTP upgrade and sends an unmasked frame, and the test asserts that connection closed while the child still runs and still serves `/health` — checked to fail with the journal's `RangeError` when the guard is removed. Plus a 25-frame flood, a well-formed masked frame, and the reporter's flood control.

### Security: an operator gate on the routes that report what the relay holds
- HTTP routes now have **classes** (`src/config/operator-auth-env.ts`): `public` (`/health`, `/multiaddrs`), `app` (`/pinning/sync`, `/pinning/has-entry`, `/ipfs/…`, and `/pinning/databases?address=…`), `operator-read` (`/metrics`, `/pinning/stats`, the unfiltered `/pinning/databases`) and `operator-write` (`/admin/…`, none yet). An unrecognised path is `operator-read`, so a route added later cannot become public by being forgotten.
- Operator routes answer **local callers only** while no token is set, which needs no configuration for a single-host deployment: a local Prometheus scrape and an operator `curl` both arrive on loopback. `RELAY_OPERATOR_TOKEN` requires `Authorization: Bearer …` from everybody instead; with `RELAY_OPERATOR_TRUST_LOOPBACK=1`, from remote callers only. The relay logs which of the three states it is in at startup.
- Refusals: `401 operator_auth_required` with a `WWW-Authenticate` header, `403 operator_auth_invalid`, `403 operator_route_local_only`. A switched-off route still answers `404 route_disabled` first, so it looks absent to everybody.
- "Local" is a loopback socket with **no `X-Forwarded-For`**. The header decides by presence only: a proxy sets it, a caller cannot remove the one a proxy added, and adding it only loses privilege. The per-client limiter reads the header's *value* to charge the real client, which is forgeable and must never decide authorization.
- `/multiaddrs` stays public. It is how `relay-button` and the deploy probes find where a relay is reachable, and the addresses are already announced over identify and published to Aleph.
- `app` routes are untouched, so existing clients keep working; admission control for them is #11 Phase 2.
- Coverage in `mocha/operator-auth.mjs` (24 cases): the class table, the three configuration states, the refusal contract over a real socket, that a forwarded-for header cannot buy access, and that a request forwarded over loopback cannot either.
- **Fixed before release:** the gate first judged a caller by `socket.remoteAddress` alone. `relay-button`'s image proxies `/metrics` and `/pinning/*` through a Caddy on the relay's own host, so every caller on the internet arrived on loopback and the no-token default served `/metrics`, `/pinning/stats` and the unfiltered listing to all of them. The caveat was documented but the deployment it describes sets no token, so the gate was inert exactly where it was needed. The default is now safe without configuration.
- First step of `docs/internal/implementation-plan-storage-inventory-and-retention.md`; refs #11.

### A restart-proof inventory of what the relay holds
- New `src/services/storage-inventory.ts`: a record per database the relay has worked for (address, first seen, last access, origin, entry count, media count) and per media CID (first seen, pinned at, which database referenced it), kept in the existing LevelDB datastore under `/le-space/relay/inventory/...`.
- Why this before any retention rule: the relay pins everything and releases nothing. `@orbitdb/core` pins entries (`database.js:100`) and manifests (`manifest-store.js:20`) by default, its `del()` and `clear()` are empty functions, there is no `pins.rm` in either codebase, and `helia.gc()` collects only *unpinned* blocks. Before that can be given a rule, the relay has to be able to say what it holds — and `pinnedDatabasesByAddress`/`pinnedImageCids` are a sync history of the current process that vanishes on restart.
- It **records only**: no deletion, no unpinning, no quota, no enforcement. It also records only databases the relay actually works for, never every `/orbitdb/` topic it observes — pubsub sightings are untrusted input, and a record per sighting would be the unbounded growth this is meant to measure.
- Reads come from an in-memory cache. Writes are coalesced and flushed every 5 s, and on shutdown before the relay closes the datastore; `lastAccessAt` changes on every sync, so writing it through would make the inventory the relay's busiest disk user. A failed flush keeps the records pending for the next pass instead of losing them, and an unreadable record on disk is skipped with a log line rather than stopping startup.
- `origin` is first-write-wins: `POST /pinning/sync` records the address before syncing it, so an explicit request keeps its own origin and anything else reaching a sync proof is attributed to passive `pubsub` discovery.
- `DatabaseService.inventory` is optional, so embedders constructing a `DatabaseService` directly are unaffected.
- Coverage: `mocha/storage-inventory.mjs` (14 cases — first-seen versus last-access, origin precedence, an empty scan not erasing a positive entry count, one key per address including slashes, skipping a corrupt record, retrying a failed write, pagination) and `mocha/storage-inventory-wiring.mjs` (a running relay records a pubsub-discovered database and its pinned media, and still knows both after a restart; checked to fail when the wiring is removed).
- Step S2 of `docs/internal/implementation-plan-storage-inventory-and-retention.md`; refs #11.

## v0.11.2

The security release for the relay's HTTP API ([GHSA-jm66-q5wm-qf72](https://github.com/NiKrause/orbitdb-relay/security/advisories/GHSA-jm66-q5wm-qf72)), and the move to `@orbitdb/core` 4.0.2.

### OrbitDB 4.0.2
- `@orbitdb/core` goes from `^4.0.0` to `^4.0.2`. Entries the relay replicates and pins are verified by 4.0.2.
- 4.0.2 brings along what 4.0.1 changed in OrbitDB's own dependencies, among them `p-queue` 10, which needs Node 22 or later, as the relay already does.
- OrbitDB's verified-identity cache is keyed by the identity's hash from 4.0.2 on, so two identity documents of one passkey verify with plain OrbitDB too (orbitdb/orbitdb#1258). The relay keeps wrapping its identities with `withoutStaleIdentityCache`, which is now redundant but harmless; `mocha/webauthn-identity-proofs.mjs` checks the plain case as well.

### Security: HTTP API exposure
- The plain HTTP server (`METRICS_PORT`) now binds to `127.0.0.1` by default. Set `METRICS_HOST` (for example `0.0.0.0` in a container) to listen elsewhere; the Docker Compose example does.
- The full database listing (`GET /pinning/databases` without an `address`/`dbAddress` filter) is off by default and answers `404 route_disabled`; `RELAY_PINNING_LIST_ALL=1` turns it on. Lookups of one address are unchanged.
- `POST /pinning/sync`, `POST /pinning/has-entry` and `GET /ipfs/…` can each be switched off (`RELAY_PINNING_SYNC`, `RELAY_PINNING_HAS_ENTRY`, `RELAY_IPFS_GATEWAY`); embedded consumers pass the same switches as the `routes` option.

## v0.11.1

The security release for the passkey identity provider. With 0.11.0, it is also the first Aleph image since 0.10.11 with `@libp2p/crypto` 5.1.22 ([GHSA-rvfr-cqwq-rc4j](https://github.com/advisories/GHSA-rvfr-cqwq-rc4j), #79).

### Security: passkey identity provider 0.14.0
- `@le-space/orbitdb-identity-provider-webauthn-did` goes from `^0.5.4` to `^0.14.0`, the security release for [GHSA-7j39-c465-x35x](https://github.com/Le-Space/orbitdb-identity-provider-webauthn-did/security/advisories/GHSA-7j39-c465-x35x). 0.14.0 gives new passkey identities a proof in a new format that 0.13.0 and older cannot verify, so relays have to run it before devices create such identities.
- The relay verifies both formats: the new one, and the first one that existing identities and their history carry. It keeps the provider's default (`acceptLegacyProofs` unset), which accepts the first format with one console notice per process.
- The relay's identities are wrapped with the provider's `withoutStaleIdentityCache`, so another identity document of the same passkey (another session, a restore, a move to a new-format proof) verifies instead of being refused by OrbitDB's cache (orbitdb/orbitdb#1258).
- The `todo-delegation` access controller and `verifyDelegationWriterIdentity` are now part of the relay (`src/access/delegated-todo-access-controller.ts`, `src/access/shared.ts`), taken from `@le-space/orbitdb-access-controller-delegated-todo` 0.1.0 with the same rules. That package's peer dependencies (provider `^0.2.10`, `@orbitdb/core` `^3`) kept the vulnerable provider in the relay's tree; the dependency and its `pnpm.peerDependencyRules` are gone, and only provider 0.14.0 remains.
- Coverage in `mocha/webauthn-identity-proofs.mjs`: identities in both formats, made by provider 0.14.0 with a software passkey, through the relay's identities, the `todo-delegation` controller and replication to a relay.

## v0.11.0

First npm release since 0.10.11; it also carries what was tagged as 0.10.12 but never published.

### Apps' own access controllers
- Added `RELAY_ACCESS_CONTROLLERS` and an `accessControllers` option (`startRelay`, `orbitdbReplicationService`) to register an app's own OrbitDB access controllers next to the built-in ones, so the relay can replicate databases that use them. Modules are loaded from local paths or installed packages only; a configured type cannot replace a built-in one. (#84)
- Depends on `@le-space/orbitdb-access-controller-decontact`; `deploy/orbitdb-relay.env.example` (and so the Aleph image) names it in `RELAY_ACCESS_CONTROLLERS`, so the relay replicates deContact address books. (#85)

### Limits and fixes
- Limits per client by its own IP, also behind the proxy on the same machine (`X-Forwarded-For`, taken from a loopback peer only): new and open WebSocket connections, and the HTTP routes that do work on request (`/pinning/sync`, `/pinning/has-entry`, `/ipfs/*`), answered `429` over them. libp2p's limits per host, which behind the proxy count all browsers as one, are raised and configurable (`src/services/client-limits.ts`, environment variables in the reference). (#81)
- A circuit relay reservation is released when its peer disconnects, instead of staying for its whole TTL (#47).
- Coverage in `mocha/client-limits.mjs`.
- A database is no longer closed while heads for it are still being received (#82).
- Per-database `/orbitdb/heads/*` protocols are answered on demand without being announced in Identify, which keeps the Identify message small (#83).

## v0.10.0

Minor milestone consolidating the 0.9.x line (cross-network replication reliability, libp2p 3 / Helia + gossipsub 16.0.5, and the Aleph rootfs build/deploy pipeline) — see the GitHub release notes for the full rollup since v0.9.0.

- Added a `version` field to `GET /health` and `GET /multiaddrs`, embedded at build time from `package.json` via `scripts/write-version.mjs` → `src/version.ts`, so clients (e.g. simple-todo) can display which relay build they are connected to (#18).
- Documented the new field in `docs/http-api.md` and added regression coverage in `mocha/pinning-http.mjs`.

## v0.9.7

- Retained an in-memory OrbitDB database-topic-to-peer directory from native libp2p `subscription-change` events.
- Added a targeted reconnect of known database subscribers for explicit fresh `/pinning/sync` recovery after the OrbitDB heads topology is registered.
- Kept normal pubsub-triggered replication non-disruptive; reconnect behavior is limited to explicit recovery.
- Added regression coverage for peer-hint deduplication and recovery reconnect behavior.
- Verified the full 28-test suite and a cross-provider GitHub Actions + TestingBot run where the relay recovered Bob's exact record and advanced its snapshot from one to two entries.

### Release note

This patch fixes a cross-network store-and-forward gap in explicit OrbitDB synchronization. The relay still uses OrbitDB's native heads and block exchange; the new directory stores discovery hints only and introduces no application-specific data protocol. Fully passive writer-to-relay convergence remains follow-up work.

## v0.9.0

- Added `connectivityDebugProtocolsService()` as an opt-in embeddable libp2p service for the versioned `/connectivity-echo/1.0.0` and `/connectivity-bulk/1.0.0` debug protocols.
- Added reusable PinningHttp exports so embedded consumers can reuse `/health`, `/multiaddrs`, `/pinning/*`, and `/ipfs/*` without copying relay-local HTTP code.
- Moved shared route behavior into `createPinningHttpRequestHandler()` and `PinningHttpServer`, and updated the relay runtime to use that shared implementation.
- Added configurable `/ipfs/*` gateway fallback so the default runtime serves pinned content first and then falls back to Helia network retrieval when content is not pinned locally.
- Added upstream test coverage for the new debug-protocol service export and the shared PinningHttp handler error/fallback behavior.
- Verified with `pnpm test`, plus downstream `helia-connectivity-lab` build, PWA check, and the key Playwright relay replication scenario.

### Release note

This is a minor release that expands `orbitdb-relay` from a reusable OrbitDB replication service into a more complete embeddable relay toolkit. Consumers can now opt into shared debug protocols, reuse the standard pinning and IPFS HTTP surface directly, and rely on the same pinned-first gateway semantics used by the full relay runtime.

## v0.8.0

- Switched repository and GitHub Actions installs from `npm` to `pnpm`, including lockfile-based CI setup and pinned package-manager metadata.
- Added the missing direct dependencies `interface-blockstore` and `@multiformats/multiaddr`, which `pnpm` correctly requires because the code and integration tests import them directly.
- Added optional libp2p QUIC transport support, including `RELAY_QUIC_PORT`, `RELAY_DISABLE_QUIC`, and updated Nym/VPN-facing port documentation and examples.
- Added on-demand OrbitDB heads protocol support for known replicated databases so the relay can serve heads when the protocol is requested dynamically.
- Updated the replication and media integration tests for the new transport settings, while preserving fast update-driven pinning without forcing an eager `db.all()` scan.
- Verified with `pnpm test` locally and green GitHub Actions runs for the build matrix and relay media integration workflow.

### Release note

This is a minor release focused on release reliability and replication connectivity. The project now uses `pnpm` consistently in local development and GitHub Actions, declares the direct dependencies required for strict installs, adds optional QUIC transport support, and improves OrbitDB heads replication behavior without regressing fast update-event media pinning.

## v0.7.1

- Added non-fatal OrbitDB database error handlers so emitted `error` events are logged with database context instead of surfacing as unhandled runtime failures during sync.
- Keeps the `0.7.0` libp2p replication-service release intact while addressing follow-up operational stability seen after publishing.
- Verified with `npm test` and `npm pack --dry-run`.

### Release note

This is a patch release for the `0.7.x` line. It keeps the new embeddable libp2p OrbitDB replication service from `0.7.0`, while hardening the relay against non-fatal OrbitDB sync errors by logging them with enough context to debug production issues safely.

## v0.7.0

- Exported `orbitdbReplicationService()` so OrbitDB replication and Helia-backed pinning can be mounted directly inside any libp2p node.
- Refactored `startRelay()` to use the shared replication service internally, keeping the CLI-compatible relay runtime while exposing the service as a library feature.
- Added integration coverage for the direct libp2p-service mount path and for importing the package from a separate consumer project.
- Documented library usage in `README.md` and added `docs/libp2p-service.md`, which is now included in the published package.
- Added optional inbound Identify filtering for peers that do not advertise `/orbitdb/heads/*`, plus metrics and env docs for that behavior.

### Release note

This is a feature release that turns the relay’s OrbitDB replication logic into a reusable libp2p service. Consumers can now embed the replication and pinning behavior in their own libp2p nodes without giving up the existing CLI and `startRelay()` workflow.

## v0.6.4

- Updated `@chainsafe/libp2p-gossipsub` from `14.1.1` to `14.1.2`.
- Updated `@le-space/orbitdb-identity-provider-webauthn-did` from `^0.2.10` to `^0.2.13`.
- Aligned the dependency specifier in `pnpm-lock.yaml` with the package manifest.
- Verified the project with `npm test`; the full suite passed locally, including relay integration coverage.

### Release note

This is a low-risk patch release focused on dependency maintenance. The updated WebAuthn OrbitDB identity provider includes hybrid verification fixes for mixed varsig and default OrbitDB/WebAuthn verification paths, and gossipsub is aligned with the current package set used by the project.
