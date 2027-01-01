/**
 * Relay / pinner OrbitDB layer.
 *
 * {@link DatabaseService} is the relay's entire OrbitDB surface. Browsers in
 * the todo app come and go, so they hand their databases to this always-on
 * relay to keep them replicated and their referenced media pinned. For each
 * database the relay is asked about, this service:
 *   - opens and retains the OrbitDB instance (and its access-controller DB),
 *   - runs a sync / heads-exchange pass that pulls the writer's entries into
 *     the relay's local IPFS/LevelDB store,
 *   - snapshots the resulting local state as a replication proof,
 *   - pins any media CIDs (images, profile pictures, generic content CIDs)
 *     referenced by the synced records, and
 *   - re-announces the freshly synced heads so other subscribed browsers
 *     actually converge.
 * It also serves the pinning HTTP API and an on-demand libp2p heads protocol,
 * registers the custom access controllers / identity providers the app needs,
 * and records sync/replication metrics.
 *
 * Features implemented here:
 *   - Database open with in-flight de-duplication ({@link DatabaseService.openDatabase},
 *     {@link DatabaseService.retainOpenDatabase}/{@link DatabaseService.releaseOpenDatabase}
 *     reference-count opens) and per-address sync de-duplication with coalescing
 *     and an explicit "wait then run fresh" path
 *     ({@link DatabaseService.syncAllOrbitDBRecordsWithResult}).
 *   - Access-controller registration in {@link DatabaseService.initialize}:
 *     the built-in `orbitdb` controller from @orbitdb/core plus the local
 *     `ipfs` ({@link IPFSAccessController}), `orbitdb-deferred`
 *     ({@link DeferredOrbitDBAccessController}) and `todo-delegation`
 *     ({@link DelegatedTodoAccessController}, the rules of simple-todo's delegated
 *     lists) controllers.
 *   - Identity-provider registration: `publickey` (built into @orbitdb/core),
 *     `did`, `webauthn`, `webauthn-varsig` and `nostr`, plus a relay-side
 *     identity verification fallback for mixed writer modes.
 *   - Pinning HTTP handlers ({@link DatabaseService.createPinningHttpHandlers})
 *     backing `/pinning/*`, and an IPFS gateway that streams UnixFS/raw content
 *     for a CID only when it is locally pinned
 *     ({@link DatabaseService.streamPinnedIpfsContent}).
 *   - A heads re-announce workaround for the OrbitDB Sync first-entry deadlock
 *     (upstream issue orbitdb/orbitdb#1255, {@link https://github.com/orbitdb/orbitdb/issues/1255}):
 *     see {@link DatabaseService.republishHeadsToSubscribers}. This is a
 *     relay-side mitigation — it re-publishes already-synced heads through
 *     OrbitDB's own `sync.add()` so late-joining subscribers receive them — and
 *     is NOT a fix for Sync itself.
 *   - An on-demand heads libp2p protocol
 *     ({@link DatabaseService.handleOnDemandHeadsProtocol}) so a peer can pull
 *     heads for a known database even after the relay has closed it, plus
 *     known-subscriber reconnection ({@link DatabaseService.reconnectKnownDatabasePeers})
 *     to re-trigger OrbitDB's edge-triggered heads exchange.
 *   - Replication proofs / metrics: {@link DatabaseService.pinnedDatabasesByAddress}
 *     records the last snapshot (entry count + last record) per address, exposed
 *     via the pinning stats/databases handlers and the {@link MetricsServer}.
 *
 * Overall sync flow (see {@link DatabaseService.syncAllOrbitDBRecordsWithResult}):
 * a sync request first de-duplicates against any in-flight sync for the same
 * address. It loads the database manifest (to learn the name and the
 * access-controller address), remembers both addresses as "known", and
 * pre-opens the access-controller database so writer identities can be verified
 * before entries arrive. It then opens (and retains) the target database,
 * optionally reconnecting known subscribers to nudge OrbitDB's edge-triggered
 * heads exchange, and waits briefly for an `update` event burst. Received
 * updates (or a `db.all()` fallback scan) are mined for media CIDs, which are
 * queued for pinning; the local state is snapshotted as a proof and stored in
 * {@link DatabaseService.pinnedDatabasesByAddress}. When there is replicated
 * state the database is kept open (so OrbitDB keeps its native heads topology
 * registered) and, if a genuine update was received, the heads are re-announced
 * to subscribers. Databases opened only transiently are released in a `finally`
 * block.
 *
 * @remarks Documentation-only module header; describes behavior implemented by
 * the class and helpers below.
 */
import {
  createOrbitDB,
  Entry,
  Identities,
  parseAddress,
  useAccessController,
  useIdentityProvider,
} from "@orbitdb/core";
import {
  OrbitDBWebAuthnIdentityProviderFunction,
  verifyVarsigIdentity,
  withoutStaleIdentityCache,
} from "@le-space/orbitdb-identity-provider-webauthn-did";
import OrbitDBIdentityProviderDID from "@orbitdb/identity-provider-did";
import {
  OrbitDBNostrIdentityProviderFunction,
  configureNostrIdentity,
} from "@le-space/orbitdb-identity-provider-nostr";
import * as KeyDIDResolver from "key-did-resolver";
import { unixfs } from "@helia/unixfs";
import { CID } from "multiformats/cid";
import * as Block from "multiformats/block";
import * as dagCbor from "@ipld/dag-cbor";
import { sha256 } from "multiformats/hashes/sha2";
import { base58btc } from "multiformats/bases/base58";
import { setTimeout as delay } from "node:timers/promises";
import { inspect } from "node:util";
import PQueue from "p-queue";
import {
  MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH,
  isCidText,
  isDatabaseAddress,
} from "./database-address.js";

import {
  MetricsServer,
  type PinningHasEntryResult,
  type PinningHttpHandlers,
  type StreamPinnedCidResult,
} from "./metrics.js";
import { incHeldOpenClosed, incHeldOpenReopened } from "./metrics.js";
import type { CloseReason, HeldOpenCandidate } from "./unfollowed-databases.js";
import { syncLog, logSyncStats } from "../utils/logger.js";
import { loggingConfig } from "../config/logging.js";
import type { StorageInventory } from "./storage-inventory.js";
import type { StorageAdmission } from "./storage-admission.js";
import type { StorageUsageTracker } from "./storage-usage.js";
import IPFSAccessController from "../access/ipfs-access-controller.js";
import DelegatedTodoAccessController from "../access/delegated-todo-access-controller.js";
import DeferredOrbitDBAccessController from "../access/deferred-orbitdb-access-controller.js";
import {
  registerAccessControllers,
  type AccessControllerModule,
} from "../access/configured-access-controllers.js";
import { verifyIdentityWithFallback } from "../access/shared.js";
import {
  createRelayVerifyIdentityFallback,
  defaultRelayVerifyIdentityDeps,
} from "../identity/relay-verify-fallback.js";
import { verifyDidIdentity } from "../identity/did-identity.js";
import { inspectWorkerEd25519Identity } from "../identity/worker-ed25519.js";

const DEFERRED_ACL_PREFIX = "/orbitdb-deferred/";
const ORBITDB_PREFIX = "/orbitdb/";
const ORBITDB_HEADS_PREFIX = "/orbitdb/heads";
const ON_DEMAND_HEADS_HANDLER_TIMEOUT_MS = 5000;
const RELAY_ERROR_HANDLER_INSTALLED = Symbol("relayErrorHandlerInstalled");
const SYNC_IN_FLIGHT_STALE_MS = 45_000;
const COALESCED_SYNC_WAIT_MS = 5_000;
const OPEN_IN_FLIGHT_STALE_MS = 45_000;
/**
 * How long an open whose LevelDB was locked by another open of the same
 * database waits for that open, at most, trying again after 50 ms, then
 * doubling ({@link openLevelLockedAgain}).
 */
const LEVEL_LOCKED_WAIT_MS = 5_000;

/**
 * Whether `error` is OrbitDB's open failing because another open of the same
 * database holds its LevelDB lock (`abstract-level`: `LEVEL_DATABASE_NOT_OPEN`
 * caused by `LEVEL_LOCKED`).
 */
function isLevelLocked(error: any): boolean {
  for (let cause = error, depth = 0; cause != null && depth < 5; cause = cause.cause, depth++) {
    if (cause?.code === "LEVEL_LOCKED") return true;
  }
  return false;
}
const MANIFEST_LOAD_TIMEOUT_MS = 5_000;
/**
 * How long a manifest is asked for before an open: as long as OrbitDB's block
 * storage asks for it inside `open()`.
 */
const OPEN_MANIFEST_TIMEOUT_MS = 30_000;
/** Access-controller databases that read one another, at most this deep. */
const MAX_ACCESS_CONTROLLER_CHAIN = 4;
/** Addresses remembered as looked at before an open; the set starts over above this. */
const MAX_OPENABLE_ADDRESSES = 100_000;
/**
 * How long a held-open database's `update` events are gathered before they are
 * handled together, so a replicated batch of entries costs one pass, not one
 * per entry.
 */
const HELD_OPEN_UPDATE_BATCH_MS = 250;
/**
 * Longest the relay keeps a database open past the point where it would have
 * closed it, while heads for it are still on their way. See
 * {@link DatabaseService.hasHeadsInFlight}.
 */
const HEADS_IN_FLIGHT_MAX_WAIT_MS = 15_000;
/**
 * How long nothing may be in flight before an on-demand open counts as
 * settled. Covers an exchange whose dial is under way but has no stream yet:
 * the relay's subscription, which the open brought, is what makes other
 * subscribers dial it.
 */
const HEADS_IN_FLIGHT_QUIET_MS = 300;
/** How long a message on a held-open database's topic is kept for its close. */
const RECENT_TOPIC_MESSAGES_MS = 60_000;
/** At most this many of them per database, */
const RECENT_TOPIC_MESSAGES_MAX = 32;
/** and at most this many bytes. */
const RECENT_TOPIC_MESSAGES_MAX_BYTES = 256 * 1024;

/** Joins a database's log has running, as counted by {@link DatabaseService.trackJoins}. */
type JoinActivity = { inFlight: number; lastActivityAt: number };

/**
 * Entries a join added to a database's log that are still to be scanned for
 * media, as collected by {@link DatabaseService.watchJoinedEntries}.
 */
type JoinedEntryWatch = {
  pending: Set<string>;
  timer: ReturnType<typeof setTimeout> | undefined;
  /** Scan the pending entries now; resolves once they are handled. */
  flush: () => Promise<void>;
};

/** Joined entries are read and scanned this many at a time. */
const JOINED_ENTRY_SCAN_CHUNK = 256;

/** Deduped media CID plus which payload fields referenced it (for sync/pin logs). */
export type ExtractedMediaCid = { cid: string; sources: string[] };
/** Outcome of {@link DatabaseService.fetchManifestChain}. */
export type ManifestChainResult = {
  /** Every block `orbitdb.open()` needs is now in the blockstore. */
  held: boolean;
  /** CIDs of the blocks held so far, in chain order. */
  blocks: string[];
  /** The manifest `name`, once the manifest arrived. */
  dbName: string | null;
  /** Which block could not be had, and why, when `held` is false. */
  failure?: { step: string; error: string };
};
/**
 * A shared in-flight operation keyed by database address, used to de-duplicate
 * concurrent opens and syncs. `startedAt` (epoch ms) lets callers detect a
 * stale operation and decide whether to keep waiting or coalesce.
 */
type InFlightRecord<T> = {
  promise: Promise<T>;
  startedAt: number;
};
/**
 * Summary of a database's local state captured right after a sync pass, used as
 * a human-readable replication proof in logs and in {@link PinnedDatabaseRecord}.
 * `entryCount` is null when it could not be counted (e.g. only an update burst
 * was observed); `source` names how the snapshot was produced (`db.all()`,
 * `iterator`, `update-event burst only`, …).
 */
export type DatabaseSyncSnapshot = {
  entryCount: number | null;
  lastRecord: Record<string, unknown> | null;
  source: string;
};
/**
 * Persisted record of the most recent successful sync for one database address,
 * surfaced by the pinning HTTP handlers. `snapshotSource` mirrors
 * {@link DatabaseSyncSnapshot.source}.
 */
export type PinnedDatabaseRecord = {
  address: string;
  lastSyncedAt: string;
  entryCount: number | null;
  lastRecord: Record<string, unknown> | null;
  snapshotSource: string;
};

/**
 * Best-effort coercion of an arbitrary value into a single {@link Uint8Array}.
 *
 * IPFS/Helia block APIs return bytes in several shapes depending on the
 * backend (Uint8Array, ArrayBuffer, other typed-array/DataView views, plain
 * number arrays, or objects exposing `subarray`/`slice`). This normalizes all
 * of them so downstream decoding (manifest/DAG-CBOR) sees plain bytes.
 *
 * @param value - The candidate byte container.
 * @returns The bytes as a `Uint8Array`; an empty array when `value` is not a
 * recognizable byte source.
 */
function toUint8Array(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (Array.isArray(value)) return Uint8Array.from(value);
  if (
    value != null &&
    typeof (value as { subarray?: unknown }).subarray === "function"
  ) {
    return toUint8Array((value as { subarray: () => unknown }).subarray());
  }
  if (
    value != null &&
    typeof (value as { slice?: unknown }).slice === "function"
  ) {
    return toUint8Array((value as { slice: () => unknown }).slice());
  }
  return new Uint8Array();
}

/**
 * Fully materialize a (possibly streamed) byte source into one contiguous
 * {@link Uint8Array}.
 *
 * Helia's blockstore may hand back an async iterable of chunks, a sync iterable
 * of chunks, or a single buffer. Async iterables are drained and concatenated;
 * non-empty sync iterables of chunks are likewise concatenated; anything else
 * falls back to {@link toUint8Array}. Used before decoding an OrbitDB manifest
 * block.
 *
 * @param value - A byte buffer, or a sync/async iterable of byte chunks.
 * @returns A promise for the concatenated bytes.
 */
async function collectUint8Array(value: unknown): Promise<Uint8Array> {
  if (
    value != null &&
    typeof (value as { [Symbol.asyncIterator]?: unknown })[
      Symbol.asyncIterator
    ] === "function"
  ) {
    const chunks: Uint8Array[] = [];
    for await (const chunk of value as AsyncIterable<unknown>) {
      chunks.push(toUint8Array(chunk));
    }
    return concatUint8Arrays(chunks);
  }

  if (
    value != null &&
    !(value instanceof Uint8Array) &&
    typeof (value as { [Symbol.iterator]?: unknown })[Symbol.iterator] ===
      "function"
  ) {
    const chunks = Array.from(value as Iterable<unknown>, (chunk) =>
      toUint8Array(chunk),
    );
    if (chunks.length > 0 && chunks.every((chunk) => chunk.byteLength > 0)) {
      return concatUint8Arrays(chunks);
    }
  }

  return toUint8Array(value);
}

/**
 * Concatenate byte chunks into a single {@link Uint8Array} sized to their total
 * length.
 *
 * @param chunks - Ordered byte chunks to join.
 * @returns One `Uint8Array` containing every chunk in order.
 */
function concatUint8Arrays(chunks: Uint8Array[]): Uint8Array {
  const size = chunks.reduce((total, chunk) => total + chunk.byteLength, 0);
  const output = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
}

export class DatabaseService {
  metrics: MetricsServer;
  identityDatabases: Map<string, any>;
  databaseContexts: Map<string, any>;
  /** Pending batch timer of each watched database, by address. */
  updateTimers: Map<string, any>;
  /** The `update` listener on each watched database, by address. */
  eventHandlers: Map<
    string,
    {
      db: any;
      onUpdate: (entry: any) => void;
      /** The updates not handled yet; they are the caller's from then on. */
      takePending: () => any[];
    }
  >;
  syncInFlight: Map<string, InFlightRecord<void>>;
  openInFlight: Map<string, InFlightRecord<any>>;
  /**
   * Addresses looked at before an open, each with the database its access
   * controller reads ({@link DatabaseService.assertOpenable}).
   */
  private readonly openableAddresses = new Map<string, string | null>();
  /**
   * Addresses an explicit request is syncing now, and how many requests: the
   * record a sync's proof writes is attributed to the request.
   */
  private readonly requestedSyncs = new Map<string, number>();
  databaseUseCounts: Map<string, number>;
  pinnedOpenDatabases: Map<string, any>;
  /**
   * When each held-open database was last used: held open, an entry arrived,
   * a sync or a heads exchange worked on it, a peer subscribed to it, or it
   * was last seen followed. What "least recently used" and the quiet time of
   * {@link DatabaseService.closeUnfollowedDatabase} are measured from.
   */
  heldOpenLastUsedAt: Map<string, number>;
  /**
   * Databases something is working on right now, with how many are at it: a
   * sync (the database and its access-controller database), an on-demand
   * heads exchange, a `/pinning/has-entry` scan. Not closed meanwhile.
   */
  private readonly busyDatabases = new Map<string, number>();
  /**
   * Databases being closed by {@link DatabaseService.closeUnfollowedDatabase},
   * with the promise of the close. OrbitDB hands out the closing instance
   * until the close has finished, so an open waits for it.
   */
  private readonly closingDatabases = new Map<string, Promise<void>>();
  /**
   * Databases closed for want of a follower and not opened since. They are on
   * disk; this is the list the relay reopens from when one is followed again.
   */
  private readonly closedUnfollowed = new Set<string>();
  /**
   * Whether held-open databases may be closed (a limit is set). Set by the
   * replication handlers; off, nothing below costs anything.
   */
  closingEnabled = false;
  /**
   * How many connected peers sent subscriptions the relay could not read;
   * while there are any, nothing is closed. Set by the replication handlers.
   */
  peersWithUnreadableSubscriptions: (() => number) | null = null;
  /**
   * Every database open through {@link DatabaseService.openDatabase}, until
   * its close: what {@link DatabaseService.groupOf} reads besides the held-open
   * ones.
   */
  private readonly openInstances = new Map<string, any>();
  /**
   * Opens that wait or run, with the access-controller database each may be
   * handed (`undefined`: not known). A close does not begin on a group one of
   * them may touch.
   */
  private readonly pendingOpens = new Set<{
    address: string;
    accessController: string | null | undefined;
  }>();
  /** The access-controller database each database reads, from its manifest. */
  private readonly accessControllerByDatabase = new Map<string, string | null>();
  /** Lately arrived messages per held-open database, for its close. */
  private readonly recentTopicMessages = new Map<
    string,
    Array<{ at: number; data: Uint8Array }>
  >();
  /** How often a database was closed for want of a follower, and reopened. */
  heldOpenCounters: { closedQuiet: number; closedCap: number; reopened: number };
  pinQueue: PQueue;
  queuedImageCids: Set<string>;
  pinnedImageCids: Set<string>;
  isShuttingDown: boolean;
  orbitdb: any;
  ipfs: any;
  /** Count of sync attempts started (HTTP + pubsub; excludes duplicate coalesced waits). */
  pinningSyncOperations: number;
  pinningFailedSyncs: number;
  pinnedDatabasesByAddress: Map<string, PinnedDatabaseRecord>;
  /**
   * The restart-proof record of what this relay holds, when one is attached.
   *
   * The maps above stay the hot path; this is the durable copy. Optional so an
   * embedder that builds a DatabaseService directly, and every existing test,
   * keeps working without one.
   */
  inventory: StorageInventory | null;
  /**
   * Cached disk figures, when one is attached (S3).
   *
   * Read-only here: the tracker measures on its own interval and this service
   * only hands its last snapshot to `/pinning/stats`, so no request can make
   * the relay walk its blockstore.
   */
  storageUsage: StorageUsageTracker | null;
  /**
   * The global storage limit (S5), when one is attached. While it is frozen
   * the relay accepts no new database, entry or media pin; see
   * {@link DatabaseService.syncRefusal}.
   */
  storageAdmission: StorageAdmission | null = null;
  /**
   * Databases an operator removed (S7). Refused like a full disk refuses a
   * new database, so a removal is not undone by the next app that
   * subscribes. Filled from the datastore by the operator jobs at start.
   */
  readonly removedDatabases = new Set<string>();
  /**
   * The blockstore on disk, when the embedder hands it over. `holdsOnDisk`
   * asks it rather than `ipfs.blockstore`, which may go to the network.
   */
  localBlockstore: {
    has: (cid: any) => boolean | Promise<boolean>;
    get?: (cid: any) => unknown;
    delete?: (cid: any) => unknown;
  } | null;
  knownDatabasesByAddress: Set<string>;
  /**
   * Called with the address of every database `openDatabase` opened, once
   * OrbitDB has started its sync. The replication service makes OrbitDB
   * exchange heads there with the peers subscribed before the open.
   */
  onDatabaseOpened: ((dbAddress: string) => void) | null = null;
  /** Manifest `name` by OrbitDB address (for logs / pubsub). */
  orbitDbNameByAddress: Map<string, string>;
  /** Peers observed subscribing to a native OrbitDB database topic. */
  knownDatabasePeers: Map<string, Map<string, unknown>>;
  /** Joins running on each open database's log, keyed by the log. */
  private readonly joinActivity = new WeakMap<object, JoinActivity>();
  /** Joined entries awaiting a media scan, keyed by the log's entry storage. */
  private readonly joinedEntryWatches = new WeakMap<object, JoinedEntryWatch>();

  /**
   * Initialize all in-memory bookkeeping (metrics server, the caches/maps for
   * open databases, in-flight opens/syncs, use counts, pinned records and known
   * peers, and the bounded media-pin queue). Does not touch IPFS/OrbitDB — call
   * {@link DatabaseService.initialize} with a running IPFS node before use.
   */
  constructor() {
    this.metrics = new MetricsServer();
    this.identityDatabases = new Map();
    this.databaseContexts = new Map();
    this.updateTimers = new Map();
    this.eventHandlers = new Map();
    this.syncInFlight = new Map();
    this.openInFlight = new Map();
    this.databaseUseCounts = new Map();
    this.pinnedOpenDatabases = new Map();
    this.heldOpenLastUsedAt = new Map();
    this.heldOpenCounters = { closedQuiet: 0, closedCap: 0, reopened: 0 };
    this.pinQueue = new PQueue({ concurrency: 4 });
    this.queuedImageCids = new Set();
    this.pinnedImageCids = new Set();
    this.isShuttingDown = false;
    this.pinningSyncOperations = 0;
    this.pinningFailedSyncs = 0;
    this.pinnedDatabasesByAddress = new Map();
    this.inventory = null;
    this.storageUsage = null;
    this.localBlockstore = null;
    this.knownDatabasesByAddress = new Set();
    this.orbitDbNameByAddress = new Map();
    this.knownDatabasePeers = new Map();
  }

  /**
   * Record a peer seen subscribing to a database's native OrbitDB topic, keyed
   * by database address then peer id. These are later re-dialed by
   * {@link DatabaseService.reconnectKnownDatabasePeers} to re-trigger OrbitDB's
   * edge-triggered heads exchange. Ignores non-`/orbitdb/` addresses and peers
   * that stringify to nothing useful (`""` / `[object Object]`).
   *
   * Entries are removed again by {@link DatabaseService.reconnectKnownDatabasePeers}
   * as soon as a peer fails to dial, or has gone with no address to dial it
   * back on, so the directory reflects who is still reachable rather than
   * everyone who ever subscribed.
   *
   * @param dbAddress - The OrbitDB database address the peer subscribed to.
   * @param peer - The peer id (or object with `toString()`); stored as-is for
   * later dialing.
   */
  rememberDatabasePeer(dbAddress: string, peer: unknown): void {
    if (!isDatabaseAddress(dbAddress) || peer == null) return;
    const peerId = (peer as any)?.toString?.() || String(peer);
    if (!peerId || peerId === "[object Object]") return;
    let peers = this.knownDatabasePeers.get(dbAddress);
    if (!peers) {
      peers = new Map();
      this.knownDatabasePeers.set(dbAddress, peers);
    }
    peers.set(peerId, peer);
  }

  /**
   * Re-dial every known subscriber of a database (hang up then dial) after the
   * database has been opened.
   *
   * OrbitDB's Sync bootstrap is edge-triggered: a writer only dials the heads
   * exchange when it observes a fresh `subscription-change` for the topic. When
   * the relay reopens a database whose subscribers are already connected, no
   * such edge fires. Forcing a reconnect makes libp2p re-notify OrbitDB's
   * native heads topology (registered during open) without needing a custom
   * data protocol. Best-effort and fault-tolerant: failures are logged, never
   * thrown, and the local peer is skipped.
   *
   * A subscriber the relay cannot dial back is left alone: a browser only ever
   * connects inbound, and its own addresses are circuits through this very
   * relay. Hanging up on it cost it this connection, every circuit through
   * the relay and its reservation, for a dial that could not succeed (#59).
   * It still exchanges heads — it dials the relay itself when the reopened
   * database's topic subscription reaches it. Such a peer is forgotten only
   * once it has gone.
   *
   * @param dbAddress - Address of the just-opened database whose subscribers to
   * reconnect.
   */
  private async reconnectKnownDatabasePeers(dbAddress: string): Promise<void> {
    const peers = this.knownDatabasePeers.get(dbAddress);
    const libp2p = (this.ipfs as any)?.libp2p;
    if (!peers?.size || !libp2p) return;

    // Unreachable entries are pruned below as they fail, so the directory
    // self-cleans on every open instead of needing a sweep of its own.
    await Promise.allSettled(
      Array.from(peers.entries(), async ([peerId, peer]) => {
        if (peerId === libp2p.peerId?.toString?.()) return;
        if (!(await this.canDialBack(libp2p, peer))) {
          if (this.isConnected(libp2p, peer)) {
            syncLog(
              "Kept inbound-only OrbitDB subscriber without reconnecting:",
              { dbAddress, peerId },
            );
            return;
          }
          // Gone, and nothing to dial: forget it, as the failed dial below would.
          peers.delete(peerId);
          syncLog("Forgot unreachable OrbitDB subscriber:", {
            dbAddress,
            peerId,
            remaining: peers.size,
            error: "no address to dial back",
          });
          return;
        }
        try {
          // OrbitDB registers its native heads topology while opening the DB.
          // Reconnecting an already-known subscriber after that registration
          // lets libp2p notify the topology without a custom data protocol.
          await libp2p.hangUp(peer).catch(() => {});
          await libp2p.dial(peer);
          syncLog("Reconnected known OrbitDB subscriber after database open:", {
            dbAddress,
            peerId,
          });
        } catch (error: any) {
          // Forget it. A subscriber we cannot dial is by definition no longer
          // reachable, and keeping it costs a dial timeout on every later open
          // of this database. The directory only ever grew before, so a browser
          // that closed its tab was re-dialed for the lifetime of the process.
          //
          // Being wrong here is cheap: a peer evicted after a transient failure
          // re-registers on its next `subscription-change` — the same event that
          // put it here to begin with.
          peers.delete(peerId);
          syncLog("Forgot unreachable OrbitDB subscriber:", {
            dbAddress,
            peerId,
            remaining: peers.size,
            error: error?.message || String(error),
          });
        }
      }),
    );
  }

  /**
   * Whether the relay could open a connection to a peer by itself: the peer
   * store has an address for it that libp2p can dial and that is not a circuit
   * through this very relay. A libp2p without a peer store (the unit tests'
   * fakes) counts as dialable, which keeps the behaviour they pin.
   *
   * @param libp2p - The node, or the service facade over it.
   * @param peer - The peer id as stored by {@link DatabaseService.rememberDatabasePeer}.
   */
  private async canDialBack(libp2p: any, peer: unknown): Promise<boolean> {
    if (typeof libp2p.peerStore?.get !== "function") return true;
    let addresses: Array<{ multiaddr?: { toString?: () => string } }> = [];
    try {
      addresses = (await libp2p.peerStore.get(peer))?.addresses ?? [];
    } catch {
      // Unknown to the peer store: nothing to dial.
      return false;
    }
    const self = libp2p.peerId?.toString?.();
    for (const { multiaddr } of addresses) {
      const text = multiaddr?.toString?.() ?? "";
      if (self && text.includes(`/p2p/${self}/p2p-circuit`)) continue;
      if (typeof libp2p.isDialable !== "function") return true;
      if (await libp2p.isDialable(multiaddr).catch(() => false)) return true;
    }
    return false;
  }

  /** Whether a connection to the peer is open; true when libp2p cannot say. */
  private isConnected(libp2p: any, peer: unknown): boolean {
    if (typeof libp2p.getConnections !== "function") return true;
    const connections = libp2p.getConnections(peer);
    return (
      Array.isArray(connections) &&
      connections.some((connection: any) => connection?.status === "open")
    );
  }

  /** Resolved DB name from last successful manifest load for this address (if any). */
  getCachedDbName(dbAddress: string): string | undefined {
    return this.orbitDbNameByAddress.get(dbAddress);
  }

  /** Load manifest to populate {@link orbitDbNameByAddress} without sync logging (e.g. before pubsub subscribe log). */
  async prefetchManifestForLogging(dbAddress: string): Promise<void> {
    if (
      !isDatabaseAddress(dbAddress) ||
      this.orbitDbNameByAddress.has(dbAddress)
    )
      return;
    try {
      await this.loadManifest(dbAddress, { quiet: true });
    } catch {
      // ignore
    }
  }

  /**
   * Fetch, and so hold, the blocks a peer needs to `orbitdb.open()` this
   * database by address. Once the relay holds them, bitswap serves them to a
   * guest that wants them — including a want sent before they arrived.
   *
   * The chain, as OrbitDB 4 writes it:
   *   1. the database manifest (its hash is the address);
   *   2. its `accessController`: for `/ipfs/<cid>` that block, and for
   *      `/<type>/<cid>` of an app's own controller as well; for an OrbitDB
   *      controller (`/orbitdb/…`, `/orbitdb-deferred/…`) the controller
   *      database's manifest, and then *its* block.
   *
   * Nothing here opens a database or waits on one, so it can run beside the
   * sync queue without taking a slot (#66). Every block is bounded by
   * `blockTimeoutMs`, and the want is cancelled when that runs out.
   *
   * @param dbAddress - The `/orbitdb/` address whose chain to fetch.
   * @param options - `blockTimeoutMs` per block (default 5000); `signal`
   * aborts the whole fetch, e.g. on shutdown.
   * @returns What was held, and which step failed if not everything was.
   */
  async fetchManifestChain(
    dbAddress: string,
    options: { blockTimeoutMs?: number; signal?: AbortSignal } = {},
  ): Promise<ManifestChainResult> {
    const blockTimeoutMs = options.blockTimeoutMs ?? MANIFEST_LOAD_TIMEOUT_MS;
    const blocks: string[] = [];
    let dbName: string | null = null;
    let step = "manifest";
    if (!isDatabaseAddress(dbAddress)) {
      return {
        held: false,
        blocks,
        dbName,
        failure: { step: "address", error: "not the address of a database" },
      };
    }
    const refusal = this.syncRefusal(dbAddress, false);
    if (refusal != null && !(await this.holdsOnDisk(dbAddress))) {
      return { held: false, blocks, dbName, failure: { step: "admission", error: refusal } };
    }

    const fetchBlock = async (hash: string): Promise<any> => {
      const cid = CID.parse(hash, base58btc);
      const deadline = AbortSignal.timeout(blockTimeoutMs);
      const signal =
        options.signal != null
          ? AbortSignal.any([options.signal, deadline])
          : deadline;
      const bytes = await this.withTimeout(
        collectUint8Array(this.ipfs.blockstore.get(cid, { signal })),
        blockTimeoutMs,
        `${step} for ${dbAddress}`,
      );
      const { value } = await Block.decode({
        bytes,
        codec: dagCbor,
        hasher: sha256,
      });
      blocks.push(cid.toString());
      return value;
    };

    try {
      const manifest = await fetchBlock(parseAddress(dbAddress).hash);
      if (typeof manifest?.name === "string" && manifest.name) {
        dbName = manifest.name;
        this.orbitDbNameByAddress.set(dbAddress, manifest.name);
      }

      let accessController: unknown = manifest?.accessController;
      const refused = this.manifestRefusal(manifest);
      if (refused != null) throw new Error(refused);
      const controllerDb = this.normalizeOrbitdbAccessAddress(
        typeof accessController === "string" ? accessController : null,
      );
      if (controllerDb) {
        step = "access-controller manifest";
        const controllerManifest = await fetchBlock(
          parseAddress(controllerDb).hash,
        );
        const controllerRefused = this.manifestRefusal(controllerManifest);
        if (controllerRefused != null) throw new Error(controllerRefused);
        accessController = controllerManifest?.accessController;
      }

      step = "access-controller block";
      const rules = this.accessControllerBlockHash(accessController);
      if (rules == null) {
        throw new Error(
          `no access-controller block to fetch: ${String(accessController)}`,
        );
      }
      await fetchBlock(rules);
      return { held: true, blocks, dbName };
    } catch (error: any) {
      return {
        held: false,
        blocks,
        dbName,
        failure: { step, error: error?.message || String(error) },
      };
    }
  }

  /**
   * Why a sync of this database must not run now, or null when it may.
   *
   * A sync is how the relay takes in a database and its new entries, so it
   * is refused while the storage limit is reached ("storage-full", for a
   * database already on disk as well: no new entries either), and for a
   * database an operator removed ("database-removed"). Serving what the relay
   * already holds (an on-demand heads exchange, reopening a database closed
   * for want of a follower) is not a sync and stays allowed.
   *
   * @param count - Count a storage refusal; false for a check that only asks.
   */
  syncRefusal(
    dbAddress: string,
    count = true,
  ): "storage-full" | "database-removed" | null {
    if (this.removedDatabases.has(dbAddress)) return "database-removed";
    if (this.storageAdmission?.isFrozen()) {
      if (count) this.storageAdmission.noteRefused("database", dbAddress);
      return "storage-full";
    }
    return null;
  }

  /**
   * Whether a join on this database's log must be refused: the database was
   * removed by an operator, or the storage limit is reached.
   */
  private refusesJoin(dbAddress: string | null): boolean {
    if (dbAddress != null && this.removedDatabases.has(dbAddress)) return true;
    if (this.storageAdmission?.isFrozen()) {
      this.storageAdmission.noteRefused("entry", dbAddress ?? undefined);
      return true;
    }
    return false;
  }

  /**
   * Whether the relay holds this database open. OrbitDB then replicates it by
   * itself, and {@link DatabaseService.watchDatabaseUpdates} pins its media, so
   * a message on its topic needs no queued sync (#66).
   */
  isHeldOpen(dbAddress: string): boolean {
    return this.pinnedOpenDatabases.has(dbAddress);
  }

  /**
   * Whether the relay has a copy of this database: it is open here, this
   * process has the proof of a sync, or the inventory has a record of one.
   *
   * Unlike {@link DatabaseService.holdsOnDisk}, a manifest alone does not
   * count. The fast lane fetches it within moments of the announcement, and
   * what else the database needs to be opened may be with nobody any more.
   * Nor does a sync that opened the database and counted no entry in it: the
   * relay then has nothing of it to give or to keep current. A proof or a
   * record without a count (an update came, and the entries were not
   * counted) is a copy.
   */
  hasCopy(dbAddress: string): boolean {
    if (this.pinnedOpenDatabases.has(dbAddress)) return true;
    const proof = this.pinnedDatabasesByAddress.get(dbAddress);
    if (proof != null && proof.entryCount !== 0) return true;
    const record = this.inventory?.getDatabase(dbAddress);
    return record != null && record.entryCount !== 0;
  }

  /**
   * Whether the relay holds this database on its disk, decided without asking
   * the network: the inventory has a record of it (the relay has worked for
   * it), or its manifest is in the local blockstore (the relay opened it, or
   * fetched the manifest when an app subscribed to it). A database open right
   * now counts as well.
   *
   * Used for a database a peer relay is subscribed to: one held here is opened
   * so that the peer gets it, one not held is left alone.
   */
  async holdsOnDisk(dbAddress: string): Promise<boolean> {
    if (!isDatabaseAddress(dbAddress)) return false;
    if (this.removedDatabases.has(dbAddress)) return false;
    if (
      this.pinnedOpenDatabases.has(dbAddress) ||
      this.pinnedDatabasesByAddress.has(dbAddress) ||
      this.inventory?.getDatabase(dbAddress) != null
    ) {
      return true;
    }
    const blockstore = this.localBlockstore;
    if (blockstore == null) return false;
    try {
      const cid = CID.parse(parseAddress(dbAddress).hash, base58btc);
      return (await blockstore.has(cid)) === true;
    } catch {
      return false;
    }
  }

  /**
   * Publish the heads of a database this relay holds open to the database's
   * topic.
   *
   * For a database opened from disk because a peer relay is subscribed to it:
   * the peer subscribed before the database was open here, so OrbitDB saw no
   * new subscription to answer with a heads exchange, and a sync pass that
   * received nothing announces nothing. Without this the peer would wait for
   * the next write.
   */
  async announceHeads(dbAddress: string): Promise<void> {
    const db = this.pinnedOpenDatabases.get(dbAddress);
    if (!db || this.isShuttingDown) return;
    await this.republishHeadsToSubscribers(
      dbAddress,
      db,
      this.orbitDbNameByAddress.get(dbAddress) ?? null,
    );
  }

  /**
   * Keep a database open: OrbitDB replicates it and answers its heads
   * protocol, and the relay stays subscribed to its topic. The one place a
   * database enters {@link DatabaseService.pinnedOpenDatabases}.
   *
   * @param dbAddress - The database's address.
   * @param db - The open database; the caller's reference becomes the one the
   * held-open database keeps.
   */
  private holdOpen(dbAddress: string, db: any): void {
    this.pinnedOpenDatabases.set(dbAddress, db);
    this.heldOpenLastUsedAt.set(dbAddress, Date.now());
    if (this.closedUnfollowed.delete(dbAddress)) {
      this.heldOpenCounters.reopened++;
      incHeldOpenReopened();
      syncLog("Opened a database again that was closed for want of a follower:", {
        dbAddress,
        dbName: this.orbitDbNameByAddress.get(dbAddress) ?? null,
      });
    }
  }

  /** Note that a held-open database was used just now. */
  touchHeldOpen(dbAddress: string): void {
    if (this.pinnedOpenDatabases.has(dbAddress)) {
      this.heldOpenLastUsedAt.set(dbAddress, Date.now());
    }
  }

  private markBusy(dbAddress: string): void {
    this.busyDatabases.set(
      dbAddress,
      (this.busyDatabases.get(dbAddress) ?? 0) + 1,
    );
  }

  private unmarkBusy(dbAddress: string): void {
    const count = (this.busyDatabases.get(dbAddress) ?? 0) - 1;
    if (count > 0) this.busyDatabases.set(dbAddress, count);
    else this.busyDatabases.delete(dbAddress);
    this.touchHeldOpen(dbAddress);
  }

  /** Whether the relay closed this database for want of a follower and has not opened it since. */
  wasClosedUnfollowed(dbAddress: string): boolean {
    return this.closedUnfollowed.has(dbAddress);
  }

  /** The databases closed for want of a follower and not opened since. */
  closedUnfollowedAddresses(): string[] {
    return Array.from(this.closedUnfollowed);
  }

  /**
   * The OrbitDB database a database's access controller reads, if it has
   * one. OrbitDB closes that database together with the database that uses
   * it.
   */
  private accessControllerDatabaseOf(db: any): string | null {
    const address = db?.access?.address;
    return this.normalizeOrbitdbAccessAddress(
      typeof address === "string" ? address : null,
    );
  }

  /**
   * Every database OrbitDB has open that the relay knows of, by address: the
   * ones held open, and the ones open for a moment (a sync, an on-demand heads
   * exchange). An access-controller database OrbitDB opened by itself is in
   * neither until the relay holds it open.
   */
  private openDatabasesByAddress(): Map<string, any> {
    const open = new Map<string, any>(this.openInstances);
    for (const [address, db] of this.pinnedOpenDatabases) open.set(address, db);
    return open;
  }

  /**
   * The databases that go together when one of them is closed. OrbitDB opens
   * an access-controller database once and hands the same instance to every
   * database that reads it, and closing any one of those closes it
   * (`access.close`). So an access-controller database and every open
   * database that reads it are one group: closed together or not at all. A
   * database without an OrbitDB access-controller database is a group by
   * itself.
   *
   * @returns The group's key (the access-controller database's address, or
   * the database's own), its readers and the access-controller database,
   * with the instance of each that is open (null when OrbitDB has it open
   * but the relay does not know the instance).
   */
  private groupOf(
    dbAddress: string,
    open: Map<string, any> = this.openDatabasesByAddress(),
  ): {
    key: string;
    readers: Array<{ address: string; db: any }>;
    accessController: { address: string; db: any } | null;
  } {
    const own = open.get(dbAddress);
    const readsOwn = (db: any) => this.accessControllerDatabaseOf(db) === dbAddress;
    // Is this database the access-controller database of an open one?
    const isController = Array.from(open.values()).some(readsOwn);
    const key = isController
      ? dbAddress
      : (this.accessControllerDatabaseOf(own) ?? dbAddress);
    if (key === dbAddress && !isController) {
      return { key, readers: [{ address: dbAddress, db: own ?? null }], accessController: null };
    }
    const readers: Array<{ address: string; db: any }> = [];
    for (const [address, db] of open) {
      if (address !== key && this.accessControllerDatabaseOf(db) === key) {
        readers.push({ address, db });
      }
    }
    return {
      key,
      readers,
      accessController: { address: key, db: open.get(key) ?? null },
    };
  }

  /**
   * What closing a held-open database closes: its group
   * ({@link DatabaseService.groupOf}), readers first, the access-controller
   * database last. Null when the group may not be closed now:
   *   - one of its databases is open but not held open: something is using
   *     it for a moment (a sync, an on-demand heads exchange);
   *   - a sync, an on-demand heads exchange or an entry scan is working on one
   *     of them;
   *   - an open is waiting or running that may be handed one of them: OrbitDB
   *     opens an access-controller database inside `open()`, where the relay
   *     cannot make it wait ({@link DatabaseService.openDatabase}).
   *
   * @param dbAddress - A held-open database.
   * @param open - {@link DatabaseService.openDatabasesByAddress}, when the
   * caller already has it.
   */
  private closeGroupOf(
    dbAddress: string,
    open: Map<string, any> = this.openDatabasesByAddress(),
  ): Array<{ address: string; db: any; isAccessController: boolean }> | null {
    if (!this.pinnedOpenDatabases.has(dbAddress)) return null;
    const { readers, accessController } = this.groupOf(dbAddress, open);
    const group = [
      ...readers.map((reader) => ({ ...reader, isAccessController: false })),
      ...(accessController
        ? [{ ...accessController, isAccessController: true }]
        : []),
    ];
    for (const { address, db } of group) {
      const held = this.pinnedOpenDatabases.get(address);
      if (db != null && held !== db) return null;
      if (this.busyDatabases.has(address) || this.syncInFlight.has(address)) {
        return null;
      }
    }
    // An open of one of them, or of a database that may be handed one, is
    // noted from before OrbitDB is asked until it has finished. (A database
    // being closed is not held open any more, so it is not in a group.)
    for (const intent of this.pendingOpens) {
      if (
        intent.accessController === undefined ||
        group.some(
          ({ address }) =>
            address === intent.address || address === intent.accessController,
        )
      ) {
        return null;
      }
    }
    return group;
  }

  /**
   * What the relay knows about the databases it holds open, for
   * `chooseDatabasesToClose`: one candidate per group
   * ({@link DatabaseService.groupOf}), since a group is closed as a whole. A
   * group is followed when one of its databases is, and counts as used now
   * then; otherwise it was last used when its most recently used database
   * was.
   *
   * @param isFollowed - Whether a connected peer that is not another relay is
   * subscribed to the topic of this address.
   */
  heldOpenCandidates(
    isFollowed: (dbAddress: string) => boolean,
  ): HeldOpenCandidate[] {
    const now = Date.now();
    const open = this.openDatabasesByAddress();
    const seen = new Set<string>();
    const candidates: HeldOpenCandidate[] = [];
    for (const dbAddress of this.pinnedOpenDatabases.keys()) {
      const { key, readers, accessController } = this.groupOf(dbAddress, open);
      if (seen.has(key)) continue;
      seen.add(key);
      const members = (accessController ? [...readers, accessController] : readers)
        .map(({ address }) => address)
        .filter((address) => this.pinnedOpenDatabases.has(address));
      const followed = members.some((address) => isFollowed(address));
      if (followed) {
        for (const address of members) this.heldOpenLastUsedAt.set(address, now);
      }
      candidates.push({
        address: dbAddress,
        lastUsedAt: Math.max(
          ...members.map((address) => this.heldOpenLastUsedAt.get(address) ?? now),
        ),
        followed,
        closable: this.closeGroupOf(dbAddress, open) != null,
        size: members.length,
      });
    }
    return candidates;
  }

  /**
   * Close a held-open database that nobody connected follows.
   *
   * Closed is not deleted. The entries, the inventory record and the media
   * pins stay on disk; the relay leaves the database's topic and stops
   * answering its heads protocol by itself. It is opened again by a sync when
   * a connected peer subscribes to the topic, or by the on-demand heads
   * handler when a peer dials its heads protocol: the state every database is
   * in after a restart.
   *
   * Nothing that is on its way is dropped:
   *   1. Not closed while heads are in flight
   *      ({@link DatabaseService.hasHeadsInFlight}), while something is
   *      working on it ({@link DatabaseService.closeGroupOf}), within
   *      {@link HEADS_IN_FLIGHT_QUIET_MS} of its last use (a peer that just
   *      subscribed is being dialled for its heads), or once it is followed.
   *      All of that is checked again after the wait, and from that check to
   *      the point where the database counts as closing nothing else runs.
   *   2. From then on {@link DatabaseService.isHeldOpen} is false, so a peer
   *      that subscribes now gets a sync queued, and
   *      {@link DatabaseService.openDatabase} waits for the close before it
   *      opens the database again.
   *   3. OrbitDB's Sync is stopped first: no new heads exchange and no new
   *      message reaches this instance. Exchanges it had already taken are
   *      waited for, and their entries are joined and stored.
   *   4. Entries the update watcher has not handled yet get their media
   *      pinned and the proof recorded.
   *   5. Then the database is closed.
   *
   * @param dbAddress - A held-open database.
   * @param reason - Why: its quiet time has passed, or the cap was reached.
   * @param isFollowed - As for {@link DatabaseService.heldOpenCandidates};
   * asked again right before the close.
   * @returns True when the database was closed.
   */
  async closeUnfollowedDatabase(
    dbAddress: string,
    reason: CloseReason,
    isFollowed: (dbAddress: string) => boolean,
  ): Promise<boolean> {
    if (!this.pinnedOpenDatabases.has(dbAddress) || this.isShuttingDown) {
      return false;
    }

    const closableGroup = () => {
      if (this.isShuttingDown) return null;
      const group = this.closeGroupOf(dbAddress);
      if (group == null) return null;
      if (group.some(({ address }) => isFollowed(address))) return null;
      return group;
    };
    /** The same databases, each still the same instance. */
    const sameGroup = (
      a: Array<{ address: string; db: any }>,
      b: Array<{ address: string; db: any }>,
    ) =>
      a.length === b.length &&
      a.every(
        (member, index) =>
          member.address === b[index].address && member.db === b[index].db,
      );

    const before = closableGroup();
    if (before == null) return false;
    for (const member of before) {
      if (member.db && this.hasHeadsInFlight(member.address, member.db)) {
        await this.waitForHeadsInFlight(member.address, member.db);
      }
    }

    // Decided here. No await between this check and the closing marker below.
    const group = closableGroup();
    if (group == null || !sameGroup(before, group)) return false;
    if (
      group.some(
        (member) =>
          member.db && this.hasHeadsInFlight(member.address, member.db),
      )
    ) {
      return false;
    }
    const lastUsedAt = Math.max(
      ...group.map(({ address }) => this.heldOpenLastUsedAt.get(address) ?? 0),
    );
    if (Date.now() - lastUsedAt < HEADS_IN_FLIGHT_QUIET_MS) return false;

    let closed!: () => void;
    const closing = new Promise<void>((resolve) => {
      closed = resolve;
    });
    for (const { address, db: member } of group) {
      this.pinnedOpenDatabases.delete(address);
      this.heldOpenLastUsedAt.delete(address);
      this.databaseUseCounts.delete(address);
      this.closingDatabases.set(address, closing);
      // Known as closed from now on, so a sync queued for a peer that
      // subscribes during the close publishes the heads when it is done.
      // Only what the relay held open itself is counted.
      if (member != null) this.closedUnfollowed.add(address);
    }

    const open = group.filter((member) => member.db != null);
    try {
      // All stopped before anything else is awaited: each one's handler is
      // gone before the event loop takes another stream.
      await Promise.all(
        open.map(async ({ db: member }) => {
          try {
            await member?.sync?.stop?.();
          } catch {
            // closing anyway
          }
        }),
      );
      for (const member of open) {
        // Stopping Sync dropped the messages it had not started on.
        await this.applyMessagesLeftAtClose(member.address, member.db);
        await this.waitForHeadsInFlight(member.address, member.db);
        await this.handleUpdatesLeftAtClose(member.address, member.db);
        // Entries those joins brought in behind their heads, before closing.
        const entryStorage = member.db?.log?.storage;
        if (entryStorage != null) {
          await this.joinedEntryWatches.get(entryStorage)?.flush();
        }
      }
      // Readers first. Each one's access controller would close the shared
      // access-controller database (`access.close`); only the last one does.
      const accessController = group.find((member) => member.isAccessController);
      const readers = open.filter((member) => !member.isAccessController);
      for (const [index, reader] of readers.entries()) {
        const access = reader.db?.access;
        if (
          accessController != null &&
          index < readers.length - 1 &&
          typeof access?.close === "function"
        ) {
          access.close = async () => {};
        }
        await this.closeDatabaseSilently(reader.db);
      }
      const last = readers.at(-1)?.db;
      if (
        accessController?.db != null &&
        typeof last?.access?.close !== "function"
      ) {
        await this.closeDatabaseSilently(accessController.db);
      }
    } finally {
      for (const { address, db: member } of group) {
        this.unwatchDatabaseUpdates(address);
        this.recentTopicMessages.delete(address);
        this.closingDatabases.delete(address);
        if (member == null) continue;
        if (reason === "cap") this.heldOpenCounters.closedCap++;
        else if (reason === "quiet") this.heldOpenCounters.closedQuiet++;
        incHeldOpenClosed(reason);
      }
      closed();
    }
    syncLog(
      "Closed a database nobody connected follows; it stays on disk:",
      inspect(
        {
          dbAddress,
          dbName: this.orbitDbNameByAddress.get(dbAddress) ?? null,
          reason,
          closedWith: group
            .map(({ address }) => address)
            .filter((address) => address !== dbAddress),
          heldOpen: this.pinnedOpenDatabases.size,
        },
        { depth: null, colors: false, compact: false },
      ),
    );
    return true;
  }

  // ---------------------------------------------------------------------
  // Operator removal (S7). Used by `operator-jobs.ts`; nothing here decides
  // what to remove, it only gives the jobs access to the relay's state.
  // ---------------------------------------------------------------------

  /**
   * Whether this database's manifest is in the local blockstore. Unlike
   * {@link DatabaseService.holdsOnDisk} this also answers for a removed
   * database, so a removal that stopped half-way can be run again.
   */
  async hasLocalManifest(dbAddress: string): Promise<boolean> {
    if (!isDatabaseAddress(dbAddress) || this.localBlockstore == null) {
      return false;
    }
    try {
      const cid = CID.parse(parseAddress(dbAddress).hash, base58btc);
      return (await this.localBlockstore.has(cid)) === true;
    } catch {
      return false;
    }
  }

  /** A block from the local blockstore only, or null when it is not there. */
  async readLocalBlock(cid: CID): Promise<Uint8Array | null> {
    const blockstore = this.localBlockstore;
    if (blockstore?.get == null) return null;
    try {
      if ((await blockstore.has(cid)) !== true) return null;
      return await collectUint8Array(await blockstore.get(cid));
    } catch {
      return null;
    }
  }

  /**
   * A database's manifest, read from the local blockstore only: never from the
   * network. Null when it is not held here or cannot be decoded.
   */
  async readLocalManifest(
    dbAddress: string,
  ): Promise<{ name?: unknown; type?: unknown; accessController?: unknown } | null> {
    if (!isDatabaseAddress(dbAddress)) return null;
    try {
      const cid = CID.parse(parseAddress(dbAddress).hash, base58btc);
      const bytes = await this.readLocalBlock(cid);
      if (bytes == null) return null;
      const { value } = await Block.decode({ bytes, codec: dagCbor, hasher: sha256 });
      return value as any;
    } catch {
      return null;
    }
  }

  /** The OrbitDB address an access-controller string names, normalized; null for an `/ipfs/` one. */
  orbitdbAccessAddress(accessController: unknown): string | null {
    return this.normalizeOrbitdbAccessAddress(
      typeof accessController === "string" ? accessController : null,
    );
  }

  /**
   * Every database the relay keeps: the inventory, this process's sync
   * history and what is held open, without the removed ones.
   */
  keptDatabaseAddresses(): Set<string> {
    const kept = new Set<string>(this.inventory?.databaseAddresses() ?? []);
    for (const address of this.pinnedDatabasesByAddress.keys()) kept.add(address);
    for (const address of this.pinnedOpenDatabases.keys()) kept.add(address);
    for (const address of this.removedDatabases) kept.delete(address);
    return kept;
  }

  /** The media CIDs the entries of a database refer to, by the relay's usual field rules. */
  mediaCidsOfEntries(entries: any[]): string[] {
    const records = entries.map((entry) => ({
      value: entry?.payload?.value ?? entry?.value ?? entry,
    }));
    return Array.from(new Set(this.extractImageCids(records).map((e) => e.cid)));
  }

  /**
   * Open a database the relay holds, for an operator job to read. Goes through
   * the relay's own open, so it waits for a close in progress and counts as a
   * use; `release` hands it back. Does not check whether the database is on
   * disk: the caller does, or the open goes to the network.
   */
  async openForOperator(
    dbAddress: string,
  ): Promise<{ db: any; release: () => Promise<void> }> {
    this.markBusy(dbAddress);
    let db: any;
    try {
      db = await this.retainOpenDatabase(dbAddress);
    } catch (error) {
      this.unmarkBusy(dbAddress);
      throw error;
    }
    let released = false;
    return {
      db,
      release: async () => {
        if (released) return;
        released = true;
        try {
          await this.releaseOpenDatabase(dbAddress, db);
        } finally {
          this.unmarkBusy(dbAddress);
        }
      },
    };
  }

  /**
   * Close a database for good, whether or not anybody follows it, for an
   * operator removal. The caller has put it in
   * {@link DatabaseService.removedDatabases} first, so nothing opens it again
   * meanwhile. A database held open is closed with its group
   * ({@link DatabaseService.closeUnfollowedDatabase}); the others in the group
   * are opened again when somebody follows them. Work on it (a sync, a heads
   * exchange) is waited for.
   *
   * @returns False when it was still open after `timeoutMs`.
   */
  async closeForRemoval(dbAddress: string, timeoutMs = 60_000): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const open =
        this.pinnedOpenDatabases.has(dbAddress) ||
        this.openInstances.has(dbAddress) ||
        this.closingDatabases.has(dbAddress) ||
        this.syncInFlight.has(dbAddress);
      if (!open) break;
      if (this.isShuttingDown || Date.now() > deadline) return false;
      if (this.pinnedOpenDatabases.has(dbAddress)) {
        await this.closeUnfollowedDatabase(dbAddress, "operator", () => false);
      } else {
        await this.closingDatabases.get(dbAddress);
      }
      if (this.pinnedOpenDatabases.has(dbAddress) || this.openInstances.has(dbAddress)) {
        await delay(250);
      }
    }
    this.closedUnfollowed.delete(dbAddress);
    return true;
  }

  /** Forget a removed database everywhere in memory and in the inventory. */
  forgetRemovedDatabase(dbAddress: string): void {
    this.pinnedDatabasesByAddress.delete(dbAddress);
    this.knownDatabasesByAddress.delete(dbAddress);
    this.knownDatabasePeers.delete(dbAddress);
    this.closedUnfollowed.delete(dbAddress);
    this.accessControllerByDatabase.delete(dbAddress);
    this.orbitDbNameByAddress.delete(dbAddress);
    this.recentTopicMessages.delete(dbAddress);
    this.inventory?.forgetDatabase(dbAddress);
  }

  /** Forget a media CID that was unpinned. */
  forgetUnpinnedMedia(cid: string): void {
    this.pinnedImageCids.delete(cid);
    this.queuedImageCids.delete(cid);
    this.inventory?.forgetMedia(cid);
  }

  /** Whether OrbitDB has this database open through the relay right now. */
  isOpenNow(dbAddress: string): boolean {
    return (
      this.pinnedOpenDatabases.has(dbAddress) ||
      this.openInstances.has(dbAddress) ||
      this.closingDatabases.has(dbAddress)
    );
  }

  /**
   * Open again, from disk, a database closed for want of a follower, and hold
   * it open: OrbitDB subscribes to its topic and exchanges heads with the
   * peers subscribed to it, and new entries are handled by the update
   * watcher. Its access-controller database, if it is an OrbitDB database,
   * is opened and held open first. Nothing is fetched or waited for beyond
   * the opens: the relay had the entries when it closed the database.
   *
   * The opens go through {@link DatabaseService.openDatabase}, so they wait
   * for a close of either that is running.
   *
   * @returns True when the database is held open now (also when something
   * else held it open meanwhile); false when it was not closed this way, or
   * could not be opened, and a sync should try.
   */
  async reopenClosedDatabase(dbAddress: string): Promise<boolean> {
    if (this.isShuttingDown) return false;
    if (this.pinnedOpenDatabases.has(dbAddress)) return true;
    if (!this.closedUnfollowed.has(dbAddress)) return false;
    if (this.removedDatabases.has(dbAddress)) return false;
    const accessController = await this.accessControllerDatabaseFor(dbAddress);
    if (accessController === undefined) return false;
    const busy = [dbAddress, ...(accessController ? [accessController] : [])];
    for (const address of busy) this.markBusy(address);
    let aclDb: any = null;
    let db: any = null;
    try {
      if (accessController) {
        aclDb = await this.retainOpenDatabase(accessController);
      }
      db = await this.retainOpenDatabase(dbAddress);
      if (this.isShuttingDown) return false;
      if (!this.pinnedOpenDatabases.has(dbAddress)) {
        this.holdOpen(dbAddress, db);
        this.watchDatabaseUpdates(dbAddress, db);
        db = null;
      }
      if (aclDb && accessController && !this.pinnedOpenDatabases.has(accessController)) {
        this.holdOpen(accessController, aclDb);
        this.watchDatabaseUpdates(accessController, aclDb);
        aclDb = null;
      }
      return true;
    } catch (error: any) {
      syncLog(
        "Could not open a closed database again from disk:",
        dbAddress,
        error?.message || String(error),
      );
      return false;
    } finally {
      // References not handed to the held-open database go back; one to the
      // instance something else holds open only lowers the count.
      for (const [address, instance] of [
        [dbAddress, db],
        [accessController, aclDb],
      ] as Array<[string | null, any]>) {
        if (instance == null || address == null) continue;
        if (this.pinnedOpenDatabases.get(address) === instance) {
          const count = (this.databaseUseCounts.get(address) ?? 1) - 1;
          if (count > 0) this.databaseUseCounts.set(address, count);
          else this.databaseUseCounts.delete(address);
        } else {
          await this.releaseOpenDatabase(address, instance);
        }
      }
      for (const address of busy) this.unmarkBusy(address);
    }
  }

  /**
   * Note a message that arrived on the topic of a held-open database. OrbitDB's
   * Sync queues each message behind the work it has already taken (a heads
   * exchange can take seconds), and stopping Sync drops the ones it has not
   * started on. A close applies them again from here
   * ({@link DatabaseService.applyMessagesLeftAtClose}). Kept for
   * {@link RECENT_TOPIC_MESSAGES_MS}, at most {@link RECENT_TOPIC_MESSAGES_MAX}
   * and {@link RECENT_TOPIC_MESSAGES_MAX_BYTES} per database, and only while
   * closing is switched on.
   */
  noteTopicMessage(dbAddress: string, data: Uint8Array | null | undefined): void {
    if (!this.closingEnabled || !(data instanceof Uint8Array)) return;
    if (!this.pinnedOpenDatabases.has(dbAddress)) return;
    this.touchHeldOpen(dbAddress);
    const now = Date.now();
    const kept = (this.recentTopicMessages.get(dbAddress) ?? []).filter(
      (message) => now - message.at < RECENT_TOPIC_MESSAGES_MS,
    );
    kept.push({ at: now, data });
    let bytes = kept.reduce((sum, message) => sum + message.data.byteLength, 0);
    while (
      kept.length > 0 &&
      (kept.length > RECENT_TOPIC_MESSAGES_MAX ||
        bytes > RECENT_TOPIC_MESSAGES_MAX_BYTES)
    ) {
      bytes -= kept.shift()!.data.byteLength;
    }
    if (kept.length > 0) this.recentTopicMessages.set(dbAddress, kept);
    else this.recentTopicMessages.delete(dbAddress);
  }

  /** Forget kept topic messages older than {@link RECENT_TOPIC_MESSAGES_MS}. */
  forgetOldTopicMessages(): void {
    const now = Date.now();
    for (const [dbAddress, kept] of this.recentTopicMessages) {
      const recent = kept.filter((message) => now - message.at < RECENT_TOPIC_MESSAGES_MS);
      if (recent.length === 0) this.recentTopicMessages.delete(dbAddress);
      else if (recent.length < kept.length) this.recentTopicMessages.set(dbAddress, recent);
    }
  }

  /**
   * Join the entries of the messages that arrived lately on a database's
   * topic, after its Sync was stopped and before it is closed. An entry the
   * log has is skipped by the log; a new one is joined (the access controller
   * decides, as for any entry) and announced as an update, as OrbitDB does.
   */
  private async applyMessagesLeftAtClose(dbAddress: string, db: any): Promise<void> {
    const messages = this.recentTopicMessages.get(dbAddress) ?? [];
    this.recentTopicMessages.delete(dbAddress);
    const log = db?.log;
    if (messages.length === 0 || typeof log?.joinEntry !== "function") return;
    for (const { data } of messages) {
      try {
        const entry = await Entry.decode(
          data,
          log.encryption?.replication?.decrypt,
          log.encryption?.data?.decrypt,
        );
        if (entry == null || (await log.has?.(entry.hash)) === true) continue;
        if (await log.joinEntry(entry)) db.events?.emit?.("update", entry);
      } catch (error: any) {
        syncLog(
          "Could not apply a message that arrived before a close:",
          dbAddress,
          error?.message || String(error),
        );
      }
    }
  }


  /**
   * Handle the entries of a database's update watcher that arrived too late
   * for its batch timer, before the database is closed: media pinned, proof
   * recorded. The database is still open and nothing more arrives.
   */
  private async handleUpdatesLeftAtClose(
    dbAddress: string,
    db: any,
  ): Promise<void> {
    const watcher = this.eventHandlers.get(dbAddress);
    if (watcher == null || watcher.db !== db) return;
    const updates = watcher.takePending();
    if (updates.length === 0) return;
    try {
      const records = updates.map((entry) => ({
        value: entry?.payload?.value ?? entry?.value ?? entry,
      }));
      this.rememberKnownDatabaseAddressesFromRecords(records);
      const extracted = this.extractImageCids(records);
      if (extracted.length > 0) {
        this.logDiscoveredMediaCids(dbAddress, extracted, "updates");
        this.enqueueImageCidsForPinning(extracted, dbAddress);
      }
      this.recordSyncProof(
        dbAddress,
        await this.snapshotLocalStateAfterSync(db, {
          updates,
          didReceiveUpdate: true,
        }),
      );
    } catch (error: any) {
      syncLog(
        "Failed to handle the last updates of a database before closing it:",
        dbAddress,
        error?.message || String(error),
      );
    }
  }

  /**
   * Store a snapshot as the database's replication proof. One without a
   * positive entry count — an update burst, or an empty scan — does not
   * replace an earlier positive proof; it only refreshes its timestamp.
   */
  private recordSyncProof(
    dbAddress: string,
    snapshot: DatabaseSyncSnapshot,
  ): void {
    const existingPinned = this.pinnedDatabasesByAddress.get(dbAddress);
    const shouldKeepExistingPositiveProof =
      (existingPinned?.entryCount ?? 0) > 0 &&
      (snapshot.entryCount == null || snapshot.entryCount === 0);
    // `origin` is first-write-wins. A proof reached while an explicit request
    // syncs the database (POST /pinning/sync) is attributed to the request;
    // everything else got here through passive pubsub discovery.
    this.inventory?.recordDatabase(dbAddress, {
      origin: this.requestedSyncs.has(dbAddress) ? "pinning-sync" : "pubsub",
      entryCount: snapshot.entryCount,
    });
    this.pinnedDatabasesByAddress.set(
      dbAddress,
      shouldKeepExistingPositiveProof
        ? {
            ...existingPinned!,
            lastSyncedAt: new Date().toISOString(),
          }
        : {
            address: dbAddress,
            lastSyncedAt: new Date().toISOString(),
            entryCount: snapshot.entryCount,
            lastRecord: snapshot.lastRecord,
            snapshotSource: snapshot.source,
          },
    );
  }

  /**
   * Handle a database's `update` events as they replicate, without a sync.
   *
   * Pubsub messages on a held-open database's topic no longer queue a sync
   * (#66), and that sync was what pinned media from new entries, refreshed the
   * replication proof and re-announced heads. This listener does those three
   * things instead, in batches of {@link HELD_OPEN_UPDATE_BATCH_MS}.
   *
   * A sync attaches it as soon as it opens the database, not only once it
   * decides to keep it open: entries that replicate between the end of the
   * sync's own update wait and that decision would otherwise be missed. While
   * a sync of the address is in flight the listener only pins media; the sync
   * records the proof and re-announces heads itself. Pins are deduplicated, so
   * an entry seen by both costs nothing extra.
   *
   * @param dbAddress - The database's address.
   * @param db - The open database. A different instance for the same address
   * replaces the earlier listener.
   */
  private watchDatabaseUpdates(dbAddress: string, db: any): void {
    if (typeof db?.events?.on !== "function") return;
    if (this.eventHandlers.get(dbAddress)?.db === db) return;
    this.unwatchDatabaseUpdates(dbAddress);

    let pending: any[] = [];
    const flush = async () => {
      this.updateTimers.delete(dbAddress);
      const updates = pending;
      pending = [];
      if (updates.length === 0 || this.isShuttingDown) return;

      const records = updates.map((entry) => ({
        value: entry?.payload?.value ?? entry?.value ?? entry,
      }));
      this.rememberKnownDatabaseAddressesFromRecords(records);
      const extracted = this.extractImageCids(records);
      if (extracted.length > 0) {
        this.logDiscoveredMediaCids(dbAddress, extracted, "updates");
        this.enqueueImageCidsForPinning(extracted, dbAddress);
      }

      if (this.syncInFlight.has(dbAddress)) return;
      this.recordSyncProof(
        dbAddress,
        await this.snapshotLocalStateAfterSync(db, {
          updates,
          didReceiveUpdate: true,
        }),
      );
      await this.republishHeadsToSubscribers(
        dbAddress,
        db,
        this.orbitDbNameByAddress.get(dbAddress) ?? db?.name ?? null,
      );
    };

    const onUpdate = (entry: any) => {
      if (entry) pending.push(entry);
      this.touchHeldOpen(dbAddress);
      if (this.updateTimers.has(dbAddress)) return;
      const timer = setTimeout(() => {
        flush().catch((error: any) => {
          syncLog(
            "Failed to handle updates of an open database:",
            dbAddress,
            error?.message || String(error),
          );
        });
      }, HELD_OPEN_UPDATE_BATCH_MS);
      timer.unref?.();
      this.updateTimers.set(dbAddress, timer);
    };

    db.events.on("update", onUpdate);
    this.watchJoinedEntries(dbAddress, db);
    this.eventHandlers.set(dbAddress, {
      db,
      onUpdate,
      takePending: () => {
        const updates = pending;
        pending = [];
        return updates;
      },
    });
  }

  /**
   * Pin the media of every entry a join adds to a database's log, not only of
   * the head it announces.
   *
   * OrbitDB emits `update` for the one entry handed to `log.joinEntry`. The
   * entries that join fetches by walking `next` and `refs` — a whole batch a
   * client wrote before it connected, behind a single head — are added to the
   * log without an event, so their media was never seen. The one place that
   * names each of them is the oplog's `addVerified`, which calls `persist` on
   * the log's entry storage once per newly verified entry (local appends go
   * through `setHead` and do not). Wrapping that `persist` collects exactly
   * the entries a join brought in, after the access controller and signature
   * checks, without a `db.all()` scan.
   *
   * Collected entries are read back and scanned in batches of
   * {@link HELD_OPEN_UPDATE_BATCH_MS}. The head is among them and is also seen
   * as an update; pins are deduplicated, so that costs nothing. Idempotent per
   * log; it stays installed for the life of the log.
   *
   * @param dbAddress - The database's address, for attribution and logs.
   * @param db - The open database.
   */
  private watchJoinedEntries(dbAddress: string, db: any): void {
    const log = db?.log;
    const storage = log?.storage;
    if (
      storage == null ||
      typeof log.get !== "function" ||
      this.joinedEntryWatches.has(storage)
    ) {
      return;
    }

    const scan = async (hashes: string[]) => {
      for (let i = 0; i < hashes.length; i += JOINED_ENTRY_SCAN_CHUNK) {
        if (this.isShuttingDown) return;
        const records: any[] = [];
        for (const hash of hashes.slice(i, i + JOINED_ENTRY_SCAN_CHUNK)) {
          try {
            const entry = await log.get(hash);
            if (entry != null) {
              records.push({ value: entry?.payload?.value ?? entry });
            }
          } catch (error: any) {
            syncLog(
              "Could not read a joined entry to scan it for media:",
              dbAddress,
              hash,
              error?.message || String(error),
            );
          }
        }
        if (records.length === 0) continue;
        this.rememberKnownDatabaseAddressesFromRecords(records);
        const extracted = this.extractImageCids(records);
        if (extracted.length > 0) {
          this.logDiscoveredMediaCids(dbAddress, extracted, "joined entries");
          this.enqueueImageCidsForPinning(extracted, dbAddress);
        }
      }
    };

    const watch: JoinedEntryWatch = {
      pending: new Set(),
      timer: undefined,
      flush: async () => {
        if (watch.timer !== undefined) {
          clearTimeout(watch.timer);
          watch.timer = undefined;
        }
        const hashes = Array.from(watch.pending);
        watch.pending.clear();
        if (hashes.length > 0 && !this.isShuttingDown) await scan(hashes);
      },
    };

    const persist =
      typeof storage.persist === "function" ? storage.persist : null;
    try {
      storage.persist = async (hash: any, ...rest: any[]) => {
        if (typeof hash === "string") {
          watch.pending.add(hash);
          if (watch.timer === undefined) {
            watch.timer = setTimeout(() => {
              watch.timer = undefined;
              watch.flush().catch((error: any) => {
                syncLog(
                  "Failed to scan joined entries for media:",
                  dbAddress,
                  error?.message || String(error),
                );
              });
            }, HELD_OPEN_UPDATE_BATCH_MS);
            watch.timer.unref?.();
          }
        }
        if (persist) return await persist.call(storage, hash, ...rest);
      };
    } catch {
      // A frozen storage: joined entries stay unseen, as before.
      return;
    }
    this.joinedEntryWatches.set(storage, watch);
  }

  /** Detach {@link DatabaseService.watchDatabaseUpdates} from an address. */
  private unwatchDatabaseUpdates(dbAddress: string): void {
    const watcher = this.eventHandlers.get(dbAddress);
    if (watcher) {
      watcher.db?.events?.off?.("update", watcher.onUpdate);
      this.eventHandlers.delete(dbAddress);
    }
    const timer = this.updateTimers.get(dbAddress);
    if (timer !== undefined) {
      clearTimeout(timer);
      this.updateTimers.delete(dbAddress);
    }
  }

  /**
   * List the on-demand heads libp2p protocol ids for every database the relay
   * currently knows about (one per known address, of the form
   * `/orbitdb/heads/orbitdb/<hash>`). Used to advertise/handle the on-demand
   * heads protocol so peers can pull heads even after the relay closed the DB.
   *
   * @returns An array of protocol id strings.
   */
  getKnownHeadsProtocols(): string[] {
    return Array.from(this.knownDatabasesByAddress).map(
      (dbAddress) => `${ORBITDB_HEADS_PREFIX}${dbAddress}`,
    );
  }

  /**
   * Whether a libp2p protocol id is an on-demand heads protocol for a database
   * this relay knows about.
   *
   * @param protocol - A libp2p protocol id to test.
   * @returns True when it parses to a known `/orbitdb/` database address.
   */
  isKnownHeadsProtocol(protocol: string): boolean {
    const dbAddress = this.dbAddressFromHeadsProtocol(protocol);
    return dbAddress != null && this.knownDatabasesByAddress.has(dbAddress);
  }

  /**
   * Handle an inbound on-demand heads-protocol stream for a database the relay
   * has replicated but may have since closed.
   *
   * A browser reconnecting after downtime dials `/orbitdb/heads/<address>` to
   * pull the latest heads. The relay may not have that database open, so this
   * method (re)opens it to serve the request: it ensures a connection back to
   * the requesting peer, retains the database open, waits for OrbitDB to
   * register the real heads-protocol handler and invokes it.
   *
   * The open does not end with that exchange. It subscribes the relay to the
   * database's topic, and the subscribers dial their own exchanges, which
   * OrbitDB's handler takes while this one is still running. A head that
   * arrives on one of them after the database closed is joined against a
   * closed log and lost, and the peer that sent it does not send it again.
   * So the database stays open until nothing is in flight any more
   * ({@link DatabaseService.waitForHeadsInFlight}). If it then holds entries,
   * it is handled like a sync pass that received updates
   * ({@link DatabaseService.holdOnDemandDatabaseIfReplicated}); otherwise it
   * is released.
   *
   * @param protocol - The dialed heads protocol id (must map to a known DB).
   * @param context - The stream and its connection, as libp2p 3 hands them to
   * a handler; `connection.remotePeer` identifies the caller so the relay can
   * dial back if needed. Both reach OrbitDB's handler as separate arguments.
   * @param getRegisteredHandler - Lookup for OrbitDB's own handler registered
   * for `protocol`; may throw until registration completes (polled with a
   * timeout).
   * @throws If no replicated database is known for `protocol`, or the handler
   * does not register within the timeout.
   */
  async handleOnDemandHeadsProtocol(
    protocol: string,
    context: { stream: unknown; connection?: { remotePeer?: unknown } },
    getRegisteredHandler: (protocol: string) => any,
  ): Promise<void> {
    const dbAddress = this.dbAddressFromHeadsProtocol(protocol);
    if (dbAddress == null || !this.knownDatabasesByAddress.has(dbAddress)) {
      throw new Error(`No replicated database known for protocol ${protocol}`);
    }
    if (this.removedDatabases.has(dbAddress)) {
      throw new Error(`Database removed by the operator: ${dbAddress}`);
    }
    // While the disk is full a database the relay holds is still served
    // (its entries are refused at the join); one it does not hold is not
    // taken in.
    if (this.storageAdmission?.isFrozen() && !(await this.holdsOnDisk(dbAddress))) {
      this.storageAdmission.noteRefused("database", dbAddress);
      throw new Error(`Storage full; not taking in ${dbAddress}`);
    }

    await this.ensurePeerConnection(context?.connection?.remotePeer);

    this.markBusy(dbAddress);
    let db: any;
    try {
      db = await this.retainOpenDatabase(dbAddress);
    } catch (error) {
      this.unmarkBusy(dbAddress);
      throw error;
    }
    const updates: any[] = [];
    const onUpdate = (entry: any) => {
      if (entry) updates.push(entry);
    };
    db?.events?.on?.("update", onUpdate);
    let heldOpen = false;
    try {
      try {
        const handlerRecord = await this.waitForRegisteredHeadsHandler(
          protocol,
          getRegisteredHandler,
        );
        await handlerRecord.handler(context.stream, context.connection);
      } finally {
        await this.waitForHeadsInFlight(dbAddress, db, {
          ignoreStream: context.stream,
          quietMs: HEADS_IN_FLIGHT_QUIET_MS,
        });
        heldOpen = await this.holdOnDemandDatabaseIfReplicated(
          dbAddress,
          db,
          updates,
        );
      }
    } finally {
      db?.events?.off?.("update", onUpdate);
      try {
        if (!heldOpen) {
          await this.releaseOpenDatabase(dbAddress, db, context.stream);
        }
      } finally {
        this.unmarkBusy(dbAddress);
      }
    }
  }

  /**
   * Decide what becomes of a database the on-demand heads handler opened, once
   * nothing is in flight for it any more.
   *
   * A database that now holds entries is treated like the end of a sync pass
   * that received updates: media in the new entries is queued for pinning, the
   * local state is recorded as the replication proof, the database is kept
   * open (so OrbitDB keeps answering its heads protocol and receives later
   * messages on its topic), and heads that arrived are re-announced to the
   * topic's subscribers. Subscribers that exchanged heads with the relay
   * before it had them will not ask again (orbitdb/orbitdb#1255).
   *
   * @param dbAddress - The database's address.
   * @param db - The database, retained by the on-demand handler.
   * @param updates - `update` events seen while the handler held it.
   * @returns True when the database is kept open; the handler's reference then
   * becomes the one the held-open database keeps. False when the caller must
   * release it, including when someone else already holds it open.
   */
  private async holdOnDemandDatabaseIfReplicated(
    dbAddress: string,
    db: any,
    updates: any[],
  ): Promise<boolean> {
    if (this.isShuttingDown || !db) return false;
    // Already held open: its update watcher handles what arrived.
    if (this.pinnedOpenDatabases.get(dbAddress) === db) return false;

    const snapshot = await this.snapshotLocalStateAfterSync(db, {
      updates: [],
      didReceiveUpdate: false,
    });
    const receivedUpdate = updates.length > 0;
    if (!receivedUpdate && (snapshot.entryCount ?? 0) === 0) return false;

    const dbName =
      this.orbitDbNameByAddress.get(dbAddress) ??
      (typeof db?.name === "string" && db.name ? db.name : null);
    if (receivedUpdate) {
      const records = updates.map((entry) => ({
        value: entry?.payload?.value ?? entry?.value ?? entry,
      }));
      this.rememberKnownDatabaseAddressesFromRecords(records);
      const extracted = this.extractImageCids(records);
      if (extracted.length > 0) {
        this.logDiscoveredMediaCids(dbAddress, extracted, "updates");
        this.enqueueImageCidsForPinning(extracted, dbAddress);
      }
    }
    this.recordSyncProof(dbAddress, snapshot);
    // Its access-controller database first, so that nobody sees the database
    // held open without it.
    await this.holdAccessControllerDatabaseOf(dbAddress, db);
    if (this.isShuttingDown) return false;
    if (this.pinnedOpenDatabases.has(dbAddress)) return false;
    this.holdOpen(dbAddress, db);
    this.watchDatabaseUpdates(dbAddress, db);
    syncLog(
      "Holding database open after an on-demand heads exchange:",
      inspect(
        {
          dbAddress,
          dbName,
          entryCount: snapshot.entryCount,
          updates: updates.length,
        },
        { depth: null, colors: false, compact: false },
      ),
    );
    if (receivedUpdate) {
      await this.republishHeadsToSubscribers(dbAddress, db, dbName);
    }
    return true;
  }

  /**
   * Hold open the OrbitDB database a database's access controller reads, as a
   * sync pass holds the one it pre-opened, unless it is held open already.
   *
   * The on-demand heads handler held only the database. When it got there
   * before the sync of the same database (whose access-controller open had
   * failed, or was still running), the relay held the database without its
   * controller database: until a later sync pass, or for good when none came,
   * since a failed sync is not run again for a database held open. Seen as
   * `mocha/shared-access-controller-release.mjs` and
   * `mocha/shared-access-controller.mjs` failing now and then with "the relay
   * does not hold the controller database open". OrbitDB opened it with the
   * database, so the open here hands out that instance.
   *
   * @param dbAddress - The database about to be held open.
   * @param db - The database.
   */
  private async holdAccessControllerDatabaseOf(dbAddress: string, db: any): Promise<void> {
    const aclAddress = this.accessControllerDatabaseOf(db);
    if (!aclAddress || aclAddress === dbAddress) return;
    if (this.pinnedOpenDatabases.has(aclAddress)) return;
    this.markBusy(aclAddress);
    try {
      let aclDb: any;
      try {
        aclDb = await this.retainOpenDatabase(aclAddress);
      } catch (error: any) {
        syncLog(
          "Could not hold the access-controller database open with its database:",
          inspect(
            { dbAddress, aclAddress, error: error?.message || String(error) },
            { depth: null, colors: false, compact: false },
          ),
        );
        return;
      }
      if (this.isShuttingDown || this.pinnedOpenDatabases.has(aclAddress)) {
        await this.releaseOpenDatabase(aclAddress, aclDb);
        return;
      }
      this.holdOpen(aclAddress, aclDb);
      this.watchDatabaseUpdates(aclAddress, aclDb);
    } finally {
      this.unmarkBusy(aclAddress);
    }
  }

  /**
   * Build the callback bundle that backs the pinning HTTP API exposed by the
   * {@link MetricsServer}. The returned handlers are thin adapters over this
   * service's state:
   *   - `getStats` — totals for pinned databases, sync operations, failed syncs
   *     and pinned media CIDs.
   *   - `getDatabases` — all pinned-database records, or a single record looked
   *     up by (optionally URL-encoded) address.
   *   - `syncDatabase` — force a fresh sync of one address and return a
   *     structured result; if the first pass produces no local proof it retries
   *     once after topic/heads registration.
   *   - `streamPinnedCid` — gateway read of locally-pinned IPFS content.
   *
   * @returns A {@link PinningHttpHandlers} object wired to this instance.
   */
  /**
   * Pin counts, kept apart by where each number comes from.
   *
   * These are four different claims about one database and they routinely
   * disagree, which is the point of reporting them separately:
   *   - `syncHistory` — this process has synced it (lost on restart).
   *   - `heldOpen` — its OrbitDB handle is open right now.
   *   - `inventoryDatabases` — the durable record says the relay holds it.
   *   - `heliaPinned` — Helia's own pin set, the only one that is on disk.
   * A relay that has just restarted reports 0, 0, 120, 4000.
   */
  pinCounts(): Record<string, number | null> {
    const inventory = this.inventory?.summary() ?? null;
    const usage = this.storageUsage?.snapshot() ?? null;
    return {
      syncHistory: this.pinnedDatabasesByAddress.size,
      heldOpen: this.pinnedOpenDatabases.size,
      openDatabases: this.databaseContexts.size,
      mediaPinnedInProcess: this.pinnedImageCids.size,
      inventoryDatabases: inventory?.databases ?? null,
      inventoryMedia: inventory?.mediaCids ?? null,
      inventoryMediaPinned: inventory?.pinnedMediaCids ?? null,
      heliaPinned: usage?.pins.heliaPinned ?? null,
    };
  }

  /**
   * Count the pins Helia holds.
   *
   * Iterating the whole pin set is the expensive part of the S3 figures, so
   * this is only ever called by {@link StorageUsageTracker} on its interval,
   * never from a request handler.
   */
  async countHeliaPins(): Promise<number> {
    const pins = this.ipfs?.pins;
    if (!pins?.ls) throw new Error("helia pins unavailable");
    let total = 0;
    for await (const _pin of pins.ls()) total += 1;
    return total;
  }

  createPinningHttpHandlers(): PinningHttpHandlers {
    return {
      getStats: () => ({
        totalPinned: this.pinnedDatabasesByAddress.size,
        syncOperations: this.pinningSyncOperations,
        failedSyncs: this.pinningFailedSyncs,
        pinnedMediaCids: Array.from(this.pinnedImageCids),
        timestamp: new Date().toISOString(),
        // S3: what the relay holds, and how big it is. `pins` keeps the four
        // numbers apart on purpose — a sync history, a held-open database, an
        // inventory record and a Helia pin are four different claims, and
        // conflating them is what made the old `totalPinned` unusable as a
        // storage figure.
        pins: this.pinCounts(),
        // Databases closed for want of a follower, and opened again. Counted
        // since this process started; `closedNow` are on disk and closed.
        heldOpen: {
          open: this.pinnedOpenDatabases.size,
          closedNow: this.closedUnfollowed.size,
          ...this.heldOpenCounters,
          // Connected peers whose subscriptions could not be read: nothing
          // is closed while there are any.
          peersWithUnreadableSubscriptions:
            this.peersWithUnreadableSubscriptions?.() ?? 0,
        },
        inventory: this.inventory?.summary() ?? null,
        // Null until the first measurement completes; `stale` and `ageMs` say
        // how old the figures are rather than making the caller wait for new
        // ones.
        storage: this.storageUsage?.snapshot() ?? null,
        storageAdmission: this.storageAdmission?.state() ?? null,
        removedDatabases: this.removedDatabases.size,
      }),
      getInventoryDatabases: (opts) => {
        const inventory = this.inventory;
        if (!inventory) return null;
        return inventory.listDatabases(opts ?? {});
      },
      getInventoryMedia: (opts) => {
        const inventory = this.inventory;
        if (!inventory) return null;
        const page = inventory.listMedia(opts ?? {});
        return {
          ...page,
          records: page.records.map((record) => ({
            ...record,
            // Reconciled against this process's own pin set, so a record the
            // inventory calls pinned but Helia has lost is visible as such.
            pinnedInProcess: this.pinnedImageCids.has(record.cid),
          })),
        };
      },
      getDatabases: (opts?: { address?: string }) => {
        const raw = opts?.address?.trim();
        if (!raw) {
          const databases = Array.from(this.pinnedDatabasesByAddress.values());
          return { databases, total: databases.length };
        }
        let addr = raw;
        try {
          addr = decodeURIComponent(raw);
        } catch {
          /* keep raw */
        }
        const entry = this.pinnedDatabasesByAddress.get(addr);
        if (entry) {
          return { databases: [entry], total: 1 };
        }
        return { databases: [], total: 0 };
      },
      syncDatabase: async (dbAddress: string) => {
        if (!isDatabaseAddress(dbAddress)) {
          return {
            ok: false,
            error: "Not the address of an OrbitDB database",
          };
        }
        const refused = this.syncRefusal(dbAddress);
        if (refused != null) {
          return {
            ok: false,
            refused,
            error:
              refused === "storage-full"
                ? "The relay storage is full; it accepts no new data until space is back"
                : "This database was removed by the relay operator",
          };
        }
        // Noted, not recorded: the inventory gets its record when a sync has
        // a proof ({@link DatabaseService.recordSyncProof}), attributed to
        // this request rather than to the pubsub traffic the sync produces.
        // A record written before the sync said the relay had a database it
        // may never get.
        this.requestedSyncs.set(
          dbAddress,
          (this.requestedSyncs.get(dbAddress) ?? 0) + 1,
        );
        try {
          let r = await this.syncAllOrbitDBRecordsWithResult(dbAddress, {
            requireFresh: true,
          });
          const hasLocalProof =
            (r.entryCount ?? 0) > 0 ||
            r.lastRecord != null ||
            r.extractedMediaCids.length > 0;
          if (r.success && !hasLocalProof) {
            syncLog(
              "Explicit sync produced no local records; starting one fresh pass after topic/heads registration:",
              dbAddress,
            );
            r = await this.syncAllOrbitDBRecordsWithResult(dbAddress, {
              requireFresh: true,
            });
          }
          if (!r.success) {
            return { ok: false, error: "Sync failed" };
          }
          return {
            ok: true,
            receivedUpdate: r.receivedUpdate,
            fallbackScanUsed: r.fallbackScanUsed,
            extractedMediaCids: r.extractedMediaCids,
            entryCount: r.entryCount,
            lastRecord: r.lastRecord,
            snapshotSource: r.snapshotSource,
            ...(r.coalesced ? { coalesced: true } : {}),
          };
        } catch (e: any) {
          return { ok: false, error: e?.message || String(e) };
        } finally {
          const requests = (this.requestedSyncs.get(dbAddress) ?? 1) - 1;
          if (requests > 0) this.requestedSyncs.set(dbAddress, requests);
          else this.requestedSyncs.delete(dbAddress);
        }
      },
      hasEntry: async (dbAddress: string, entryHash: string) => {
        if (!isDatabaseAddress(dbAddress)) {
          return {
            ok: false,
            hasEntry: null,
            error: "Not the address of an OrbitDB database",
          };
        }
        if (!isCidText(entryHash)) {
          return { ok: false, hasEntry: null, error: "Not the hash of an entry" };
        }
        return this.hasLocalOrbitDBEntry(dbAddress, entryHash);
      },
      streamPinnedCid: async (cidStr: string, pathWithin?: string) => {
        if (!isCidText(cidStr)) {
          return { ok: false, status: 400, error: "Invalid CID" };
        }
        return this.streamPinnedIpfsContent(cidStr, pathWithin);
      },
    };
  }

  /**
   * POST `/pinning/has-entry` — is this exact OrbitDB entry hash in the relay's
   * local snapshot of `dbAddress`?
   *
   * `/pinning/sync` already reports a snapshot, but only its *last* record, so a
   * caller asking "did you replicate entry X" could only compare against
   * `lastRecord.hash`. That answers a narrower question — "is X the newest entry
   * you hold" — and goes permanently false for X the moment any later entry
   * arrives. A client watching several entries could therefore never prove the
   * earlier ones, no matter how long it waited.
   *
   * Read-only and outside the sync path on purpose: it scans the already-open
   * database rather than forcing a sync, so it cannot disturb coalescing,
   * in-flight dedup, or the pinned-record bookkeeping.
   *
   * @param dbAddress - OrbitDB address to look in.
   * @param entryHash - Exact entry hash to look for.
   * @returns `hasEntry` true/false when a scan was possible, null when it was
   * not — see {@link PinningHasEntryResult} on why those are not the same.
   */
  private async hasLocalOrbitDBEntry(
    dbAddress: string,
    entryHash: string,
  ): Promise<PinningHasEntryResult> {
    const db = this.pinnedOpenDatabases.get(dbAddress);
    if (!db) {
      // Closed because nobody followed it, or not opened since a restart.
      if (await this.holdsOnDisk(dbAddress)) {
        const onDisk = await this.hasEntryInLocalBlockstore(dbAddress, entryHash);
        if (onDisk != null) {
          return {
            ok: true,
            hasEntry: onDisk,
            entryCount: null,
            source: "blockstore (database closed)",
          };
        }
      }
      return {
        ok: true,
        hasEntry: null,
        entryCount: null,
        source: "database-not-open",
      };
    }

    const matches = (row: any): boolean =>
      row != null && typeof row === "object" && row.hash === entryHash;

    this.markBusy(dbAddress);
    try {
      return await this.scanForEntry(db, matches);
    } finally {
      this.unmarkBusy(dbAddress);
    }
  }

  /**
   * Whether an entry of a database that is not open is on the relay's disk,
   * read from the local blockstore without opening the database or asking
   * the network. The entry counts only if it belongs to this database: its
   * log id is the database's address.
   *
   * This says "the relay holds this entry", not "this entry is in the open
   * database's current state", which is what the scan of an open database
   * answers.
   *
   * @returns true or false, or null when the blockstore cannot say (none
   * attached, or the hash is not a CID).
   */
  private async hasEntryInLocalBlockstore(
    dbAddress: string,
    entryHash: string,
  ): Promise<boolean | null> {
    const blockstore = this.localBlockstore;
    if (blockstore == null || typeof blockstore.get !== "function") return null;
    let cid: CID;
    try {
      cid = CID.parse(entryHash, base58btc);
    } catch {
      return null;
    }
    try {
      if ((await blockstore.has(cid)) !== true) return false;
      const bytes = await collectUint8Array(await blockstore.get(cid));
      const { value } = await Block.decode({ bytes, codec: dagCbor, hasher: sha256 });
      return (value as { id?: unknown } | null)?.id === dbAddress;
    } catch {
      return null;
    }
  }

  /** The scan of {@link DatabaseService.hasLocalOrbitDBEntry}, on an open database. */
  private async scanForEntry(
    db: any,
    matches: (row: any) => boolean,
  ): Promise<PinningHasEntryResult> {
    if (typeof db.all === "function") {
      try {
        const all = await db.all();
        const rows = Array.isArray(all) ? all : [];
        return {
          ok: true,
          hasEntry: rows.some(matches),
          entryCount: rows.length,
          source: "db.all()",
        };
      } catch (e: any) {
        return {
          ok: false,
          hasEntry: null,
          entryCount: null,
          error: e?.message || String(e),
          source: `db.all() error`,
        };
      }
    }

    if (typeof db.iterator === "function") {
      try {
        let count = 0;
        for await (const entry of db.iterator()) {
          count++;
          if (matches(entry)) {
            return {
              ok: true,
              hasEntry: true,
              entryCount: count,
              source: "iterator",
            };
          }
          if (count >= 100_000) break;
        }
        return {
          ok: true,
          // A truncated walk that found nothing has not proven absence, so the
          // answer stays unknown rather than becoming a false negative.
          hasEntry: count >= 100_000 ? null : false,
          entryCount: count,
          source: count >= 100_000 ? "iterator (stopped at 100k)" : "iterator",
        };
      } catch (e: any) {
        return {
          ok: false,
          hasEntry: null,
          entryCount: null,
          error: e?.message || String(e),
          source: "iterator error",
        };
      }
    }

    return {
      ok: true,
      hasEntry: null,
      entryCount: null,
      source: "database exposes neither all() nor iterator()",
    };
  }

  /**
   * GET `/ipfs/<cid>` — stream content only when the CID is pinned in Helia and all bytes come from the local blockstore.
   */
  private async streamPinnedIpfsContent(
    cidStr: string,
    pathWithin?: string,
  ): Promise<StreamPinnedCidResult> {
    if (!this.ipfs?.pins?.isPinned || !this.ipfs?.blockstore?.get) {
      return { ok: false, status: 503, error: "IPFS node not available" };
    }

    let cid: CID;
    try {
      cid = CID.parse(cidStr);
    } catch {
      return { ok: false, status: 400, error: "Invalid CID" };
    }

    let pinned: boolean;
    try {
      pinned = await this.ipfs.pins.isPinned(cid);
    } catch {
      return { ok: false, status: 500, error: "Pin check failed" };
    }
    if (!pinned) {
      return { ok: false, status: 404, error: "CID is not pinned locally" };
    }

    const ufs = unixfs(this.ipfs);
    const statOpts = {
      offline: true as const,
      ...(pathWithin ? { path: pathWithin } : {}),
    };

    try {
      const st = await ufs.stat(cid, statOpts);
      if (st.type === "directory") {
        return {
          ok: false,
          status: 400,
          error:
            "Directory download is not supported; specify a file path under the CID",
        };
      }
      const chunks = ufs.cat(cid, {
        offline: true,
        ...(pathWithin ? { path: pathWithin } : {}),
      });
      return { ok: true, contentType: "application/octet-stream", chunks };
    } catch {
      try {
        if (pathWithin) {
          return {
            ok: false,
            status: 404,
            error: "Content not available locally at path",
          };
        }
        const block = await this.ipfs.blockstore.get(cid, { offline: true });
        async function* single() {
          yield block;
        }
        return {
          ok: true,
          contentType: "application/octet-stream",
          chunks: single(),
        };
      } catch {
        return {
          ok: false,
          status: 404,
          error: "Content not available locally",
        };
      }
    }
  }

  /**
   * Same as {@link syncAllOrbitDBRecords} but returns structured result for HTTP `/pinning/sync`
   * and observability.
   */
  private async syncAllOrbitDBRecordsWithResult(
    dbAddress: string,
    options: { requireFresh?: boolean } = {},
  ): Promise<{
    success: boolean;
    receivedUpdate: boolean;
    fallbackScanUsed: boolean;
    extractedMediaCids: string[];
    entryCount: number | null;
    lastRecord: Record<string, unknown> | null;
    snapshotSource: string;
    coalesced?: boolean;
    refused?: "storage-full" | "database-removed";
  }> {
    const refused = this.syncRefusal(dbAddress);
    if (refused != null) {
      return {
        success: false,
        receivedUpdate: false,
        fallbackScanUsed: false,
        extractedMediaCids: [],
        entryCount: null,
        lastRecord: null,
        snapshotSource: `refused: ${refused}`,
        refused,
      };
    }
    const empty = {
      success: false as const,
      receivedUpdate: false,
      fallbackScanUsed: false,
      extractedMediaCids: [] as string[],
      entryCount: null,
      lastRecord: null,
      snapshotSource: "not-synced",
    };
    // Nothing is remembered, fetched or opened for a string that is no
    // database's address.
    if (!isDatabaseAddress(dbAddress)) {
      return { ...empty, snapshotSource: "refused: not a database address" };
    }
    if (this.isShuttingDown) return empty;
    const existing = this.syncInFlight.get(dbAddress);
    if (existing) {
      const ageMs = Date.now() - existing.startedAt;
      syncLog(
        ageMs < SYNC_IN_FLIGHT_STALE_MS
          ? "Sync already in progress for database, skipping duplicate request:"
          : "Sync still in progress past stale threshold, coalescing to avoid duplicate database open:",
        dbAddress,
      );
      if (options.requireFresh) {
        syncLog(
          "Explicit sync waiting for the in-progress sync before starting a fresh pass:",
          dbAddress,
        );
        await this.withTimeout(
          existing.promise,
          SYNC_IN_FLIGHT_STALE_MS,
          `In-progress sync for ${dbAddress}`,
        );
        // The owner removes its record in a finally block after resolving the
        // shared promise. Yield once so that cleanup runs before the fresh pass.
        await delay(0);
        if (this.syncInFlight.get(dbAddress) === existing) {
          this.syncInFlight.delete(dbAddress);
        }
        return await this.syncAllOrbitDBRecordsWithResult(dbAddress);
      }

      await this.waitForCoalescedInFlight(
        existing.promise,
        COALESCED_SYNC_WAIT_MS,
      );
    }

    const afterCoalesced = this.syncInFlight.get(dbAddress);
    if (afterCoalesced && afterCoalesced === existing) {
      const pinned = this.pinnedDatabasesByAddress.get(dbAddress);
      return {
        success: Boolean(pinned),
        receivedUpdate: false,
        fallbackScanUsed: false,
        extractedMediaCids: [],
        entryCount: pinned?.entryCount ?? null,
        lastRecord: pinned?.lastRecord ?? null,
        snapshotSource:
          pinned?.snapshotSource ?? "coalesced-without-pinned-record",
        coalesced: true,
      };
    }

    const syncPromise = (async (): Promise<{
      success: boolean;
      receivedUpdate: boolean;
      fallbackScanUsed: boolean;
      extractedMediaCids: string[];
      entryCount: number | null;
      lastRecord: Record<string, unknown> | null;
      snapshotSource: string;
    }> => {
      this.pinningSyncOperations++;
      this.rememberKnownDatabaseAddress(dbAddress);
      const manifest = await this.loadManifest(dbAddress);
      let dbName: string | null =
        typeof manifest?.name === "string" && manifest.name
          ? manifest.name
          : null;
      syncLog(
        "Starting sync for database:",
        inspect(
          { dbAddress, dbName },
          { depth: null, colors: false, compact: false },
        ),
      );
      const endTimer = this.metrics.startSyncTimer("all_databases");
      let db: any;
      let aclDb: any;
      let success = false;
      let receivedUpdate = false;
      let fallbackScanUsed = false;
      let extractedMediaCids: string[] = [];
      let snapshot: DatabaseSyncSnapshot = {
        entryCount: null,
        lastRecord: null,
        source: "not-snapshotted",
      };

      const aclDbAddress = this.normalizeOrbitdbAccessAddress(
        manifest?.accessController || null,
      );
      this.rememberKnownDatabaseAddress(aclDbAddress);
      // Neither is closed for want of a follower while this sync works on it.
      const busy = [dbAddress, ...(aclDbAddress ? [aclDbAddress] : [])];
      for (const address of busy) this.markBusy(address);

      try {
        aclDb = await this.preOpenAccessController(dbAddress, { manifest });
        if (aclDb && aclDbAddress) this.watchDatabaseUpdates(aclDbAddress, aclDb);
        syncLog(
          "Opening database:",
          inspect(
            { dbAddress, dbName },
            { depth: null, colors: false, compact: false },
          ),
        );
        db = await this.retainOpenDatabase(dbAddress);
        this.watchDatabaseUpdates(dbAddress, db);
        if (options.requireFresh) {
          await this.reconnectKnownDatabasePeers(dbAddress);
        }
        if (typeof db?.name === "string" && db.name) {
          dbName = db.name;
        }
        syncLog(
          "Opened database:",
          inspect(
            { dbAddress, dbName },
            { depth: null, colors: false, compact: false },
          ),
        );
        this.installAccessControllerDebugHooks(db, dbAddress);

        syncLog(
          "Waiting for database update event:",
          inspect(
            { dbAddress, dbName },
            { depth: null, colors: false, compact: false },
          ),
        );
        const { didReceiveUpdate, updates } = await this.waitForUpdateEvent(
          db,
          undefined,
          dbAddress,
        );
        if (!didReceiveUpdate) {
          syncLog(
            "No update event received within timeout:",
            inspect(
              { dbAddress, dbName },
              { depth: null, colors: false, compact: false },
            ),
          );
        } else {
          syncLog(
            "Received update event for database:",
            inspect(
              { dbAddress, dbName },
              { depth: null, colors: false, compact: false },
            ),
            "updates:",
            updates.length,
          );
        }

        if (didReceiveUpdate) {
          receivedUpdate = true;
          const updateRecords = updates.map((entry) => ({
            value: entry?.payload?.value ?? entry?.value ?? entry,
          }));
          this.rememberKnownDatabaseAddressesFromRecords(updateRecords);
          const extractedEntries = this.extractImageCids(updateRecords);
          extractedMediaCids = extractedEntries.map((e) => e.cid);
          this.logDiscoveredMediaCids(dbAddress, extractedEntries, "updates");
          if (extractedEntries.length === 0 && updateRecords.length > 0) {
            this.logMediaExtractionMiss(
              dbAddress,
              dbName,
              "updates",
              updateRecords,
            );
          }
          this.enqueueImageCidsForPinning(extractedEntries, dbAddress);
        } else if (typeof db?.all === "function") {
          // HTTP sync often runs after the writer already replicated; no new `update` may fire.
          syncLog(
            "Falling back to db.all() scan for media CIDs:",
            inspect(
              { dbAddress, dbName },
              { depth: null, colors: false, compact: false },
            ),
          );
          try {
            const all = await db.all();
            const rows = Array.isArray(all) ? all : [];
            const scanRecords = rows.map((row: any) => ({
              value: row?.value ?? row,
            }));
            this.rememberKnownDatabaseAddressesFromRecords(scanRecords);
            const scanEntries = this.extractImageCids(scanRecords);
            extractedMediaCids = scanEntries.map((e) => e.cid);
            if (rows.length === 0) {
              syncLog(
                "db.all() fallback: 0 rows",
                inspect(
                  { dbAddress, dbName },
                  { depth: null, colors: false, compact: false },
                ),
              );
            } else {
              fallbackScanUsed = true;
              if (extractedMediaCids.length > 0) {
                this.logDiscoveredMediaCids(dbAddress, scanEntries, "db.all");
                this.enqueueImageCidsForPinning(scanEntries, dbAddress);
              } else {
                this.logMediaExtractionMiss(
                  dbAddress,
                  dbName,
                  "db.all",
                  scanRecords,
                );
              }
            }
          } catch (scanErr: any) {
            syncLog(
              "db.all() fallback failed:",
              inspect(
                { dbAddress, dbName },
                { depth: null, colors: false, compact: false },
              ),
              scanErr?.message || scanErr,
            );
          }
        }

        if (db) {
          snapshot = await this.snapshotLocalStateAfterSync(db, {
            updates,
            didReceiveUpdate,
          });
          if (loggingConfig.enableSyncLogs) {
            syncLog(
              "Sync local state summary: %s",
              inspect(
                {
                  dbAddress,
                  dbName,
                  entryCount: snapshot.entryCount,
                  lastRecord: snapshot.lastRecord,
                  snapshotSource: snapshot.source,
                },
                { depth: 10, colors: false, compact: false },
              ),
            );
          }
        }

        this.metrics.trackSync("documents", "success");
        endTimer();
        this.recordSyncProof(dbAddress, snapshot);
        const hasReplicatedState =
          (snapshot.entryCount ?? 0) > 0 ||
          snapshot.lastRecord != null ||
          receivedUpdate ||
          extractedMediaCids.length > 0;
        if (hasReplicatedState) {
          // A relay/pinner must keep a synchronized OrbitDB open. OrbitDB owns
          // the native heads protocol registration and identify-push
          // notifications. Do not promote an early empty discovery pass: it
          // must be allowed to close and reopen once writer heads are present.
          this.holdOpen(dbAddress, db);
          // Usually attached when the sync opened it; again here in case a
          // concurrent sync, which used this database only as its access
          // controller, detached it in the meantime.
          this.watchDatabaseUpdates(dbAddress, db);
          if (aclDb && aclDbAddress) {
            this.holdOpen(aclDbAddress, aclDb);
            this.watchDatabaseUpdates(aclDbAddress, aclDb);
          }
          if (receivedUpdate) {
            await this.republishHeadsToSubscribers(dbAddress, db, dbName);
          }
        }
        success = true;
      } catch (err: any) {
        this.pinningFailedSyncs++;
        this.metrics.trackSync("documents", "failure");
        endTimer();
        if (loggingConfig.logLevels.database) {
          // eslint-disable-next-line no-console
          console.error("Failed to sync database:", err);
        }
      } finally {
        if (!this.pinnedOpenDatabases.has(dbAddress)) {
          this.unwatchDatabaseUpdates(dbAddress);
        }
        if (
          aclDbAddress &&
          aclDbAddress !== dbAddress &&
          !this.pinnedOpenDatabases.has(aclDbAddress)
        ) {
          this.unwatchDatabaseUpdates(aclDbAddress);
        }
        if (db && this.pinnedOpenDatabases.get(dbAddress) !== db) {
          await this.releaseOpenDatabase(dbAddress, db);
        }
        if (
          aclDb &&
          aclDb !== db &&
          aclDbAddress &&
          this.pinnedOpenDatabases.get(aclDbAddress) !== aclDb
        ) {
          await this.releaseOpenDatabase(aclDbAddress, aclDb);
        }
        for (const address of busy) this.unmarkBusy(address);
      }

      return {
        success,
        receivedUpdate,
        fallbackScanUsed,
        extractedMediaCids,
        entryCount: snapshot.entryCount,
        lastRecord: snapshot.lastRecord,
        snapshotSource: snapshot.source,
      };
    })();

    const inFlightPromise = syncPromise.then(() => {});
    this.syncInFlight.set(dbAddress, {
      promise: inFlightPromise,
      startedAt: Date.now(),
    });
    try {
      return await syncPromise;
    } finally {
      if (this.syncInFlight.get(dbAddress)?.promise === inFlightPromise) {
        this.syncInFlight.delete(dbAddress);
      }
    }
  }

  /**
   * Bootstrap the OrbitDB stack on top of a running IPFS/Helia node.
   *
   * Registers the identity providers the todo app uses — `did` (a `did:key`,
   * checked by `verifyDidIdentity`), `webauthn` (worker WebAuthn + keystore) and
   * `webauthn-varsig` (hardware varsig) — and `nostr` (a key in a NIP-07
   * browser extension, which pad offers) on top of the `publickey` provider
   * built into @orbitdb/core, and the access controllers `ipfs`
   * ({@link IPFSAccessController}), `todo-delegation`
   * ({@link DelegatedTodoAccessController}) and `orbitdb-deferred`
   * ({@link DeferredOrbitDBAccessController}) alongside core's built-in
   * `orbitdb` controller. It then creates the OrbitDB instance with a relay
   * identities object that adds a `verifyIdentityFallback`: the relay must
   * verify writers signed under mixed modes (e.g. varsig plus non-varsig DID
   * signatures), and the DID provider's `verifyIdentity` throws or leaks
   * unhandled rejections for non-`did` shapes, so the fallback only runs DID
   * JWS verification for actual `did` identities.
   *
   * @param ipfs - A running IPFS/Helia node (must expose `libp2p`, `blockstore`
   * and `pins`). Stored on `this.ipfs`.
   * @param directory - Optional OrbitDB storage directory; defaults to
   * OrbitDB's own default when omitted.
   * @param accessControllers - Additional access controllers from the
   * operator's configuration (`RELAY_ACCESS_CONTROLLERS` or the
   * `accessControllers` option); they may not replace a built-in type.
   */
  async initialize(ipfs: any, directory?: string, accessControllers: AccessControllerModule[] = []) {
    OrbitDBIdentityProviderDID.setDIDResolver(KeyDIDResolver.getResolver());
    // A `did:key` (type: did). The relay only verifies these identities, and
    // does it through its own guard around the provider's check.
    useIdentityProvider({ type: "did", verifyIdentity: verifyDidIdentity } as any);
    // Worker WebAuthn + keystore (type: webauthn); hardware varsig (type: webauthn-varsig)
    useIdentityProvider(OrbitDBWebAuthnIdentityProviderFunction as any);
    useIdentityProvider({
      type: "webauthn-varsig",
      verifyIdentity: verifyVarsigIdentity,
    } as any);
    // A key in a NIP-07 browser extension (type: nostr). Its statement names
    // the app it was signed for, and an app accepts only its own; the relay
    // keeps what any app writes, and every app checks again. The setting is
    // per process and read at each verification: an embedder that wants fewer
    // apps calls `configureNostrIdentity({ apps })` after the relay started.
    useIdentityProvider(OrbitDBNostrIdentityProviderFunction as any);
    configureNostrIdentity({ anyApp: true });
    useAccessController(IPFSAccessController as any);
    useAccessController(DelegatedTodoAccessController as any);
    useAccessController(DeferredOrbitDBAccessController as any);
    const configuredTypes = registerAccessControllers(accessControllers);
    if (configuredTypes.length > 0) {
      syncLog("Registered configured access controllers:", configuredTypes);
    }
    this.ipfs = ipfs;

    // OrbitDB caches a verified identity under `signatures.id` and refuses any
    // other identity document with the same id signature. A passkey keeps its
    // signing key, and with it `signatures.id`, in every session while the
    // WebAuthn proof in `signatures.publicKey` changes: another session, a
    // restore on a second device, or a device moving from a first-format proof
    // to the current one (provider 0.14.0). The provider's wrapper checks such
    // a webauthn identity again instead of refusing it (orbitdb/orbitdb#1258).
    const baseIdentities = withoutStaleIdentityCache(await Identities({ ipfs }));
    // Add a fallback verifier for mixed writer modes (e.g. varsig + non-varsig DID signatures).
    const relayIdentities = {
      ...baseIdentities,
      // Only run DID JWS verification for `did` identities. The DID provider's verifyIdentity
      // builds a JWS from signatures.publicKey; calling it for webauthn / varsig shapes hits
      // dids ("No kid found in jws") or unhandled rejections because verifyJWS is not awaited upstream.
      verifyIdentityFallback: createRelayVerifyIdentityFallback(
        defaultRelayVerifyIdentityDeps(),
      ),
    };

    this.orbitdb = await createOrbitDB({
      ipfs,
      identities: relayIdentities,
      ...(directory ? { directory } : {}),
    });
  }

  /**
   * Extract every media CID referenced by a single record payload, together
   * with which field(s) referenced each one.
   *
   * The todo app stores media references under many shapes across app versions,
   * so this checks a broad set of fields: `imageCid`/`imageCID`/`image.cid`,
   * the various `profilePicture*` forms (including the `_id`/`value` keyvalue
   * shape), `mediaId`, `mediaIds[]`, and generic
   * `cid`/`contentCid`/`ipfsCid`/`mediaCid`/`thumbnailCid`. It also recurses
   * into a nested `value` that is either an object or a JSON-encoded string,
   * up to a depth of 4, prefixing discovered sources with `value.`/`value(json).`
   * so logs show provenance. CIDs are de-duplicated across all matching fields.
   *
   * @param payload - A record value (or nested value) to scan.
   * @param depth - Internal recursion guard; callers pass 0.
   * @returns One {@link ExtractedMediaCid} per distinct CID, each with its
   * sorted list of source field names.
   */
  private extractImageCidsFromPayload(
    payload: any,
    depth = 0,
  ): ExtractedMediaCid[] {
    const maxDepth = 4;
    const byCid = new Map<string, Set<string>>();
    const add = (raw: unknown, source: string) => {
      // A record is written by whoever may write to the database; only a
      // text short enough to be a CID is parsed as one later.
      if (!isCidText(raw)) return;
      if (!byCid.has(raw)) byCid.set(raw, new Set());
      byCid.get(raw)!.add(source);
    };

    if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
      return [];
    }

    const imageCid =
      payload?.imageCid ?? payload?.imageCID ?? payload?.image?.cid;
    if (typeof imageCid === "string" && imageCid.length > 0) {
      const source = payload?.imageCid
        ? "imageCid"
        : payload?.imageCID
          ? "imageCID"
          : "image.cid";
      add(imageCid, source);
    }

    const profilePictureCid =
      payload?.profilePicture ??
      payload?.profilePictureCid ??
      payload?.profilePictureCID ??
      (payload?._id === "profilePicture" ||
      payload?._id === "profilePictureCid" ||
      payload?._id === "profilePictureCID"
        ? payload?.value
        : undefined);
    if (typeof profilePictureCid === "string" && profilePictureCid.length > 0) {
      const source = payload?.profilePicture
        ? "profilePicture"
        : payload?.profilePictureCid
          ? "profilePictureCid"
          : payload?.profilePictureCID
            ? "profilePictureCID"
            : "profilePicture(_id/value)";
      add(profilePictureCid, source);
    }

    const mediaId = payload?.mediaId;
    if (typeof mediaId === "string" && mediaId.length > 0)
      add(mediaId, "mediaId");

    const mediaIds = Array.isArray(payload?.mediaIds) ? payload.mediaIds : [];
    for (let i = 0; i < mediaIds.length; i++) {
      add(mediaIds[i], `mediaIds[${i}]`);
    }

    const genericCid =
      payload.cid ??
      payload.contentCid ??
      payload.ipfsCid ??
      payload.mediaCid ??
      payload.thumbnailCid;
    if (typeof genericCid === "string" && genericCid.length > 0) {
      const source = payload.cid
        ? "cid"
        : payload.contentCid
          ? "contentCid"
          : payload.ipfsCid
            ? "ipfsCid"
            : payload.mediaCid
              ? "mediaCid"
              : "thumbnailCid";
      add(genericCid, source);
    }

    const rawValue = payload.value;
    if (
      depth < maxDepth &&
      typeof rawValue === "string" &&
      rawValue.length > 0
    ) {
      try {
        const parsed = JSON.parse(rawValue) as unknown;
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          for (const { cid, sources } of this.extractImageCidsFromPayload(
            parsed,
            depth + 1,
          )) {
            for (const s of sources) {
              add(cid, `value(json).${s}`);
            }
          }
        }
      } catch {
        // not JSON; ignore
      }
    } else if (
      depth < maxDepth &&
      rawValue &&
      typeof rawValue === "object" &&
      !Array.isArray(rawValue)
    ) {
      for (const { cid, sources } of this.extractImageCidsFromPayload(
        rawValue,
        depth + 1,
      )) {
        for (const s of sources) {
          add(cid, `value.${s}`);
        }
      }
    }

    return Array.from(byCid.entries()).map(([cid, sources]) => ({
      cid,
      sources: [...sources].sort(),
    }));
  }

  /**
   * Run {@link DatabaseService.extractImageCidsFromPayload} across many records
   * and merge the results, de-duplicating CIDs and unioning their source
   * field names across all records.
   *
   * @param records - Records to scan; each may be a raw value or a `{ value }`
   * wrapper.
   * @returns One {@link ExtractedMediaCid} per distinct CID found across all
   * records, with sorted merged sources.
   */
  private extractImageCids(records: any[]): ExtractedMediaCid[] {
    const byCid = new Map<string, Set<string>>();

    for (const record of records) {
      const payload = record?.value ?? record;
      for (const { cid, sources } of this.extractImageCidsFromPayload(
        payload,
      )) {
        if (!byCid.has(cid)) byCid.set(cid, new Set());
        for (const s of sources) byCid.get(cid)!.add(s);
      }
    }

    return Array.from(byCid.entries()).map(([cid, sources]) => ({
      cid,
      sources: [...sources].sort(),
    }));
  }

  /**
   * Emit a sync-log line listing the media CIDs discovered for a database and
   * where they came from.
   *
   * @param dbAddress - The database the CIDs were discovered in.
   * @param entries - The extracted CIDs with their source fields.
   * @param origin - Whether they came from live `update` events or a
   * `db.all()` fallback scan.
   */
  private logDiscoveredMediaCids(
    dbAddress: string,
    entries: ExtractedMediaCid[],
    origin: "updates" | "db.all" | "joined entries",
  ) {
    syncLog(
      "Discovered media CIDs (%s) db=%s count=%d detail=%o",
      origin,
      dbAddress,
      entries.length,
      entries.map((e) => ({ cid: e.cid, sources: e.sources })),
    );
  }

  /**
   * Build a compact, log-safe debug summary of records when media-CID
   * extraction found nothing, to help diagnose why records did not match any
   * known media field.
   *
   * For up to `maxSamples` records it reports the top-level keys and a bounded
   * preview of the `value` field (string preview or object key list), plus the
   * full list of fields the extractor looks at. Does not include full payloads.
   *
   * @param records - The records that yielded no CIDs.
   * @param maxSamples - Maximum number of records to sample (default 3).
   * @returns A plain object with `recordCount`, `samples` and `fieldsWeMatch`.
   */
  private summarizeMediaExtractionDebug(records: any[], maxSamples = 3) {
    const samples: unknown[] = [];
    const n = Math.min(records.length, maxSamples);
    for (let i = 0; i < n; i++) {
      const r = records[i];
      const payload = r?.value ?? r;
      if (payload && typeof payload === "object" && !Array.isArray(payload)) {
        const keys = Object.keys(payload as object).sort();
        const v = (payload as any).value;
        const hint: Record<string, unknown> = {
          index: i,
          topLevelKeys: keys,
        };
        if (typeof v === "string") {
          hint.valueKind = "string";
          hint.valuePreview =
            v.length > 120 ? `${v.slice(0, 120)}…(${v.length} chars)` : v;
        } else if (v && typeof v === "object" && !Array.isArray(v)) {
          hint.valueKind = "object";
          hint.valueKeys = Object.keys(v as object).sort();
        } else if (v !== undefined) {
          hint.valueKind = typeof v;
        }
        samples.push(hint);
      } else {
        samples.push({
          index: i,
          payloadKind: payload === null ? "null" : typeof payload,
        });
      }
    }
    return {
      recordCount: records.length,
      samples,
      fieldsWeMatch: [
        "imageCid",
        "imageCID",
        "image.cid",
        "profilePicture*",
        "mediaId",
        "mediaIds[]",
        "cid",
        "contentCid",
        "ipfsCid",
        "mediaCid",
        "thumbnailCid",
        "value (nested object or JSON string with those fields inside)",
      ],
    };
  }

  /**
   * Emit a diagnostic sync-log line when records were present but no media CID
   * matched, using {@link DatabaseService.summarizeMediaExtractionDebug} for a
   * bounded hint. No-op for an empty record set.
   *
   * @param dbAddress - The database being scanned.
   * @param dbName - Resolved database name, if known (for the log).
   * @param origin - Whether the records came from `update` events or a
   * `db.all()` scan.
   * @param records - The records that failed to yield any CID.
   */
  private logMediaExtractionMiss(
    dbAddress: string,
    dbName: string | null,
    origin: "updates" | "db.all",
    records: any[],
  ) {
    if (records.length === 0) return;
    syncLog(
      "Media CID extraction: no CIDs matched (origin=%s, records=%d). Hint=%s",
      origin,
      records.length,
      inspect(
        { dbAddress, dbName, ...this.summarizeMediaExtractionDebug(records) },
        { depth: 8, colors: false, compact: false },
      ),
    );
  }

  /**
   * Produce a bounded, colorless `util.inspect` string of a value for sync
   * logs, capping depth, array length and string length so a large record does
   * not flood the logs. Falls back to `String(value)` if inspection throws.
   *
   * @param value - The value to render.
   * @param maxString - Maximum rendered string length (default 800).
   * @returns A single-line-safe preview string.
   */
  private previewForSyncLog(value: unknown, maxString = 800): string {
    try {
      return inspect(value, {
        depth: 5,
        maxArrayLength: 24,
        maxStringLength: maxString,
        breakLength: 100,
        colors: false,
        compact: false,
      });
    } catch {
      return String(value);
    }
  }

  /**
   * Summarize the last row returned by `db.all()` for the sync log, keeping
   * `hash`/`key` when present and a bounded preview of `value` (or the whole
   * row when it has no `value`).
   *
   * @param row - The final `db.all()` row (may be null / non-object).
   * @returns A small plain object safe to log.
   */
  private summarizeLastDbRowForSyncLog(row: any): Record<string, unknown> {
    if (row == null) return { row: null };
    if (typeof row !== "object") return { row: String(row) };
    const out: Record<string, unknown> = {};
    if (row.hash != null) out.hash = row.hash;
    if (row.key != null) out.key = row.key;
    if ("value" in row) {
      out.value = this.previewForSyncLog(row.value);
    } else {
      out.entry = this.previewForSyncLog(row);
    }
    return out;
  }

  /**
   * Summarize the last entry yielded by a `db.iterator()` for the sync log,
   * keeping identifying fields (`hash`/`key`/`id`/`clock`) and a bounded
   * preview of `payload`/`value` (or the whole entry when neither is present).
   *
   * @param entry - The final iterator entry (may be null / non-object).
   * @returns A small plain object safe to log.
   */
  private summarizeLastIteratorEntryForSyncLog(
    entry: any,
  ): Record<string, unknown> {
    if (entry == null) return { entry: null };
    if (typeof entry !== "object") return { entry: String(entry) };
    const out: Record<string, unknown> = {};
    for (const k of ["hash", "key", "id", "clock"]) {
      if (entry[k] != null) out[k] = entry[k];
    }
    if ("payload" in entry || "value" in entry) {
      out.value = this.previewForSyncLog(entry.payload ?? entry.value);
    } else {
      out.entry = this.previewForSyncLog(entry);
    }
    return out;
  }

  /**
   * Summarize the last entry seen in an `update`-event burst for the sync log:
   * the entry `hash`, a truncated `identity` hash, and a bounded preview of the
   * payload/value.
   *
   * @param entry - The final update-event entry.
   * @returns A small plain object safe to log.
   */
  private summarizeLastUpdateEntryForSyncLog(
    entry: any,
  ): Record<string, unknown> {
    const id = entry?.identity;
    return {
      hash: entry?.hash ?? null,
      identity:
        typeof id === "string"
          ? id.length > 28
            ? `${id.slice(0, 28)}…`
            : id
          : (id ?? null),
      payloadPreview: this.previewForSyncLog(
        entry?.payload ?? entry?.value ?? entry,
      ),
    };
  }

  /**
   * Capture a database's local state right after a sync pass as a replication
   * proof for logs and {@link PinnedDatabaseRecord}.
   *
   * Prefers the cheapest accurate source available: if an `update` burst was
   * observed it summarizes only that burst (entry count left null, since the
   * burst is not a full count); otherwise it counts via `db.all()`; failing
   * that it walks `db.iterator()` (capped at 100k entries); and if the database
   * exposes neither it reports an "unknown" source. Errors are captured into
   * the `source` string rather than thrown.
   *
   * @param db - The synced database instance.
   * @param ctx - The update context from {@link DatabaseService.waitForUpdateEvent}
   * (`updates` burst and whether any update arrived).
   * @returns A {@link DatabaseSyncSnapshot}-shaped result: entry count (or
   * null), summarized last record, and the source description.
   */
  private async snapshotLocalStateAfterSync(
    db: any,
    ctx: { updates: any[]; didReceiveUpdate: boolean },
  ): Promise<{
    entryCount: number | null;
    lastRecord: Record<string, unknown> | null;
    source: string;
  }> {
    if (ctx.didReceiveUpdate && ctx.updates.length > 0) {
      const last = ctx.updates[ctx.updates.length - 1];
      return {
        entryCount: null,
        lastRecord: this.summarizeLastUpdateEntryForSyncLog(last),
        source: `update-event burst only (n=${ctx.updates.length})`,
      };
    }

    if (typeof db?.all === "function") {
      try {
        const all = await db.all();
        const rows = Array.isArray(all) ? all : [];
        const last = rows.length > 0 ? rows[rows.length - 1] : null;
        return {
          entryCount: rows.length,
          lastRecord: last ? this.summarizeLastDbRowForSyncLog(last) : null,
          source: "db.all()",
        };
      } catch (e: any) {
        return {
          entryCount: null,
          lastRecord: null,
          source: `db.all() error: ${e?.message || e}`,
        };
      }
    }

    if (typeof db?.iterator === "function") {
      try {
        let count = 0;
        let last: any = null;
        for await (const entry of db.iterator()) {
          count++;
          last = entry;
          if (count >= 100_000) break;
        }
        return {
          entryCount: count,
          lastRecord: last
            ? this.summarizeLastIteratorEntryForSyncLog(last)
            : null,
          source: count >= 100_000 ? "iterator (stopped at 100k)" : "iterator",
        };
      } catch (e: any) {
        return {
          entryCount: null,
          lastRecord: null,
          source: `iterator error: ${e?.message || e}`,
        };
      }
    }

    return {
      entryCount: null,
      lastRecord: null,
      source: "unknown (no db.all / iterator / updates)",
    };
  }

  /**
   * Pin one media CID into the local Helia node, driving the `pins.add` async
   * generator to completion.
   *
   * Before pinning it probes the blockstore to log whether the root block is
   * already local (a pin may still fetch missing DAG parts from the network).
   * Throws on failure so the caller's pin queue can record the failure.
   *
   * @param imageCid - The CID string to pin (parsed to a {@link CID}).
   * @param ctx - Context for logging: the owning `dbAddress` and the field
   * `sources` that referenced this CID.
   */
  private async pinImageCid(
    imageCid: string,
    ctx: { dbAddress: string; sources?: string[] },
  ) {
    const cid = CID.parse(imageCid);
    let hadLocalBlock: boolean | undefined;
    if (typeof this.ipfs?.blockstore?.has === "function") {
      try {
        hadLocalBlock = await this.ipfs.blockstore.has(cid);
      } catch {
        hadLocalBlock = undefined;
      }
    }

    syncLog(
      "Media pin start: db=%s cid=%s sources=%o hadLocalBlock=%s note=%s",
      ctx.dbAddress,
      imageCid,
      ctx.sources ?? [],
      hadLocalBlock === undefined ? "unknown" : String(hadLocalBlock),
      hadLocalBlock === true
        ? "root block already local; pin may still fetch missing DAG parts"
        : "root block not local (or unknown); pin will fetch from network if available",
    );

    for await (const _ of this.ipfs.pins.add(cid)) {
      // consume the async generator to completion
    }

    syncLog("Media pin ok: db=%s cid=%s", ctx.dbAddress, imageCid);
  }

  /**
   * Queue discovered media CIDs onto the bounded pin queue (concurrency 4),
   * skipping any CID already pinned or already queued.
   *
   * Pinning runs asynchronously off the sync path: each task calls
   * {@link DatabaseService.pinImageCid}, moving the CID from
   * `queuedImageCids` to `pinnedImageCids` on success and logging (but
   * swallowing) failures so a bad CID never rejects the queue. No-op while
   * shutting down, when there are no entries, or when IPFS has no pin API.
   *
   * @param entries - Extracted media CIDs (with source fields) to pin.
   * @param dbAddress - The owning database address, for logging.
   */
  private enqueueImageCidsForPinning(
    entries: ExtractedMediaCid[],
    dbAddress: string,
  ) {
    if (!this.ipfs?.pins || entries.length === 0 || this.isShuttingDown) return;

    for (const { cid: imageCid, sources } of entries) {
      // Every database that references a CID is noted, also when the CID is
      // pinned already: an operator removal unpins media only no other
      // database refers to.
      this.inventory?.noteMediaReferrer(imageCid, dbAddress);
      if (
        !this.pinnedImageCids.has(imageCid) &&
        !this.queuedImageCids.has(imageCid) &&
        (this.storageAdmission?.isFrozen() || this.removedDatabases.has(dbAddress))
      ) {
        // Left unqueued, so a later scan pins it once there is room again.
        if (this.storageAdmission?.isFrozen()) {
          this.storageAdmission.noteRefused("media", imageCid);
        }
        continue;
      }
      if (
        this.pinnedImageCids.has(imageCid) ||
        this.queuedImageCids.has(imageCid)
      ) {
        if (loggingConfig.logLevels.database) {
          syncLog(
            "Media CID skip (already pinned or queued): db=%s cid=%s",
            dbAddress,
            imageCid,
          );
        }
        continue;
      }

      this.queuedImageCids.add(imageCid);
      this.inventory?.recordMedia(imageCid, { dbAddress });
      this.pinQueue
        .add(async () => {
          try {
            await this.pinImageCid(imageCid, { dbAddress, sources });
            this.pinnedImageCids.add(imageCid);
            this.inventory?.recordMedia(imageCid, { dbAddress, pinned: true });
          } catch (err: any) {
            syncLog(
              "Media pin failed: db=%s cid=%s sources=%o error=%s",
              dbAddress,
              imageCid,
              sources,
              err?.message || String(err),
            );
            if (loggingConfig.logLevels.database) {
              // eslint-disable-next-line no-console
              console.error(
                `Failed to pin image CID ${imageCid}:`,
                err?.message || err,
              );
            }
          } finally {
            this.queuedImageCids.delete(imageCid);
          }
        })
        .catch(() => {
          // handled in task body
        });
    }
  }

  /**
   * Wait for the database to emit `update` events, collecting the whole initial
   * burst.
   *
   * Polls (100 ms) until the first `update` arrives or `timeoutMs` elapses,
   * then keeps collecting for as long as further updates keep arriving within
   * 300 ms of the last one (so a multi-entry replication burst is captured as a
   * unit). Returns immediately if the database has no event emitter, and stops
   * early on shutdown.
   *
   * With `dbAddress`, the wait does not end while heads are still in flight
   * ({@link DatabaseService.hasHeadsInFlight}), up to
   * {@link HEADS_IN_FLIGHT_MAX_WAIT_MS} in all. A sync pass that found nothing
   * closes the database, and a head whose exchange was still running at the
   * end of a fixed window was then joined against a closed log and lost.
   *
   * @param db - The database to observe.
   * @param timeoutMs - Wait budget in ms when nothing is in flight (default 5000).
   * @param dbAddress - The database's address, to extend the wait while heads
   * for it are in flight. Without it the budget is fixed.
   * @returns Whether any update was received and the collected update entries.
   */
  private async waitForUpdateEvent(
    db: any,
    timeoutMs = 5000,
    dbAddress?: string,
  ): Promise<{ didReceiveUpdate: boolean; updates: any[] }> {
    if (!db?.events?.on || !db?.events?.off)
      return { didReceiveUpdate: false, updates: [] };

    let didUpdate = false;
    const updates: any[] = [];
    let lastUpdateAt = 0;
    const onUpdate = (entry: any) => {
      didUpdate = true;
      lastUpdateAt = Date.now();
      if (entry) updates.push(entry);
    };

    db.events.on("update", onUpdate);
    try {
      const startedAt = Date.now();
      const inFlight = () =>
        dbAddress != null && this.hasHeadsInFlight(dbAddress, db);
      const withinBudget = () => {
        const elapsed = Date.now() - startedAt;
        return (
          elapsed < timeoutMs ||
          (elapsed < HEADS_IN_FLIGHT_MAX_WAIT_MS && inFlight())
        );
      };
      while (!didUpdate && !this.isShuttingDown && withinBudget()) {
        await delay(100);
      }

      // After first update, collect closely-following updates in the same sync burst.
      while (
        didUpdate &&
        !this.isShuttingDown &&
        withinBudget() &&
        (Date.now() - lastUpdateAt < 300 || inFlight())
      ) {
        await delay(100);
      }
      return { didReceiveUpdate: didUpdate, updates };
    } finally {
      db.events.off("update", onUpdate);
    }
  }

  /**
   * Normalize a manifest `accessController` address to an openable `/orbitdb/`
   * database address, or null when it is not an OrbitDB-backed controller.
   *
   * A `/orbitdb-deferred/<hash>` controller address refers to the same
   * underlying OrbitDB keyvalue store as `/orbitdb/<hash>`, so it is rewritten
   * to the `/orbitdb/` form the relay can open. Plain `/orbitdb/` addresses are
   * returned unchanged; anything else (e.g. an `/ipfs/` controller) yields null.
   *
   * @param address - The manifest access-controller address (may be null).
   * @returns The openable `/orbitdb/` address, or null.
   */
  private normalizeOrbitdbAccessAddress(address: string | null): string | null {
    if (!address || typeof address !== "string") return null;
    if (address.length > MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH) return null;
    const normalized = address.startsWith(DEFERRED_ACL_PREFIX)
      ? `${ORBITDB_PREFIX}${address.slice(DEFERRED_ACL_PREFIX.length)}`
      : address;
    // Only a database's address: anything else would be opened by name.
    return isDatabaseAddress(normalized) ? normalized : null;
  }

  /**
   * Why the relay does not work with a database that has this manifest, or
   * null when it does.
   *
   * OrbitDB reads the access controller's address out of the manifest and
   * acts on it inside `open()`: an `/orbitdb/` one is opened, and a string
   * that is no address would be opened as the name of a new database; any
   * other is parsed for a CID, which takes long for a long string. So the
   * manifest is looked at before OrbitDB sees it
   * ({@link DatabaseService.assertOpenable}) and before the fast lane follows
   * it. A manifest without an address is left to OrbitDB, which fails on it.
   */
  private manifestRefusal(manifest: any): string | null {
    const accessController = manifest?.accessController;
    if (typeof accessController !== "string") return null;
    if (accessController.length > MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH) {
      return "the address of its access controller is too long";
    }
    if (
      (accessController.startsWith(ORBITDB_PREFIX) ||
        accessController.startsWith(DEFERRED_ACL_PREFIX)) &&
      this.normalizeOrbitdbAccessAddress(accessController) == null
    ) {
      return "its access controller names no database";
    }
    return null;
  }

  /**
   * The hash of the block a controller keeps its rules in, or null when its
   * address names none: `/ipfs/<cid>`, or `/<type>/<cid>` of an app's own
   * controller that stores them the same way. An OrbitDB-backed controller
   * keeps them in a database, not in a block.
   *
   * @param address - The access-controller address of a manifest.
   */
  private accessControllerBlockHash(address: unknown): string | null {
    if (typeof address !== "string") return null;
    if (address.length > MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH) return null;
    if (
      address.startsWith(ORBITDB_PREFIX) ||
      address.startsWith(DEFERRED_ACL_PREFIX)
    ) {
      return null;
    }
    const hash = /^\/[^/]+\/([^/]+)$/.exec(address)?.[1];
    return isCidText(hash) ? hash : null;
  }

  /**
   * Add a database address to the known-databases set (used to advertise the
   * on-demand heads protocol and to reopen on demand). Ignores anything that is
   * not an `/orbitdb/` address.
   *
   * @param dbAddress - Candidate address to remember.
   */
  private rememberKnownDatabaseAddress(
    dbAddress: string | null | undefined,
  ): void {
    if (!isDatabaseAddress(dbAddress)) return;

    this.knownDatabasesByAddress.add(dbAddress);
  }

  /**
   * Walk records (up to depth 4 through arrays and objects) and remember every
   * `/orbitdb/` address string found anywhere inside them.
   *
   * Todo records can embed references to other databases (e.g. per-list or
   * ACL addresses); discovering them lets the relay advertise their heads
   * protocols and reopen them on demand.
   *
   * @param records - Records to scan; each may be a raw value or a `{ value }`
   * wrapper.
   */
  private rememberKnownDatabaseAddressesFromRecords(records: any[]): void {
    const visit = (value: unknown, depth = 0) => {
      if (depth > 4 || value == null) return;

      if (typeof value === "string") {
        this.rememberKnownDatabaseAddress(value);
        return;
      }

      if (Array.isArray(value)) {
        for (const item of value) visit(item, depth + 1);
        return;
      }

      if (typeof value === "object") {
        for (const nested of Object.values(value as Record<string, unknown>)) {
          visit(nested, depth + 1);
        }
      }
    };

    for (const record of records) {
      visit(record?.value ?? record);
    }
  }

  /**
   * Parse the OrbitDB database address out of an on-demand heads protocol id.
   * Inverse of the mapping in {@link DatabaseService.getKnownHeadsProtocols}.
   *
   * @param protocol - A protocol id such as `/orbitdb/heads/orbitdb/<hash>`.
   * @returns The embedded `/orbitdb/<hash>` address, or null when the protocol
   * is not a well-formed heads protocol.
   */
  private dbAddressFromHeadsProtocol(protocol: string): string | null {
    if (
      typeof protocol !== "string" ||
      !protocol.startsWith(`${ORBITDB_HEADS_PREFIX}/`)
    )
      return null;
    const dbAddress = protocol.slice(ORBITDB_HEADS_PREFIX.length);
    return isDatabaseAddress(dbAddress) ? dbAddress : null;
  }

  /**
   * Poll for OrbitDB's own handler registration for a heads protocol.
   *
   * When the relay reopens a database to serve an on-demand heads request,
   * OrbitDB registers the protocol handler asynchronously during open. This
   * retries the provided lookup every 50 ms until it returns a handler or the
   * timeout elapses, then rethrows the last lookup error.
   *
   * @param protocol - The heads protocol id whose handler is awaited.
   * @param getRegisteredHandler - Lookup that returns the handler or throws
   * until it exists.
   * @param timeoutMs - Wait budget (default {@link ON_DEMAND_HEADS_HANDLER_TIMEOUT_MS}).
   * @returns The registered handler record.
   * @throws The last lookup error (or a timeout error) if none registers in
   * time.
   */
  private async waitForRegisteredHeadsHandler(
    protocol: string,
    getRegisteredHandler: (protocol: string) => any,
    timeoutMs = ON_DEMAND_HEADS_HANDLER_TIMEOUT_MS,
  ): Promise<any> {
    const startedAt = Date.now();
    let lastError: any = null;

    while (!this.isShuttingDown && Date.now() - startedAt < timeoutMs) {
      try {
        return getRegisteredHandler(protocol);
      } catch (error: any) {
        lastError = error;
        await delay(50);
      }
    }

    throw lastError ?? new Error(`Timed out waiting for handler ${protocol}`);
  }

  /**
   * Ensure there is a live libp2p connection back to a peer before serving its
   * on-demand heads request.
   *
   * If an open connection already exists it does nothing; otherwise it attempts
   * a best-effort dial. Never throws — dial failures are logged so the heads
   * exchange can still be attempted over whatever connection libp2p has.
   *
   * @param remotePeer - The peer to (re)connect to; null/undefined is a no-op.
   */
  private async ensurePeerConnection(remotePeer: unknown): Promise<void> {
    if (remotePeer == null) return;

    const libp2p = (this.ipfs as any)?.libp2p;
    if (
      !libp2p ||
      typeof libp2p.getConnections !== "function" ||
      typeof libp2p.dial !== "function"
    ) {
      return;
    }

    try {
      const existingConnections = libp2p.getConnections(remotePeer);
      if (
        Array.isArray(existingConnections) &&
        existingConnections.some(
          (connection: any) => connection?.status !== "closed",
        )
      ) {
        return;
      }
    } catch {
      // fall through and try a best-effort dial
    }

    const peerId = (remotePeer as any)?.toString?.() || String(remotePeer);
    try {
      await libp2p.dial(remotePeer);
      syncLog("Dialed peer back before on-demand heads open:", peerId);
    } catch (error: any) {
      syncLog(
        "Failed to dial peer back before on-demand heads open:",
        peerId,
        error?.message || String(error),
      );
    }
  }

  /**
   * Reduce a decoded OrbitDB manifest to the fields worth logging (name, type,
   * access-controller address, meta) alongside the address and manifest CID.
   *
   * @param manifest - The decoded manifest value (may be null-ish).
   * @param dbAddress - The database address the manifest belongs to.
   * @param cid - The manifest block CID string.
   * @returns A small plain object for logging.
   */
  private summarizeManifest(manifest: any, dbAddress: string, cid: string) {
    return {
      dbAddress,
      manifestCid: cid,
      name: manifest?.name || null,
      type: manifest?.type || null,
      accessController: manifest?.accessController || null,
      meta: manifest?.meta || null,
    };
  }

  /**
   * Load and decode an OrbitDB database manifest directly from the blockstore,
   * without opening the database.
   *
   * Parses the address, fetches the manifest block by CID (with a timeout so a
   * missing block cannot hang sync), and DAG-CBOR-decodes it. As a side effect
   * it caches the manifest `name` in {@link DatabaseService.orbitDbNameByAddress}
   * for later log lines. Used by sync to learn the name and access-controller
   * address up front. Fault-tolerant: returns null (and warns when database
   * logging is on) rather than throwing.
   *
   * @param dbAddress - The database address whose manifest to load.
   * @param options - `quiet` suppresses the manifest sync-log line (used by the
   * logging prefetch path).
   * @returns The decoded manifest object, or null on any failure.
   */
  private async loadManifest(
    dbAddress: string,
    options?: { quiet?: boolean },
  ): Promise<any | null> {
    if (!isDatabaseAddress(dbAddress)) return null;
    try {
      const orbitAddress = parseAddress(dbAddress);
      const cid = CID.parse(orbitAddress.hash, base58btc);
      // The deadline has to cover draining the blocks, not just obtaining the
      // generator that yields them: `blockstore.get()` returns a generator, and
      // the wait that actually matters happens inside `collectUint8Array`.
      // The signal ends the want itself; without it a manifest nobody serves
      // stayed on the relay's wantlist, sent to every peer, long after the
      // timeout gave up on it.
      const bytes = await this.withTimeout(
        collectUint8Array(
          this.ipfs.blockstore.get(cid, {
            signal: AbortSignal.timeout(MANIFEST_LOAD_TIMEOUT_MS),
          }),
        ),
        MANIFEST_LOAD_TIMEOUT_MS,
        `OrbitDB manifest load for ${dbAddress}`,
      );
      const { value } = await Block.decode({
        bytes,
        codec: dagCbor,
        hasher: sha256,
      });
      const manifest: any = value ?? null;
      const name = manifest?.name;
      if (typeof name === "string" && name.length > 0) {
        this.orbitDbNameByAddress.set(dbAddress, name);
      }
      if (!options?.quiet) {
        syncLog(
          "OrbitDB manifest:",
          inspect(this.summarizeManifest(manifest, dbAddress, cid.toString()), {
            depth: null,
            colors: false,
            compact: false,
          }),
        );
      }
      return manifest;
    } catch (error: any) {
      if (loggingConfig.logLevels.database) {
        // eslint-disable-next-line no-console
        console.warn("Failed to load OrbitDB manifest before sync:", {
          dbAddress,
          error: error?.message || String(error),
        });
      }
      return null;
    }
  }

  /**
   * Wait for the first sign of replication life on a database — either a peer
   * `join` or an `update` — used when pre-opening an access-controller DB so
   * writer permissions are populated before the main sync.
   *
   * Polls (100 ms) until activity is seen or the timeout elapses; `update`
   * takes precedence over `join` in the reported `activity`. Returns
   * immediately when the database has no event emitter, and stops early on
   * shutdown.
   *
   * @param db - The database to observe.
   * @param timeoutMs - Wait budget in ms (default 5000).
   * @returns Whether activity was seen and which kind (first `join`, upgraded
   * to `update` if one arrives).
   */
  private async waitForDatabaseActivity(
    db: any,
    timeoutMs = 5000,
  ): Promise<{
    didReceiveActivity: boolean;
    activity: "join" | "update" | null;
  }> {
    if (!db?.events?.on || !db?.events?.off) {
      return { didReceiveActivity: false, activity: null };
    }

    let didReceiveActivity = false;
    let activity: "join" | "update" | null = null;

    const onJoin = () => {
      didReceiveActivity = true;
      activity = activity || "join";
    };

    const onUpdate = () => {
      didReceiveActivity = true;
      activity = "update";
    };

    db.events.on("join", onJoin);
    db.events.on("update", onUpdate);

    try {
      const startedAt = Date.now();
      while (
        !didReceiveActivity &&
        !this.isShuttingDown &&
        Date.now() - startedAt < timeoutMs
      ) {
        await delay(100);
      }

      return { didReceiveActivity, activity };
    } finally {
      db.events.off("join", onJoin);
      db.events.off("update", onUpdate);
    }
  }

  /**
   * Poll a database's log until it has at least one head (i.e. its oplog is
   * non-empty), or the timeout elapses.
   *
   * Used when pre-opening an access-controller database: the relay needs the
   * ACL's heads present before it can verify writer permissions, otherwise
   * legitimate appends would be rejected. Errors while reading heads are
   * ignored between polls (250 ms).
   *
   * @param db - The database whose heads to await.
   * @param timeoutMs - Wait budget in ms (default 20000).
   * @returns Whether heads appeared, how many, and their hashes.
   */
  private async waitForDatabaseHeads(
    db: any,
    timeoutMs = 20000,
  ): Promise<{
    didReceiveHeads: boolean;
    headCount: number;
    headHashes: string[];
  }> {
    const startedAt = Date.now();

    while (!this.isShuttingDown && Date.now() - startedAt < timeoutMs) {
      try {
        if (db?.log?.heads) {
          const heads = await db.log.heads();
          const headHashes = heads
            .map((entry: any) => entry?.hash)
            .filter(Boolean);
          if (headHashes.length > 0) {
            return {
              didReceiveHeads: true,
              headCount: headHashes.length,
              headHashes,
            };
          }
        }
      } catch {}

      await delay(250);
    }

    return {
      didReceiveHeads: false,
      headCount: 0,
      headHashes: [],
    };
  }

  /**
   * Open the database's access-controller database *before* the main database
   * sync and wait for it to become usable.
   *
   * Access control for the todo app depends on entries stored in a separate
   * OrbitDB access-controller database. If the main database syncs before the
   * ACL has replicated its heads, the relay's `canAppend` checks reject
   * legitimate writers. This opens the ACL DB (retained), installs debug hooks,
   * then waits for both replication activity and non-empty heads (logging each
   * outcome) so permission checks during sync see current data.
   *
   * @param dbAddress - The main database whose access controller to pre-open.
   * @param options - `manifest` reuses an already-loaded manifest (otherwise it
   * is loaded); `timeoutMs` bounds the activity/heads waits (default 20000).
   * @returns The retained access-controller database, or null when the
   * database has no OrbitDB-backed access controller. Caller is responsible for
   * releasing it (see the sync `finally` block).
   */
  private async preOpenAccessController(
    dbAddress: string,
    options?: { manifest?: any | null; timeoutMs?: number },
  ): Promise<any | null> {
    const timeoutMs = options?.timeoutMs ?? 20000;
    const manifest =
      options != null && "manifest" in options
        ? options.manifest!
        : await this.loadManifest(dbAddress);
    const dbName =
      typeof manifest?.name === "string" && manifest.name
        ? manifest.name
        : null;
    const dbCtx = () =>
      inspect(
        { dbAddress, dbName },
        { depth: null, colors: false, compact: false },
      );
    const accessControllerAddress = this.normalizeOrbitdbAccessAddress(
      manifest?.accessController || null,
    );

    if (!accessControllerAddress) {
      syncLog(
        "No pre-openable OrbitDB access controller found for database:",
        dbCtx(),
      );
      return null;
    }

    syncLog(
      "Pre-opening access controller before database sync:",
      dbCtx(),
      "acl:",
      accessControllerAddress,
    );
    const aclDb = await this.retainOpenDatabase(accessControllerAddress);
    this.installAccessControllerDebugHooks(aclDb, accessControllerAddress);
    syncLog(
      "Access-controller state after open:",
      inspect(await this.snapshotDatabaseState(aclDb, "acl-open"), {
        depth: null,
        colors: false,
        compact: false,
      }),
    );

    const { didReceiveActivity, activity } = await this.waitForDatabaseActivity(
      aclDb,
      timeoutMs,
    );
    const headStatus = await this.waitForDatabaseHeads(aclDb, timeoutMs);
    if (!didReceiveActivity) {
      syncLog(
        "No access-controller activity received within timeout:",
        dbCtx(),
        accessControllerAddress,
        inspect(await this.snapshotDatabaseState(aclDb, "acl-timeout"), {
          depth: null,
          colors: false,
          compact: false,
        }),
      );
    } else {
      syncLog(
        "Access-controller activity observed before database sync:",
        dbCtx(),
        accessControllerAddress,
        "activity:",
        activity,
        inspect(await this.snapshotDatabaseState(aclDb, "acl-activity"), {
          depth: null,
          colors: false,
          compact: false,
        }),
      );
    }
    if (!headStatus.didReceiveHeads) {
      syncLog(
        "No access-controller heads received within timeout:",
        dbCtx(),
        accessControllerAddress,
        inspect(await this.snapshotDatabaseState(aclDb, "acl-head-timeout"), {
          depth: null,
          colors: false,
          compact: false,
        }),
      );
    } else {
      syncLog(
        "Access-controller heads became visible before database sync:",
        dbCtx(),
        accessControllerAddress,
        inspect(headStatus, { depth: null, colors: false, compact: false }),
      );
    }

    return aclDb;
  }

  /**
   * Open a database via OrbitDB, de-duplicating concurrent opens of the same
   * address.
   *
   * Opening the same LevelDB-backed database twice concurrently can corrupt or
   * error, so an in-flight open is shared: callers arriving while an open is
   * pending await the same promise (logging differently once the pending open
   * passes a staleness threshold). On completion it installs non-fatal error
   * handlers and clears the in-flight record.
   *
   * @param dbAddress - The address to open.
   * @returns The opened OrbitDB database instance.
   */
  private async openDatabase(dbAddress: string): Promise<any> {
    const existing = this.openInFlight.get(dbAddress);
    if (existing) {
      const ageMs = Date.now() - existing.startedAt;
      syncLog(
        ageMs < OPEN_IN_FLIGHT_STALE_MS
          ? "Open already in progress for database, waiting on existing open:"
          : "Open still in progress past stale threshold, waiting to avoid duplicate LevelDB open:",
        dbAddress,
      );
      return await existing.promise;
    }

    if (this.closingEnabled) {
      return await this.openDatabaseAfterCloses(dbAddress);
    }
    return await this.openDatabaseNow(dbAddress);
  }

  /**
   * {@link DatabaseService.openDatabase} while databases may be closed for
   * want of a follower. A database being closed is still the instance OrbitDB
   * hands out until its close has finished, and so is its access-controller
   * database, which OrbitDB opens by itself inside `open()` (where the relay
   * cannot make it wait). Opening either now would give the caller a database
   * that closes under it, or one whose access controller does.
   *
   * So the open first learns which access-controller database it may be
   * handed (from the manifest, before OrbitDB is asked), notes that, so that
   * no close of either begins from then on, and waits for the closes of
   * either that are running. One whose manifest cannot be read waits for
   * every close running, and holds back every close until it is done.
   */
  private async openDatabaseAfterCloses(dbAddress: string): Promise<any> {
    const accessController = await this.accessControllerDatabaseFor(dbAddress);
    const intent = { address: dbAddress, accessController };
    this.pendingOpens.add(intent);
    try {
      const running = Array.from(this.closingDatabases)
        .filter(
          ([address]) =>
            accessController === undefined ||
            address === dbAddress ||
            address === accessController,
        )
        .map(([, closing]) => closing);
      if (running.length > 0) await Promise.all(running);
      // Another caller may have begun the same open meanwhile.
      const existing = this.openInFlight.get(dbAddress);
      if (existing) return await existing.promise;
      return await this.openDatabaseNow(dbAddress);
    } finally {
      this.pendingOpens.delete(intent);
    }
  }

  /**
   * The access-controller database a database reads, read from its manifest
   * (the network may be asked, within the manifest timeout). Null for one
   * whose access controller is not an OrbitDB database; `undefined` when the
   * manifest cannot be read.
   */
  private async accessControllerDatabaseFor(
    dbAddress: string,
  ): Promise<string | null | undefined> {
    if (this.accessControllerByDatabase.has(dbAddress)) {
      return this.accessControllerByDatabase.get(dbAddress);
    }
    const manifest = await this.loadManifest(dbAddress, { quiet: true });
    if (manifest == null) return undefined;
    const accessController = this.normalizeOrbitdbAccessAddress(
      typeof manifest.accessController === "string"
        ? manifest.accessController
        : null,
    );
    this.accessControllerByDatabase.set(dbAddress, accessController);
    return accessController;
  }

  /** Ask OrbitDB to open a database; the body of {@link DatabaseService.openDatabase}. */
  private async openDatabaseNow(dbAddress: string): Promise<any> {
    // One promise from the start, so that the open is in flight before the
    // first await.
    const openPromise = this.assertOpenable(dbAddress).then(() =>
      this.openLevelLockedAgain(dbAddress),
    );
    this.openInFlight.set(dbAddress, {
      promise: openPromise,
      startedAt: Date.now(),
    });
    try {
      const db = await openPromise;
      this.installNonFatalDatabaseErrorHandlers(db, dbAddress);
      this.trackJoins(db);
      this.noteOpenInstance(dbAddress, db);
      try {
        this.onDatabaseOpened?.(dbAddress);
      } catch (error: any) {
        syncLog(
          "Could not exchange heads with the subscribers of a database just opened:",
          dbAddress,
          error?.message || String(error),
        );
      }
      return db;
    } finally {
      if (this.openInFlight.get(dbAddress)?.promise === openPromise) {
        this.openInFlight.delete(dbAddress);
      }
    }
  }

  /**
   * Stop before OrbitDB is handed something the relay must not open: a string
   * that is no database's address, which OrbitDB would take for the name of a
   * new database, or a database whose manifest
   * {@link DatabaseService.manifestRefusal} turns down, or whose
   * access-controller database's manifest it does (OrbitDB opens that one by
   * itself inside `open()`).
   *
   * Each manifest is read as OrbitDB is about to read it: from the blockstore,
   * which asks the network when it is not held here, for as long as OrbitDB
   * asks. An open that fails for want of a manifest therefore fails after the
   * same wait as before, here instead of inside OrbitDB. An address that was
   * looked at is remembered; a manifest never changes.
   */
  private async assertOpenable(dbAddress: string): Promise<void> {
    let address: string | null = dbAddress;
    for (let depth = 0; address != null; depth++) {
      if (!isDatabaseAddress(address)) {
        throw new Error(
          "Not the address of an OrbitDB database; the relay opens no database by name",
        );
      }
      if (depth >= MAX_ACCESS_CONTROLLER_CHAIN) {
        throw new Error(
          `The relay does not open ${dbAddress}: too many access-controller databases read one another`,
        );
      }
      let reads: string | null | undefined = this.openableAddresses.get(address);
      if (reads === undefined) {
        const manifest: any = await this.readManifestBeforeOpen(address);
        // A database service without a blockstore has looked at nothing.
        if (manifest === undefined) return;
        const refused = this.manifestRefusal(manifest);
        if (refused != null) {
          throw new Error(`The relay does not open ${address}: ${refused}`);
        }
        reads = this.normalizeOrbitdbAccessAddress(
          typeof manifest?.accessController === "string"
            ? manifest.accessController
            : null,
        );
        if (this.openableAddresses.size >= MAX_OPENABLE_ADDRESSES) {
          this.openableAddresses.clear();
        }
        this.openableAddresses.set(address, reads);
      }
      address = reads;
    }
  }

  /**
   * A database's manifest for {@link DatabaseService.assertOpenable}.
   * `undefined` from a database service that has no blockstore to read it
   * from (OrbitDB then has none either).
   */
  private async readManifestBeforeOpen(dbAddress: string): Promise<unknown> {
    if (typeof this.ipfs?.blockstore?.get !== "function") return undefined;
    const cid = CID.parse(parseAddress(dbAddress).hash, base58btc);
    const bytes = await this.withTimeout(
      collectUint8Array(
        this.ipfs.blockstore.get(cid, {
          signal: AbortSignal.timeout(OPEN_MANIFEST_TIMEOUT_MS),
        }),
      ),
      OPEN_MANIFEST_TIMEOUT_MS,
      `OrbitDB manifest of ${dbAddress}`,
    );
    const { value } = await Block.decode({
      bytes,
      codec: dagCbor,
      hasher: sha256,
    });
    return value ?? null;
  }

  /**
   * `orbitdb.open`, tried again while another open of the same database holds
   * its LevelDB lock.
   *
   * The relay shares its own opens of an address ({@link openDatabase}), but
   * OrbitDB opens an `orbitdb` controller's database by itself inside `open()`
   * of every database that reads it, and that open is not the relay's to
   * share. OrbitDB (4.0.4) remembers a database only once its open has
   * finished, so two opens of one address that overlap both create its
   * storage, and the later one fails with `NotOpenError` (`LEVEL_LOCKED`).
   * When the relay's open of an access-controller database lost so to
   * OrbitDB's open of it for the on-demand heads handler, every sync waiting
   * on the relay's open failed at once (pad CI run 50730027674, and the
   * shared access-controller tests). Once the other open has finished, OrbitDB
   * hands out its database, so the open waits for it: tried again after 50
   * ms, doubling, for at most {@link LEVEL_LOCKED_WAIT_MS}.
   */
  private async openLevelLockedAgain(dbAddress: string): Promise<any> {
    const giveUpAt = Date.now() + LEVEL_LOCKED_WAIT_MS;
    for (let waitMs = 50; ; waitMs *= 2) {
      try {
        return await this.orbitdb.open(dbAddress);
      } catch (error: any) {
        if (!isLevelLocked(error) || this.isShuttingDown || Date.now() + waitMs > giveUpAt) {
          throw error;
        }
        syncLog(
          "Another open of the database holds its LevelDB lock; opening it again in a moment:",
          inspect({ dbAddress, inMs: waitMs }, { depth: null, colors: false, compact: false }),
        );
        await delay(waitMs);
      }
    }
  }

  /**
   * Remember an instance OrbitDB opened until it closes, and which
   * access-controller database it reads.
   */
  private noteOpenInstance(dbAddress: string, db: any): void {
    if (db == null) return;
    this.accessControllerByDatabase.set(
      dbAddress,
      this.accessControllerDatabaseOf(db),
    );
    if (this.openInstances.get(dbAddress) === db) return;
    this.openInstances.set(dbAddress, db);
    db.events?.once?.("close", () => {
      if (this.openInstances.get(dbAddress) === db) {
        this.openInstances.delete(dbAddress);
      }
    });
  }

  /**
   * Wait for an in-flight sync to finish, but give up after `timeoutMs` so a
   * coalesced caller returns promptly with the pinned record rather than
   * blocking on a slow sync.
   *
   * @param promise - The in-flight sync's completion promise.
   * @param timeoutMs - Maximum time to wait before returning anyway.
   */
  private async waitForCoalescedInFlight(
    promise: Promise<void>,
    timeoutMs: number,
  ): Promise<void> {
    await Promise.race([promise, delay(timeoutMs)]);
  }

  /**
   * Race a promise against a timeout, rejecting with a labeled error if the
   * promise does not settle in time. The timer is always cleared so it cannot
   * keep the event loop alive after the race resolves.
   *
   * @typeParam T - The promise's resolved type.
   * @param promise - The operation to bound.
   * @param timeoutMs - Timeout in ms.
   * @param label - Human-readable label included in the timeout error message.
   * @returns The promise's resolved value.
   * @throws An `Error` (`"<label> timed out after <ms>ms"`) if the timeout wins.
   */
  private async withTimeout<T>(
    promise: Promise<T>,
    timeoutMs: number,
    label: string,
  ): Promise<T> {
    // `Promise.race` settles a non-thenable immediately, handing the value
    // straight back and disabling the deadline without a word. That is how the
    // manifest load stayed unbounded for so long: it was passed the generator
    // from `blockstore.get()`, and because `this.ipfs` is `any`, neither the
    // compiler nor the runtime objected. Refuse it loudly instead.
    if (typeof (promise as { then?: unknown } | null)?.then !== "function") {
      throw new TypeError(
        `${label}: withTimeout requires a thenable, received ${typeof promise}; ` +
          "a non-promise cannot be timed out.",
      );
    }
    let timeout: ReturnType<typeof setTimeout> | null = null;
    try {
      return await Promise.race([
        promise,
        new Promise<never>((_, reject) => {
          timeout = setTimeout(
            () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timeout) clearTimeout(timeout);
    }
  }

  /**
   * Open a database and increment its reference (use) count.
   *
   * The relay opens the same database from several overlapping code paths
   * (main sync, ACL pre-open, on-demand heads). Reference counting via
   * {@link DatabaseService.databaseUseCounts} lets the last releaser close it
   * exactly once. Every `retainOpenDatabase` must be balanced by a
   * {@link DatabaseService.releaseOpenDatabase}.
   *
   * @param dbAddress - The address to open and retain.
   * @returns The opened database instance.
   */
  private async retainOpenDatabase(dbAddress: string): Promise<any> {
    const db = await this.openDatabase(dbAddress);
    this.databaseUseCounts.set(
      dbAddress,
      (this.databaseUseCounts.get(dbAddress) ?? 0) + 1,
    );
    return db;
  }

  /**
   * Decrement a database's reference count and close it once the last holder
   * releases it. Counterpart to {@link DatabaseService.retainOpenDatabase}.
   *
   * When the count drops to zero the database is closed silently; otherwise the
   * count is just decremented (another holder still needs it). Databases the
   * relay decides to keep open for replication are tracked separately in
   * {@link DatabaseService.pinnedOpenDatabases} and are not released here.
   *
   * Before the close it waits for heads still in flight, which would otherwise
   * be joined against a closed log and lost. If the database is retained again
   * during that wait, the new holder closes it when it is done.
   *
   * OrbitDB closes the database of an `orbitdb` or `orbitdb-deferred` access
   * controller with the database that reads it, and every reader shares that
   * one instance. The close goes through
   * {@link DatabaseService.closeReleasedDatabase}, which does not close a
   * controller database another open database still reads.
   *
   * @param dbAddress - The address being released.
   * @param db - The database instance to close if this was the last reference.
   * @param ignoreStream - The releasing caller's own heads stream, which is not
   * waited for.
   */
  private async releaseOpenDatabase(
    dbAddress: string,
    db: any,
    ignoreStream?: unknown,
  ): Promise<void> {
    const current = this.databaseUseCounts.get(dbAddress) ?? 0;
    if (current <= 1) {
      this.databaseUseCounts.delete(dbAddress);
      if (this.hasHeadsInFlight(dbAddress, db, ignoreStream)) {
        await this.waitForHeadsInFlight(dbAddress, db, { ignoreStream });
        if (
          this.databaseUseCounts.has(dbAddress) ||
          this.pinnedOpenDatabases.get(dbAddress) === db
        ) {
          return;
        }
      }
      await this.closeReleasedDatabase(dbAddress, db);
      return;
    }

    this.databaseUseCounts.set(dbAddress, current - 1);
  }

  /**
   * Close a database its last holder released, without closing an
   * access-controller database that another open database still reads.
   *
   * OrbitDB hands every reader of an access-controller database the same
   * instance and closes it with each of them (`access.close`), which the
   * per-address use counts do not see. "Another open database" is any
   * {@link DatabaseService.openDatabasesByAddress} has besides this one: held
   * open, or open for a moment by a sync or an on-demand heads exchange.
   *
   *   - It is itself the access-controller database of another open
   *     database: left open. That database's access controller reads this
   *     very instance, and OrbitDB closes it when that database closes.
   *   - Its access-controller database is read by another open database, is
   *     held open itself, or is retained by a sync: the database is closed,
   *     but not its access controller's database
   *     ({@link DatabaseService.closeWithoutAccessController}). Whoever still
   *     uses it closes it.
   *   - Otherwise both are closed, as OrbitDB does.
   *
   * The close path for unfollowed databases closes a whole group
   * ({@link DatabaseService.closeGroupOf}); this is the rule for the older
   * one (the end of a sync that found nothing, and the on-demand heads
   * handler).
   *
   * @param dbAddress - The released database.
   * @param db - Its instance.
   */
  private async closeReleasedDatabase(dbAddress: string, db: any): Promise<void> {
    const others = Array.from(this.openDatabasesByAddress())
      .filter(([address, other]) => address !== dbAddress && other !== db)
      .map(([, other]) => other);
    const readByAnother = (address: string) =>
      others.some((other) => this.accessControllerDatabaseOf(other) === address);
    if (readByAnother(dbAddress)) return;
    const acl = this.accessControllerDatabaseOf(db);
    if (
      acl != null &&
      acl !== dbAddress &&
      (readByAnother(acl) ||
        this.pinnedOpenDatabases.has(acl) ||
        this.databaseUseCounts.has(acl))
    ) {
      await this.closeWithoutAccessController(db);
      return;
    }
    await this.closeDatabaseSilently(db);
  }

  /**
   * Close a database and leave its access controller's database open.
   *
   * OrbitDB's `Database.close()` ends with `access.close()`; that call is
   * replaced on this database's own access controller, which is closed with
   * it and used by nothing else, by its `release()` when it has one (the
   * `orbitdb-deferred` controller detaches its listeners from the shared
   * database) and by nothing otherwise. A controller that cannot be changed
   * leaves the database open rather than close what another one reads.
   *
   * @param db - The database to close.
   */
  private async closeWithoutAccessController(db: any): Promise<void> {
    const access = db?.access;
    if (access != null && typeof access.close === "function") {
      const release =
        typeof access.release === "function"
          ? () => access.release()
          : async () => {};
      try {
        access.close = release;
      } catch {
        // frozen: assignment throws in strict mode
      }
      if (access.close !== release) return;
    }
    await this.closeDatabaseSilently(db);
  }

  /**
   * Count the joins running on a database's log.
   *
   * OrbitDB's database joins every head it receives — over a heads exchange or
   * a pubsub message — through `log.joinEntry`, and does not expose whether one
   * is running. Wrapping that method on the database's own log object is the
   * one place that sees all of them. Idempotent per log.
   *
   * @param db - An open database.
   */
  private trackJoins(db: any): void {
    const log = db?.log;
    if (
      log == null ||
      typeof log.joinEntry !== "function" ||
      this.joinActivity.has(log)
    ) {
      return;
    }
    const activity: JoinActivity = { inFlight: 0, lastActivityAt: 0 };
    const joinEntry = log.joinEntry;
    const dbAddress =
      typeof db?.address === "string" ? db.address : db?.address?.toString?.() ?? null;
    log.joinEntry = async (...args: any[]) => {
      // Refused, not joined: OrbitDB reads `false` as "nothing new" and drops
      // the head. A peer offers it again with its next heads exchange or
      // write, and the entries it skipped are fetched then.
      if (this.refusesJoin(dbAddress)) return false;
      activity.inFlight++;
      activity.lastActivityAt = Date.now();
      try {
        return await joinEntry.apply(log, args);
      } finally {
        activity.inFlight--;
        activity.lastActivityAt = Date.now();
      }
    };
    this.joinActivity.set(log, activity);
  }

  /**
   * Whether heads for a database may still arrive or are still being joined:
   * a join is running on its log, or a heads-exchange stream for it is open on
   * any connection. That includes exchanges OrbitDB's own handler took, and
   * the ones the relay's Sync dialed.
   *
   * @param dbAddress - The database's address.
   * @param db - The open database.
   * @param ignoreStream - A stream to leave out, such as the caller's own.
   */
  private hasHeadsInFlight(
    dbAddress: string,
    db: any,
    ignoreStream?: unknown,
  ): boolean {
    if ((this.joinActivity.get(db?.log)?.inFlight ?? 0) > 0) return true;

    const protocol = `${ORBITDB_HEADS_PREFIX}${dbAddress}`;
    try {
      const connections = (this.ipfs as any)?.libp2p?.getConnections?.() ?? [];
      for (const connection of connections) {
        for (const stream of connection?.streams ?? []) {
          if (stream === ignoreStream || stream?.protocol !== protocol) {
            continue;
          }
          if (stream.status === "open" || stream.status === "closing") {
            return true;
          }
        }
      }
    } catch {
      // no connection view: only the join count is known
    }
    return false;
  }

  /**
   * Wait until nothing is in flight for a database
   * ({@link DatabaseService.hasHeadsInFlight}) and nothing has been for
   * `quietMs`, or until {@link HEADS_IN_FLIGHT_MAX_WAIT_MS} has passed.
   *
   * @param dbAddress - The database's address.
   * @param db - The open database.
   * @param options - `ignoreStream` as for {@link DatabaseService.hasHeadsInFlight};
   * `quietMs` (default 0) is how long the database must have been idle, counted
   * from the start of the wait at the earliest.
   */
  private async waitForHeadsInFlight(
    dbAddress: string,
    db: any,
    options: { ignoreStream?: unknown; quietMs?: number } = {},
  ): Promise<void> {
    const quietMs = options.quietMs ?? 0;
    const startedAt = Date.now();
    while (!this.isShuttingDown) {
      const now = Date.now();
      if (now - startedAt >= HEADS_IN_FLIGHT_MAX_WAIT_MS) {
        syncLog(
          "Heads still in flight for database after the longest wait, not waiting longer:",
          inspect(
            { dbAddress, waitedMs: now - startedAt },
            { depth: null, colors: false, compact: false },
          ),
        );
        return;
      }
      if (!this.hasHeadsInFlight(dbAddress, db, options.ignoreStream)) {
        const lastActivityAt = Math.max(
          startedAt,
          this.joinActivity.get(db?.log)?.lastActivityAt ?? 0,
        );
        if (now - lastActivityAt >= quietMs) return;
      }
      await delay(50);
    }
  }

  // NOTE: do NOT try to keep the relay pubsub-subscribed to a database topic
  // across closes (tried 2026-07-22). OrbitDB's Sync bootstrap is edge-
  // triggered: writers only dial the heads exchange when they observe a
  // `subscription-change` for the topic. A relay that stays subscribed makes
  // its next database open a no-op change — writers never dial, the relay
  // never receives heads, and every sync pass reports `receivedUpdate: false`
  // (reproduced by mocha/relay-media-replication.mjs going red). The durable
  // upstream fix is for Sync to enumerate peers that are already subscribed
  // when it starts, instead of relying on the change edge.

  /**
   * Push freshly synced heads onto the database's pubsub topic.
   *
   * OrbitDB only publishes an entry when the appending peer calls
   * `sync.add()`; heads received via the heads-exchange protocol are never
   * re-announced, and Sync's per-peer one-shot cache means a browser that
   * exchanged heads with this relay BEFORE the relay obtained the writer's
   * entry will never ask again. Observed live: writer A published into a
   * topic nobody heard, the relay received the entry moments later via A's
   * proof-triggered exchange, and reader B — subscribed and mesh-grafted the
   * whole time — stayed empty until the test's 120s timeout. Re-publishing
   * the current heads through OrbitDB's own `sync.add()` delivers them to
   * every current topic subscriber; receivers de-duplicate via `joinEntry`.
   * Gated on `receivedUpdate` by the caller so unchanged syncs publish
   * nothing (no relay-to-relay echo loops).
   */
  private async republishHeadsToSubscribers(
    dbAddress: string,
    db: any,
    dbName: string | null,
  ): Promise<void> {
    try {
      const heads = (await db?.log?.heads?.()) ?? [];
      for (const head of heads) {
        await db?.sync?.add?.(head);
      }
      if (heads.length > 0) {
        syncLog("Republished synced heads to topic subscribers:", {
          dbAddress,
          dbName,
          heads: heads.length,
        });
      }
    } catch (error: any) {
      syncLog(
        "Failed to republish synced heads:",
        dbAddress,
        error?.message || String(error),
      );
    }
  }

  /**
   * Close a database, swallowing any close error.
   *
   * Closing is best-effort during release/shutdown; a failed close must never
   * propagate and abort the surrounding cleanup.
   *
   * @param db - The database to close (null/undefined is a no-op).
   */
  private async closeDatabaseSilently(db: any): Promise<void> {
    try {
      await db?.close?.();
    } catch {
      // ignore close failures
    }
  }

  /**
   * Attach `error` listeners to a database's event emitters so OrbitDB's
   * non-fatal errors are logged instead of surfacing as unhandled
   * EventEmitter errors (which would crash the process).
   *
   * Hooks both `db.events` and, when distinct, `db.sync.events`. Uses a symbol
   * marker ({@link RELAY_ERROR_HANDLER_INSTALLED}) so re-opening the same
   * emitter does not stack duplicate handlers.
   *
   * @param db - The opened database instance.
   * @param dbAddress - The address, included in each logged error payload.
   */
  private installNonFatalDatabaseErrorHandlers(db: any, dbAddress: string) {
    const attach = (emitter: any, source: string) => {
      if (!emitter?.on) return;
      if (emitter[RELAY_ERROR_HANDLER_INSTALLED]) return;

      emitter.on("error", (error: any) => {
        const payload = {
          dbAddress,
          dbName: db?.name || null,
          source,
          error: error?.message || String(error),
          stack: error?.stack || null,
        };
        // eslint-disable-next-line no-console
        console.error(
          "OrbitDB emitted a non-fatal error:",
          inspect(payload, { depth: null, colors: false, compact: false }),
        );
      });

      emitter[RELAY_ERROR_HANDLER_INSTALLED] = true;
    };

    attach(db?.events, "db.events");
    if (db?.sync?.events && db.sync.events !== db.events) {
      attach(db.sync.events, "db.sync.events");
    }
  }

  /**
   * Wrap a database's access controller `canAppend` to log *why* an append was
   * rejected — only when sync logging is enabled.
   *
   * Diagnosing "the relay silently dropped my write" is hard without knowing
   * which permission check failed. This wrapper leaves the allow/deny decision
   * untouched (it returns exactly what the original `canAppend` returns) but,
   * on a rejection, logs the writer identity/key, the payload op/key, decoded
   * delegation-action fields, and identity-verification debug from
   * {@link DatabaseService.collectDatabaseIdentityDebug}. Guarded by a
   * `__debugCanAppendWrapped` flag so it is installed at most once per access
   * controller. Failures to install are logged and swallowed.
   *
   * @param db - The opened database whose access controller to instrument.
   * @param dbAddress - The address, included in the debug logs.
   */
  private installAccessControllerDebugHooks(db: any, dbAddress: string) {
    if (!loggingConfig.enableSyncLogs) return;
    try {
      const access = db?.access;
      const canAppend = access?.canAppend;
      if (typeof canAppend !== "function" || access.__debugCanAppendWrapped)
        return;

      const wrapped = async (entry: any) => {
        const allowed = await canAppend.call(access, entry);
        if (!allowed) {
          const payload = entry?.payload || null;
          const value = payload?.value || null;
          const writerIdentityHash = entry?.identity || null;
          const writerKey = entry?.key || null;
          const identityDebug = await this.collectDatabaseIdentityDebug(
            db,
            writerIdentityHash,
          );
          // eslint-disable-next-line no-console
          console.warn(
            "🚫 Relay AC rejected append",
            inspect(
              {
                dbAddress,
                dbName: db?.name || null,
                accessType: access?.type || null,
                writerIdentityHash,
                writerKey,
                payloadOp: payload?.op || null,
                payloadKey: payload?.key || null,
                valueType: value?.type || null,
                valueAction: value?.action || null,
                valueTaskKey: value?.taskKey || null,
                valueDelegateDid: value?.delegateDid || null,
                valuePerformedBy: value?.performedBy || null,
                valueExpiresAt: value?.expiresAt || null,
                identityDebug,
              },
              { depth: null, colors: false, compact: false },
            ),
          );
        }
        return allowed;
      };

      access.canAppend = wrapped;
      access.__debugCanAppendWrapped = true;
      // eslint-disable-next-line no-console
      console.log("🔍 Relay AC debug hook installed", {
        dbAddress,
        dbName: db?.name || null,
        accessType: access?.type || null,
      });
    } catch (error: any) {
      // eslint-disable-next-line no-console
      console.warn("⚠️ Failed to install relay AC debug hook", {
        dbAddress,
        error: error?.message || String(error),
      });
    }
  }

  /**
   * Resolve an identity by its hash and report how it verifies, for
   * append-rejection diagnostics.
   *
   * Looks the identity up in OrbitDB's identities store and records both the
   * base `verifyIdentity` result (and any error) and the relay's
   * fallback-verifier result, so mismatches between the two — the usual cause
   * of rejected writes across mixed identity modes — are visible. For
   * `worker-ed25519` identities it also attaches extra worker debug. Never
   * throws: all failures are folded into the returned object.
   *
   * @param hash - The identity hash to inspect (null/undefined yields null).
   * @returns A debug object describing the identity and its verification, or
   * null when no hash was given.
   */
  private async inspectIdentityHash(hash: string | null | undefined) {
    if (!hash) return null;
    try {
      const identity = await this.orbitdb?.identities?.getIdentity?.(hash);
      if (!identity) {
        return { hash, found: false };
      }

      let baseVerified: boolean | null = null;
      let baseError: string | null = null;
      try {
        baseVerified = await this.orbitdb.identities.verifyIdentity(identity);
      } catch (error: any) {
        baseError = error?.message || String(error);
      }

      let fallbackVerified: boolean | null = null;
      try {
        fallbackVerified = await verifyIdentityWithFallback(
          this.orbitdb.identities,
          identity,
        );
      } catch (error: any) {
        return {
          hash,
          found: true,
          id: identity.id || null,
          type: identity.type || null,
          baseVerified,
          baseError,
          fallbackVerified: null,
          fallbackError: error?.message || String(error),
        };
      }

      return {
        hash,
        found: true,
        id: identity.id || null,
        type: identity.type || null,
        baseVerified,
        baseError,
        fallbackVerified,
        workerEd25519Debug:
          identity?.type === "worker-ed25519"
            ? await inspectWorkerEd25519Identity(identity)
            : null,
      };
    } catch (error: any) {
      return {
        hash,
        found: false,
        error: error?.message || String(error),
      };
    }
  }

  /**
   * Collect up to `limit` distinct writer identity hashes from a database's
   * oplog and inspect each via {@link DatabaseService.inspectIdentityHash}.
   *
   * Used by append-rejection diagnostics to show which writers appear in a
   * database (or its ACL) and whether their identities verify. Fault-tolerant:
   * an iteration error is captured into the returned object.
   *
   * @param db - The database whose log to walk.
   * @param label - A label (e.g. `"db-log"`/`"acl-log"`) identifying this set.
   * @param limit - Maximum distinct identities to inspect (default 20).
   * @returns An object with the label and the inspected identities (or an
   * error).
   */
  private async collectIdentityHashesFromLog(
    db: any,
    label: string,
    limit = 20,
  ) {
    const hashes = new Set<string>();
    try {
      for await (const entry of db?.log?.iterator?.() || []) {
        if (typeof entry?.identity === "string") hashes.add(entry.identity);
        if (hashes.size >= limit) break;
      }
    } catch (error: any) {
      return {
        label,
        error: error?.message || String(error),
        identities: [],
      };
    }

    const identities = [];
    for (const hash of hashes) {
      identities.push(await this.inspectIdentityHash(hash));
    }

    return {
      label,
      count: identities.length,
      identities,
    };
  }

  /**
   * Capture a small, log-safe snapshot of a database's live state: address,
   * name, access-controller type, head count/hashes and connected-peer count.
   * Reads that fail are ignored so the snapshot never throws.
   *
   * @param db - The database to snapshot.
   * @param label - A label identifying the call site in logs.
   * @returns A plain object describing the current state.
   */
  private async snapshotDatabaseState(db: any, label: string) {
    let headHashes: string[] = [];
    let headCount = 0;
    let peerCount = 0;

    try {
      if (db?.log?.heads) {
        const heads = await db.log.heads();
        headHashes = heads.map((entry: any) => entry?.hash).filter(Boolean);
        headCount = headHashes.length;
      }
    } catch {}

    try {
      peerCount = db?.peers?.size || 0;
    } catch {}

    return {
      label,
      address: db?.address?.toString?.() || db?.address || null,
      name: db?.name || null,
      type: db?.access?.type || null,
      headCount,
      headHashes,
      peerCount,
    };
  }

  /**
   * Assemble the full identity/state debug bundle logged when the relay's
   * access controller rejects an append.
   *
   * Combines the rejected writer's identity inspection, a snapshot of the
   * database state and its log identities, and — when the access controller
   * exposes a `debugDb` — the same for the ACL database, so a rejected write
   * can be traced to a specific identity/verification mismatch.
   *
   * @param db - The database that rejected the append.
   * @param writerIdentityHash - The rejected entry's writer identity hash.
   * @returns A composite debug object (writer, db state, per-log identities and
   * optional ACL state).
   */
  private async collectDatabaseIdentityDebug(
    db: any,
    writerIdentityHash: string | null,
  ) {
    const writer = await this.inspectIdentityHash(writerIdentityHash);
    const logs: any[] = [];
    logs.push(await this.collectIdentityHashesFromLog(db, "db-log"));

    const aclDebugDb = db?.access?.debugDb;
    if (aclDebugDb) {
      logs.push(await this.collectIdentityHashesFromLog(aclDebugDb, "acl-log"));
    }

    return {
      writer,
      state: await this.snapshotDatabaseState(db, "db"),
      logs,
      aclState: aclDebugDb
        ? await this.snapshotDatabaseState(aclDebugDb, "acl")
        : null,
    };
  }

  /**
   * Sync of one database address (the public entry point used by
   * pubsub-triggered replication). Thin wrapper over
   * {@link DatabaseService.syncAllOrbitDBRecordsWithResult} that keeps only
   * whether the pass failed; no-op while shutting down.
   *
   * The error itself is logged here and not thrown, so this answer is the only
   * way the sync queue learns of it and can run the sync again while an app is
   * subscribed (`retryFailedSync` in `orbitdb-replication-service.ts`).
   *
   * @param dbAddress - The database address to sync.
   * @returns false when a pass ran and failed; true otherwise: it finished
   * (with or without entries), it joined a pass already running, or the relay
   * is shutting down.
   */
  async syncAllOrbitDBRecords(dbAddress: string): Promise<boolean> {
    if (this.isShuttingDown) return true;
    const result = await this.syncAllOrbitDBRecordsWithResult(dbAddress);
    if (this.isShuttingDown) return true;
    return result.success || result.coalesced === true;
  }

  /**
   * Flip the shutdown flag so in-progress waits/loops
   * ({@link DatabaseService.waitForUpdateEvent}, sync passes, pin enqueue, …)
   * bail out early. Idempotent and cheap; call before {@link DatabaseService.stop}
   * or as an early shutdown signal.
   */
  beginShutdown() {
    this.isShuttingDown = true;
  }

  /**
   * Gracefully shut the service down: signal shutdown, drain and clear the
   * media pin queue, drop the maps of open/pinned databases and their use
   * counts, and stop the OrbitDB instance (swallowing any stop error). After
   * this the service must not be reused.
   */
  async stop() {
    this.beginShutdown();

    this.pinQueue.pause();
    this.pinQueue.clear();
    await this.pinQueue.onIdle();

    for (const dbAddress of [...this.eventHandlers.keys()]) {
      this.unwatchDatabaseUpdates(dbAddress);
    }
    this.pinnedOpenDatabases.clear();
    this.heldOpenLastUsedAt.clear();
    this.recentTopicMessages.clear();
    this.databaseUseCounts.clear();

    try {
      await this.orbitdb?.stop?.();
    } catch {
      // ignore stop failures
    }
  }
}
