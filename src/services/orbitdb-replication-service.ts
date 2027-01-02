import { createHeliaLight } from "helia";
import { withBitswap } from "@helia/bitswap";
import { withHTTP } from "@helia/http";
import { withLibp2p } from "@helia/libp2p";
import * as dagCbor from "@ipld/dag-cbor";
import * as dagJson from "@ipld/dag-json";
import { serviceDependencies } from "@libp2p/interface";
import * as json from "multiformats/codecs/json";
import { sha512 } from "multiformats/hashes/sha2";
import PQueue from "p-queue";
import { inspect } from "node:util";
import type { Blockstore } from "interface-blockstore";
import type { Datastore } from "interface-datastore";

import {
  getOrbitdbFastLaneBlockTimeoutMs,
  getOrbitdbFastLaneConcurrency,
  getOrbitdbFastLaneRetryMs,
  getOrbitdbSubscribeTimeoutMs,
  getOrbitdbTopicSyncCooldownMs,
  getOrbitdbTopicSyncHandedBackMax,
  getOrbitdbTopicLeaveMs,
  getOrbitdbTopicSyncRetries,
  getOrbitdbTopicSyncRetryMs,
  getOrbitdbTopicSyncMaxCooldownMs,
  getOrbitdbTopicSyncTimeoutMs,
} from "../config/orbitdb-sync-env.js";
import {
  checkHeldOpenOption,
  heldOpenLimitsEnabled,
  heldOpenLimitsFromEnv,
  heldOpenSweepMs,
  type HeldOpenLimits,
} from "../config/held-open-env.js";
import { chooseDatabasesToClose } from "./unfollowed-databases.js";
import { trackUnreadableSubscriptions } from "./unreadable-subscriptions.js";
import { isDatabaseAddress } from "./database-address.js";
import { StorageInventory } from "./storage-inventory.js";
import { StorageUsageTracker, storageDirectoriesFor, type DiskUsage } from "./storage-usage.js";
import {
  StorageAdmission,
  gateBlockstore,
  setStorageAdmissionProvider,
} from "./storage-admission.js";
import {
  storageAdmissionLimitsFromEnv,
  type StorageAdmissionLimits,
} from "../config/storage-admission-env.js";
import { OperatorJobs } from "./operator-jobs.js";
import type { PinningHttpHandlers } from "./metrics.js";
import { setHeldOpenProvider, setStorageMetricsProvider } from "./metrics.js";
import { DatabaseService } from "./database.js";
import {
  listenBeforeWantIsSent,
  sendLateWantsToNewPeer,
  sendToEachPeerByItself,
} from "./bitswap-want-race.js";
import {
  frameDialedOrbitdbHeadsStream,
  withOrbitdbHeadsFraming,
  withOrbitdbHeadsStreamLimits,
} from "./orbitdb-heads-framing.js";
import type { AccessControllerModule } from "../access/configured-access-controllers.js";
import { syncLog } from "../utils/logger.js";

/**
 * Tells which peers are other relays (`services/peer-relays.ts`). The answer
 * may take as long as the peer's identify.
 */
export type PeerRelayClassifier = {
  isPeerRelay(peer: unknown): boolean | Promise<boolean>;
  isKnownPeerRelay(peer: unknown): boolean;
};

export type OrbitdbReplicationServiceInit = {
  datastore: Datastore;
  blockstore: Blockstore;
  orbitdbDirectory?: string;
  /**
   * The relay's storage root, the one `initializeStorage` was given.
   *
   * Only the S3 disk measurement needs it: the datastore and blockstore are
   * handed in already open, so nothing else here knows where their files are.
   * Without it the sizes are reported as unmeasured rather than guessed.
   */
  storageDirectory?: string;
  /** Access controllers to register besides the built-in ones, e.g. an app's own. */
  accessControllers?: AccessControllerModule[];
  /**
   * Name of the libp2p service that tells which peers are other relays
   * (`peerRelayService`). Default `peerRelays`; when the node has no such
   * service every peer is treated alike, as before.
   */
  peerRelayServiceName?: string;
  /**
   * Close held-open databases nobody connected follows: after a quiet time,
   * and above a cap. Default: `RELAY_HELD_OPEN_QUIET_MS` and
   * `RELAY_HELD_OPEN_MAX`; with neither set nothing is closed.
   */
  heldOpen?: Partial<HeldOpenLimits>;
  /**
   * The global storage limit (S5). Taken from the environment
   * (`RELAY_STORAGE_HIGH_WATER_PERCENT`, on at 90 % by default) for whatever is
   * not given here; `false` switches it off. Needs `storageDirectory`, the disk
   * it measures. `measure` replaces `statfs` in tests.
   */
  storageAdmission?:
    | false
    | {
        limits?: Partial<StorageAdmissionLimits>;
        measure?: (path: string) => Promise<DiskUsage | null>;
      };
};

export interface OrbitdbReplicationServiceApi {
  createPinningHttpHandlers(): PinningHttpHandlers;
  syncAllOrbitDBRecords(dbAddress: string): Promise<void>;
  readonly ipfs?: any | null;
  /** The OrbitDB instance, once the service started; null before and after. */
  readonly orbitdb?: any | null;
  start(): Promise<void>;
  stop(): Promise<void>;
  afterStart?(): Promise<void>;
  beforeStop?(): Promise<void>;
}

/** `value` without the keys that are `undefined`, so they do not hide a default. */
function definedOnly<T extends object>(value: T | undefined): Partial<T> {
  const out: Partial<T> = {};
  for (const [key, entry] of Object.entries(value ?? {})) {
    if (entry !== undefined) (out as any)[key] = entry;
  }
  return out;
}

function createHeliaWithLibp2p(
  libp2p: Libp2pFacade,
  init: Pick<OrbitdbReplicationServiceInit, "datastore" | "blockstore">,
): any {
  return withRelayBitswap(
    withLibp2p(
      withHTTP(
        // Typed against the `@helia/interface` that helia 7.1.16 brings, which
        // is newer than this one: the same interface at runtime.
        createHeliaLight({
          datastore: init.datastore,
          blockstore: init.blockstore,
          codecs: [dagCbor, dagJson, json],
          hashers: [sha512],
        }) as any,
      ),
      libp2p as any,
    ),
    init.blockstore,
  );
}

/**
 * `withBitswap`, with two changes to how the relay's bitswap works.
 *
 * Bitswap answers peers from `blockstore` alone. `withBitswap(helia)` builds
 * its broker from `helia`, so the ledger that answers a peer read each wanted
 * block through `helia.blockstore`, Helia's networked blockstore. Up to
 * @helia/bitswap 4.0.8, a want for a block the relay lacked became the
 * relay's own want, with no deadline, and every block queued for that peer in
 * the same pass stayed unsent behind it (#66). 4.0.9 asks `has` first; the
 * local blockstore keeps it so whatever the version. From the local
 * blockstore such a block throws `NotFoundError`, which the ledger skips; it
 * goes out when the relay fetches it, as Helia notifies bitswap after storing
 * a fetched block. Bitswap reads its `blockstore` for nothing else, so
 * fetching is unchanged.
 *
 * And its want list is corrected (`bitswap-want-race.ts`): a want listens
 * for its block before it is sent ({@link listenBeforeWantIsSent}), no peer
 * waits for a send to another ({@link sendToEachPeerByItself}), and a new
 * peer gets what was wanted while it was being given the list
 * ({@link sendLateWantsToNewPeer}). The want list is reached through the
 * broker bitswap hands to `addBlockBroker`.
 *
 * `BitswapBlockBroker` is not exported, so the mixin is started with a view
 * of Helia whose `blockstore` is the local one and whose `addBlockBroker`
 * sees the broker. It has to be a proxy, not a prototype copy: bitswap spreads
 * its components (`{ ...helia }`).
 */
function withRelayBitswap(helia: any, blockstore: Blockstore): any {
  const addBlockBroker = (target: any) => (broker: any) => {
    const wantList = broker?.bitswap?.wantList;
    if (!listenBeforeWantIsSent(wantList)) {
      syncLog(
        "Bitswap's want list was left as it is: its addEntry does not send before it listens",
      );
    }
    if (!sendToEachPeerByItself(wantList)) {
      syncLog(
        "Bitswap's want list was left as it is: its sends do not wait for each other",
      );
    }
    if (!sendLateWantsToNewPeer(wantList)) {
      syncLog(
        "Bitswap's want list was left as it is: a new peer is sent what came up meanwhile",
      );
    }
    return target.addBlockBroker(broker);
  };
  const addMixin = (mixin: any) =>
    helia.addMixin({
      ...mixin,
      start: (node: any) =>
        mixin.start(
          new Proxy(node, {
            get: (target, prop) => {
              if (prop === "blockstore") return blockstore;
              if (prop === "addBlockBroker") return addBlockBroker(target);
              return Reflect.get(target, prop);
            },
          }),
        ),
    });
  withBitswap(
    new Proxy(helia, {
      get: (target, prop) =>
        prop === "addMixin" ? addMixin : Reflect.get(target, prop),
    }),
  );
  return helia;
}

/**
 * The libp2p OrbitDB is given, and a way to make OrbitDB exchange heads with
 * the peers already subscribed to a database it has just opened.
 *
 * OrbitDB's Sync (4.0.4) starts a heads exchange only on a
 * `subscription-change`, and a peer subscribed before the database was opened
 * brings none. That is the usual case for the relay: an app subscribes, the
 * relay subscribes to the topic at once (`ensureOrbitdbTopicSubscribed`) and
 * opens the database in its sync queue afterwards. An app that saw the relay
 * subscribe and dialled the heads exchange before the database was open was
 * refused (`UnsupportedProtocolError`) and does not try again, and the relay,
 * once the database is open, does not dial the app. Its entry then reached
 * the relay only by a later pubsub message, or never. deContact's patch of
 * OrbitDB exchanges with the subscribers on every start; the relay does it in
 * its own code, by handing OrbitDB's listeners the `subscription-change` each
 * subscriber would have brought.
 *
 * The pubsub OrbitDB sees remembers OrbitDB's `subscription-change`
 * listeners. The relay's own listener is registered on the facade itself
 * and is not among them. Each Sync takes only the events of its own topic,
 * and does not dial a peer it has exchanged with already.
 *
 * It also remembers the topics OrbitDB is subscribed to: OrbitDB subscribes
 * to a database's topic when it opens the database and leaves it when it
 * closes it, and gossipsub keeps no count of who asked. The relay, which
 * subscribes to a topic ahead of a sync, must not leave one OrbitDB is on
 * (`subscribedByOrbitdb`).
 */
export function withSubscriberExchange(libp2p: Libp2pFacade): {
  libp2p: Libp2pFacade;
  exchangeWithSubscribers: (topic: string) => number;
  subscribedByOrbitdb: (topic: string) => boolean;
} {
  const listeners = new Set<any>();
  const orbitdbTopics = new Set<string>();
  const pubsub = () => libp2p.services.pubsub as any;
  const pubsubView = new Proxy(
    {},
    {
      get: (_target, prop) => {
        const real = pubsub();
        if (prop === "addEventListener") {
          return (type: string, listener: any, options?: any) => {
            if (type === "subscription-change" && listener != null) {
              listeners.add(listener);
            }
            return real.addEventListener(type, listener, options);
          };
        }
        if (prop === "removeEventListener") {
          return (type: string, listener: any, options?: any) => {
            if (type === "subscription-change") listeners.delete(listener);
            return real.removeEventListener(type, listener, options);
          };
        }
        // As gossipsub has it: the last call decides, however many asked.
        if (prop === "subscribe") {
          return (topic: string, ...rest: unknown[]) => {
            orbitdbTopics.add(topic);
            return real.subscribe(topic, ...rest);
          };
        }
        if (prop === "unsubscribe") {
          return (topic: string, ...rest: unknown[]) => {
            orbitdbTopics.delete(topic);
            return real.unsubscribe(topic, ...rest);
          };
        }
        const value = Reflect.get(real, prop);
        return typeof value === "function" ? value.bind(real) : value;
      },
    },
  );
  const services = new Proxy(libp2p.services, {
    get: (target, prop) =>
      prop === "pubsub" ? pubsubView : Reflect.get(target, prop),
  });

  const exchangeWithSubscribers = (topic: string): number => {
    const subscribers: unknown[] = pubsub()?.getSubscribers?.(topic) ?? [];
    for (const peerId of subscribers) {
      const event = new CustomEvent("subscription-change", {
        detail: { peerId, subscriptions: [{ topic, subscribe: true }] },
      });
      for (const listener of [...listeners]) {
        try {
          const result =
            typeof listener === "function"
              ? listener(event)
              : listener.handleEvent?.(event);
          // OrbitDB reports a failed exchange as an `error` event itself.
          Promise.resolve(result).catch(() => {});
        } catch {
          // One listener's failure does not keep the others from the event.
        }
      }
    }
    return subscribers.length;
  };

  const view = new Proxy(libp2p, {
    get: (target, prop) => {
      if (prop === "services") return services;
      const value = Reflect.get(target, prop);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  return {
    libp2p: view,
    exchangeWithSubscribers,
    subscribedByOrbitdb: (topic: string) => orbitdbTopics.has(topic),
  };
}

type StreamHandlerRecordLike = {
  /** libp2p 3 calls a handler as `(stream, connection)`. */
  handler: (stream: any, connection: any) => Promise<void>;
  options?: Record<string, unknown>;
};

type Libp2pFacade = {
  peerId: unknown;
  peerStore: unknown;
  contentRouting: unknown;
  peerRouting: unknown;
  metrics: unknown;
  logger: unknown;
  services: Record<string, unknown>;
  status: "started";
  isStarted: () => boolean;
  addEventListener: (type: string, listener: any) => void;
  removeEventListener: (type: string, listener: any) => void;
  dispatchEvent: (event: Event) => boolean;
  safeDispatchEvent?: (type: string, init?: Record<string, unknown>) => boolean;
  getConnections: (peerId?: unknown) => unknown[];
  getMultiaddrs: () => unknown[];
  getProtocols: () => string[];
  dial: (peer: unknown, options?: Record<string, unknown>) => Promise<any>;
  dialProtocol: (
    peer: unknown,
    protocols: string | string[],
    options?: Record<string, unknown>,
  ) => Promise<any>;
  hangUp: (peer: unknown, options?: Record<string, unknown>) => Promise<void>;
  handle: (
    protocols: string | string[],
    handler: unknown,
    options?: Record<string, unknown>,
  ) => Promise<void>;
  unhandle: (
    protocols: string | string[],
    options?: Record<string, unknown>,
  ) => Promise<void>;
  register: (
    protocol: string,
    topology: unknown,
    options?: Record<string, unknown>,
  ) => Promise<string>;
  unregister: (id: string) => void;
  isDialable: (
    multiaddr: unknown,
    options?: Record<string, unknown>,
  ) => Promise<boolean>;
  start: () => Promise<void>;
  stop: () => Promise<void>;
};

/** @internal Exported for tests. */
export function createLibp2pServiceFacade(components: any): Libp2pFacade {
  const events = components.events;
  const services = new Proxy<Record<string, unknown>>(
    {},
    {
      get: (_target, prop) => {
        if (typeof prop !== "string") return undefined;
        return components[prop];
      },
    },
  );

  const dial = async (peer: unknown, options: Record<string, unknown> = {}) => {
    return await components.connectionManager.openConnection(peer, {
      priority: 75,
      ...options,
    });
  };

  return {
    peerId: components.peerId,
    peerStore: components.peerStore,
    contentRouting: components.contentRouting,
    peerRouting: components.peerRouting,
    metrics: components.metrics,
    logger: components.logger,
    services,
    status: "started",
    isStarted: () => true,
    addEventListener: events.addEventListener.bind(events),
    removeEventListener: events.removeEventListener.bind(events),
    dispatchEvent: events.dispatchEvent.bind(events),
    safeDispatchEvent: events.safeDispatchEvent?.bind(events),
    getConnections: (peerId?: unknown) =>
      components.connectionManager.getConnections(peerId),
    getMultiaddrs: () => components.addressManager.getAddresses(),
    getProtocols: () => components.registrar.getProtocols(),
    dial,
    dialProtocol: async (
      peer: unknown,
      protocols: string | string[],
      options: Record<string, unknown> = {},
    ) => {
      const connection = await dial(peer, options);
      const protocolList = Array.isArray(protocols) ? protocols : [protocols];
      // OrbitDB reads a heads stream chunk by chunk as one head per chunk
      // (orbitdb/orbitdb#1261); see orbitdb-heads-framing.ts.
      return frameDialedOrbitdbHeadsStream(
        await connection.newStream(protocolList, options),
        protocolList,
        connection.remotePeer != null ? String(connection.remotePeer) : undefined,
      );
    },
    hangUp: async (peer: unknown, options?: Record<string, unknown>) => {
      await components.connectionManager.closeConnections(peer, options);
    },
    handle: async (
      protocols: string | string[],
      handler: unknown,
      options?: Record<string, unknown>,
    ) => {
      const protocolList = Array.isArray(protocols) ? protocols : [protocols];
      await Promise.all(
        protocolList.map(
          async (protocol) =>
            await components.registrar.handle(
              protocol,
              // Heads one at a time, as for dialled streams above.
              withOrbitdbHeadsFraming(protocol, handler),
              withOrbitdbHeadsStreamLimits(protocol, options),
            ),
        ),
      );
    },
    unhandle: async (
      protocols: string | string[],
      options?: Record<string, unknown>,
    ) => {
      const protocolList = Array.isArray(protocols) ? protocols : [protocols];
      await Promise.all(
        protocolList.map(
          async (protocol) =>
            await components.registrar.unhandle(protocol, options),
        ),
      );
    },
    register: async (
      protocol: string,
      topology: unknown,
      options?: Record<string, unknown>,
    ) => {
      return await components.registrar.register(protocol, topology, options);
    },
    unregister: (id: string) => {
      components.registrar.unregister(id);
    },
    isDialable: async (
      multiaddr: unknown,
      options?: Record<string, unknown>,
    ) => {
      return await components.connectionManager.isDialable(multiaddr, options);
    },
    start: async () => {},
    stop: async () => {},
  };
}

/**
 * Await `value`, but give up after `timeoutMs` and reject instead.
 *
 * The underlying work is not cancellable, so it keeps running detached; only the
 * waiting stops. Its rejection is handled here so dropping it cannot surface as
 * an unhandled rejection.
 *
 * `value` need not be a promise. gossipsub 16's `subscribe()` returns
 * `undefined`, and calling `.catch` on that threw a `TypeError` on every
 * explicit subscribe from 0.10.7 on (#66). A plain value simply wins the race.
 * (`DatabaseService.withTimeout` refuses non-thenables on purpose: there one
 * means a generator was passed by mistake. Here it is the normal case.)
 */
async function withDeadline<T>(
  value: T | PromiseLike<T>,
  timeoutMs: number,
  label: string,
): Promise<T> {
  const promise = Promise.resolve(value);
  promise.catch(() => {});
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expiry = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
    timer.unref?.();
  });
  try {
    return await Promise.race([promise, expiry]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

export type OrbitdbSyncQueueStats = {
  /** Topic syncs waiting for a free slot. */
  waiting: number;
  /** Topic syncs currently running. */
  active: number;
  /**
   * The topics in those slots and how long each has held one, longest first.
   * `active` alone cannot answer the question that matters when syncs stall —
   * *which* database is stuck — and answering it used to mean reading the
   * relay's journal on the host.
   */
  activeTopics: Array<{ topic: string; runningMs: number }>;
  /** Topics queued or running, i.e. deduped against re-announcement. */
  queuedTopics: number;
  /** Topics currently held back after a sync timed out (or its task threw). */
  cooldownTopics: number;
  /**
   * Topics whose sync failed and is to run again, because an app is still
   * subscribed (`RELAY_ORBITDB_SYNC_RETRY_MS`, `RELAY_ORBITDB_SYNC_RETRIES`).
   */
  retryingTopics: number;
  /** Syncs whose slot was reclaimed because they exceeded the timeout. */
  timedOutSyncs: number;
  /**
   * Syncs that are still at work without a slot: they timed out, or gave
   * their slot back when nobody had the database any more. A sync cannot be
   * stopped, so these run beside the two in `active`.
   */
  detached: number;
  /** Syncs that gave their slot back because nobody had the database any more. */
  handedBackSyncs: number;
  /** Topics the relay subscribed to for a sync whose database is not open here yet. */
  awaitedTopics: number;
};

type OrbitdbReplicationHandlers = {
  cleanup: () => Promise<void>;
  getQueueStats: () => OrbitdbSyncQueueStats;
  /**
   * One look at the held-open databases: close the ones to close, and queue a
   * sync for a closed one that is followed again. Runs on a timer when a limit
   * is set; does nothing when none is.
   */
  sweepHeldOpen: () => Promise<void>;
  /**
   * One look at the topics the relay subscribed to for a sync: leave the
   * ones whose subscription is of no use any more. Runs on a timer.
   */
  leaveUnusedTopics: () => void;
};

/** How often a running sync looks whether anybody still has its database. */
const NOBODY_HAS_IT_CHECK_MS = 1000;

/**
 * How many topics the relay subscribes to ahead of a database it does not
 * have open yet. The relay sends all its subscriptions to each peer that
 * connects, in one message, and a peer does not read a message with too many.
 * Above this a sync runs without the early subscription; OrbitDB subscribes
 * when it opens the database.
 */
const MAX_AWAITED_TOPICS = 512;

/**
 * Wire the relay's pubsub events to OrbitDB topic syncs.
 *
 * Exported for `mocha/orbitdb-sync-queue.mjs`, which drives it with a fake
 * pubsub and a database service that hangs on demand — the cheapest way to
 * reproduce a jammed queue without a real relay.
 */
export function setupOrbitdbReplicationHandlers(
  libp2p: Libp2pFacade,
  databaseService: DatabaseService,
  options: {
    peerRelays?: PeerRelayClassifier | null;
    heldOpen?: HeldOpenLimits | null;
    /**
     * Whether OrbitDB is subscribed to a topic
     * ({@link withSubscriberExchange}). Without it the relay leaves no topic:
     * it cannot tell whose subscription it would end.
     */
    orbitdbSubscribed?: ((topic: string) => boolean) | null;
  } = {},
): OrbitdbReplicationHandlers {
  const peerRelays = options.peerRelays ?? null;
  const orbitdbSubscribed = options.orbitdbSubscribed ?? null;
  const heldOpen = heldOpenLimitsEnabled(options.heldOpen)
    ? options.heldOpen!
    : null;
  databaseService.closingEnabled = heldOpen != null;
  const syncQueue = new PQueue({ concurrency: 2 });
  const subscribedOrbitdbTopics = new Set<string>();
  /** Topics whose heads are published once their sync has the database open. */
  const announceAfterSync = new Set<string>();
  /**
   * The "held on disk?" reads for a peer relay's topics, a few at a time: a
   * peer relay sends all its subscriptions at once when it connects.
   */
  const peerRelayTopicQueue = new PQueue({ concurrency: 8 });
  /** Topics with such a read waiting or running: one at a time for each. */
  const peerRelayTopicsPending = new Set<string>();
  const queuedOrbitdbSyncTopics = new Set<string>();
  /** Topic -> when its task took a slot, for the `activeTopics` readout. */
  const activeSyncStartedAt = new Map<string, number>();
  /**
   * Earliest time a topic may re-enter the queue after its sync timed out or
   * threw. The delay doubles up to a cap, so a database that can never be
   * synced costs a slot occasionally instead of continuously.
   */
  const syncRetryBackoff = new Map<
    string,
    { notBefore: number; delayMs: number }
  >();
  const subscribeTimeoutMs = getOrbitdbSubscribeTimeoutMs();
  const syncTimeoutMs = getOrbitdbTopicSyncTimeoutMs();
  const syncCooldownMs = getOrbitdbTopicSyncCooldownMs();
  const syncMaxCooldownMs = getOrbitdbTopicSyncMaxCooldownMs();
  const syncRetryMs = getOrbitdbTopicSyncRetryMs();
  const syncRetries = getOrbitdbTopicSyncRetries();
  const syncHandedBackMax = getOrbitdbTopicSyncHandedBackMax();
  /**
   * Sync passes at work without a slot. Neither OrbitDB nor Helia takes an
   * abort signal, so such a pass runs until it ends by itself.
   *
   * The pass of a topic that gave its slot back ({@link nobodyHasIt}): one
   * for each topic, and no more of them than `syncHandedBackMax`. A later
   * sync of the topic waits for this pass, in a slot again, instead of
   * beginning another.
   */
  const handedBackByTopic = new Map<string, Promise<boolean>>();
  /**
   * How many passes of a topic timed out and have not ended. Counted, not
   * kept: one that never ends would be kept for good.
   */
  const timedOutAtWork = new Map<string, number>();
  let handedBackSyncs = 0;
  /**
   * Topics whose sync failed: how many times it has been run again since, and
   * the timer of the next run. See {@link retryFailedSync}.
   */
  const failedSyncRetries = new Map<
    string,
    { attempt: number; timer?: ReturnType<typeof setTimeout> }
  >();
  /**
   * The fast lane: a queue of its own for fetching a new topic's manifest
   * chain, so finding a database never waits behind full syncs (#66). Its
   * items are a few bounded block fetches, so they cannot hold it for long.
   */
  const fastLaneQueue = new PQueue({
    concurrency: getOrbitdbFastLaneConcurrency(),
  });
  const fastLaneBlockTimeoutMs = getOrbitdbFastLaneBlockTimeoutMs();
  const fastLaneRetryMs = getOrbitdbFastLaneRetryMs();
  const fastLaneAbort = new AbortController();
  /** Topic -> first sight and how its chain fetch went. */
  const fastLaneTopics = new Map<
    string,
    {
      firstSeenAt: number;
      attempts: number;
      state: "pending" | "held" | "failed";
      settledAt: number;
    }
  >();
  const pubsub = libp2p.services.pubsub as any;
  let isShuttingDown = false;
  let timedOutSyncs = 0;

  /**
   * On first sight of a topic, fetch the blocks a peer needs to open its
   * database: the manifest and its access controller. A topic whose chain
   * could not be had is tried again on a later sighting, after
   * `fastLaneRetryMs`; one that is held is never fetched again.
   *
   * Logs the time from first sight to chain held, so a CI log shows how long
   * the relay took to learn each database without matching it against
   * browser output.
   */
  const fetchManifestChainOnFirstSight = (topic: string) => {
    if (!isDatabaseAddress(topic)) return;
    // Nothing is fetched for a database the relay may not take in now.
    if (databaseService.syncRefusal?.(topic, false) != null) return;
    const now = Date.now();
    const known = fastLaneTopics.get(topic);
    if (
      known !== undefined &&
      (known.state !== "failed" || now - known.settledAt < fastLaneRetryMs)
    ) {
      return;
    }

    const entry = {
      firstSeenAt: known?.firstSeenAt ?? now,
      attempts: (known?.attempts ?? 0) + 1,
      state: "pending" as "pending" | "held" | "failed",
      settledAt: 0,
    };
    fastLaneTopics.set(topic, entry);
    fastLaneQueue
      .add(async () => {
        if (isShuttingDown) return;
        const startedAt = Date.now();
        const result = await databaseService.fetchManifestChain(topic, {
          blockTimeoutMs: fastLaneBlockTimeoutMs,
          signal: fastLaneAbort.signal,
        });
        entry.state = result.held ? "held" : "failed";
        entry.settledAt = Date.now();
        if (isShuttingDown) return;
        syncLog(
          result.held
            ? "Fast lane held manifest chain:"
            : "Fast lane could not fetch manifest chain:",
          inspect(
            {
              topic,
              ...(result.dbName ? { dbName: result.dbName } : {}),
              latencyMs: entry.settledAt - entry.firstSeenAt,
              queuedMs: startedAt - now,
              attempt: entry.attempts,
              blocks: result.blocks.length,
              ...(result.failure ? { failure: result.failure } : {}),
            },
            { depth: null, colors: false, compact: false },
          ),
        );
      })
      .catch((error: any) => {
        entry.state = "failed";
        entry.settledAt = Date.now();
        syncLog(
          "Fast lane manifest fetch failed:",
          topic,
          error?.message || String(error),
        );
      });
  };

  const ensureOrbitdbTopicSubscribed = async (topic: string) => {
    if (!isDatabaseAddress(topic)) return;
    if (subscribedOrbitdbTopics.has(topic)) return;
    // As many as the relay awaits a database for: this one is synced without
    // the early subscription. OrbitDB subscribes when it opens the database.
    if (subscribedOrbitdbTopics.size >= MAX_AWAITED_TOPICS) return;

    try {
      // Defence in depth only. 0.10.7 added this believing it was where topic
      // syncs hung; it is not — gossipsub's subscribe is synchronous, so the
      // await cannot block. The real hang was the unbounded manifest fetch in
      // `prefetchManifestForLogging` below, fixed in 0.10.8. This deadline stays
      // because `pubsub` is untyped here and another implementation may well
      // return a promise.
      await withDeadline(
        pubsub.subscribe(topic),
        subscribeTimeoutMs,
        `pubsub subscribe for ${topic}`,
      );
      subscribedOrbitdbTopics.add(topic);
    } catch (error: any) {
      syncLog(
        "Failed to subscribe relay pubsub to OrbitDB topic:",
        topic,
        error?.message || String(error),
      );
      return;
    }

    // Not awaited: the prefetch only puts the name in this log line, and the
    // sync that follows loads the same manifest as its first step. Awaiting it
    // here would hold the slot twice over for a manifest nobody serves — 5 s
    // in the prefetch, then 5 s again in the sync — and 0.10.10's CI logs show
    // 5 to 19 such topics per suite.
    void databaseService
      .prefetchManifestForLogging(topic)
      .catch(() => {})
      .then(() => {
        const dbName = databaseService.getCachedDbName(topic);
        syncLog(
          "Explicitly subscribed relay pubsub to OrbitDB topic:",
          inspect(dbName ? { topic, dbName } : { topic }, {
            depth: null,
            colors: false,
            compact: false,
          }),
        );
      });
  };

  /**
   * Whether nobody can give this relay the database any more: it has no copy
   * of it, and no connected app is subscribed to its topic (gossipsub drops a
   * peer from a topic's subscribers when it disconnects). OrbitDB asks for the
   * manifest, or for the access controller's block, for 30 s all the same, and
   * the sync holds one of two slots meanwhile: a few visitors who only looked
   * in kept everybody else's databases waiting.
   *
   * A manifest alone is no copy ({@link DatabaseService.hasCopy}): the fast
   * lane has it within moments of the announcement, and it does not open a
   * database whose access controller's block is missing.
   *
   * Another relay's subscription does not count. A relay subscribes to a
   * topic when it begins a sync, before it has anything of the database, so
   * its subscription does not say it has the database: two connected relays
   * that were each asked for a database nobody serves held each other's slot.
   * A database the other relay does have is not lost by this. The sync runs
   * on without its slot ({@link runTopicSyncWithTimeout}), and the next sync
   * of the topic waits for that same pass.
   *
   * "Not known" is not "nobody": a pubsub that cannot name a topic's
   * subscribers, a connected peer whose subscriptions could not be read, or a
   * database service that cannot tell what it has leave the sync alone.
   */
  const nobodyHasIt = (topic: string): boolean => {
    if (
      typeof pubsub?.getSubscribers !== "function" ||
      typeof databaseService.hasCopy !== "function"
    ) {
      return false;
    }
    return (
      !hasSubscribedApp(topic) &&
      peersWithUnknownFollows() === 0 &&
      !databaseService.hasCopy(topic)
    );
  };

  /** Whether a pass of this topic's sync is at work without a slot. */
  const hasDetachedSync = (topic: string): boolean =>
    handedBackByTopic.has(topic) || timedOutAtWork.has(topic);

  /** What ends a pass that went on without a slot; told only to the log. */
  const logDetachedEnd = (topic: string, synced: boolean, slot: string): void => {
    syncLog(
      "A sync that went on without its slot has ended:",
      inspect(
        { topic, synced, slot },
        { depth: null, colors: false, compact: false },
      ),
    );
  };

  /**
   * Note a pass that gave its slot back, until it ends or a later sync of
   * its topic takes it up again ({@link runTopicSyncWithTimeout}).
   */
  const noteHandedBack = (topic: string, work: Promise<boolean>): void => {
    handedBackByTopic.set(topic, work);
    void work
      .then(
        (synced) => synced,
        () => false,
      )
      .then((synced) => {
        // Taken up again by a later sync, which has the outcome.
        if (handedBackByTopic.get(topic) !== work) return;
        handedBackByTopic.delete(topic);
        if (isShuttingDown) return;
        logDetachedEnd(topic, synced, "handed back");
        leaveTopicIfUnused(topic);
      });
  };

  /** Count a pass that timed out, until it ends. */
  const noteTimedOut = (topic: string, work: Promise<boolean>): void => {
    timedOutAtWork.set(topic, (timedOutAtWork.get(topic) ?? 0) + 1);
    void work
      .then(
        (synced) => synced,
        () => false,
      )
      .then((synced) => {
        const left = (timedOutAtWork.get(topic) ?? 1) - 1;
        if (left > 0) timedOutAtWork.set(topic, left);
        else timedOutAtWork.delete(topic);
        if (isShuttingDown) return;
        logDetachedEnd(topic, synced, "timed out");
        leaveTopicIfUnused(topic);
      });
  };

  /**
   * Leave a topic the relay subscribed to for a sync
   * ({@link ensureOrbitdbTopicSubscribed}) once the subscription is of no use.
   *
   * The relay never left one. Each topic anybody announced stayed in the
   * relay's subscriptions, which it sends in one message to every peer that
   * connects, and stayed visible to other relays as a subscriber of a
   * database the relay might never have had.
   *
   *   - A sync of it waits or runs: kept, the sync asked for it.
   *   - OrbitDB is subscribed, because it has the database open: the relay
   *     does not leave it, and only drops its note. gossipsub keeps no count
   *     of who asked, so leaving would end OrbitDB's subscription with the
   *     relay's; OrbitDB leaves the topic itself when the database is closed.
   *     Without a way to ask OrbitDB, no topic is left.
   *   - An app is subscribed, or what a connected peer follows is not known:
   *     kept. The app's next message on the topic is what syncs a database
   *     whose sync failed.
   *   - Otherwise the relay leaves it. Everything from the question to the
   *     call is synchronous, so OrbitDB cannot subscribe in between.
   */
  const leaveTopicIfUnused = (topic: string): void => {
    if (!subscribedOrbitdbTopics.has(topic) || isShuttingDown) return;
    if (
      orbitdbSubscribed == null ||
      typeof pubsub?.unsubscribe !== "function" ||
      typeof pubsub?.getSubscribers !== "function"
    ) {
      return;
    }
    if (queuedOrbitdbSyncTopics.has(topic) || hasDetachedSync(topic)) return;
    if (orbitdbSubscribed(topic)) {
      subscribedOrbitdbTopics.delete(topic);
      return;
    }
    if (hasSubscribedApp(topic) || peersWithUnknownFollows() > 0) return;
    subscribedOrbitdbTopics.delete(topic);
    try {
      const left: unknown = pubsub.unsubscribe(topic);
      if (typeof (left as any)?.catch === "function") {
        (left as Promise<unknown>).catch(() => {});
      }
    } catch (error: any) {
      syncLog(
        "Failed to leave an OrbitDB topic:",
        topic,
        error?.message || String(error),
      );
    }
  };

  /**
   * One look at every topic the relay subscribed to for a sync. On a timer:
   * gossipsub dispatches no event for the topics of a peer that disconnects.
   */
  const leaveUnusedTopics = (): void => {
    for (const topic of [...subscribedOrbitdbTopics]) leaveTopicIfUnused(topic);
  };
  const leaveTimer = setInterval(leaveUnusedTopics, getOrbitdbTopicLeaveMs());
  leaveTimer.unref?.();

  /**
   * Run one topic's sync, but stop *waiting* on it after `syncTimeoutMs`, or
   * once nobody has the database any more ({@link nobodyHasIt}).
   *
   * The work itself cannot be cancelled — `syncAllOrbitDBRecords` bottoms out in
   * OrbitDB and Helia calls that take no abort signal — so it then keeps
   * running detached and only the queue slot is handed back. That is the whole
   * point: two databases that never finish syncing used to hold both slots for
   * good, which silently switched off pubsub-driven discovery for the entire
   * relay. `POST /pinning/sync` kept answering throughout, because the HTTP
   * handler calls the database service directly and never touches this queue,
   * so from the outside the node looked healthy.
   *
   * A slot handed back is one more sync at work, so only so many passes run
   * on that way at once (`RELAY_ORBITDB_SYNC_HANDED_BACK_MAX`, 8). Above that
   * a sync keeps its slot until it ends or times out, as before slots were
   * handed back: whoever subscribes, waits for the sync to begin and leaves
   * cannot start more syncs than that beside the two slots.
   *
   * A pass that was handed back and is still at work is not begun a second
   * time. The next sync of its topic waits for that pass, in a slot again,
   * and gets what it ends with: joining it through the database service
   * would answer "completed" after a short wait, whatever became of it.
   *
   * @returns `completed` when the sync finished inside the timeout, `failed`
   * when it finished and the database service reported the pass failed
   * (`syncAllOrbitDBRecords` answered false; it logs the error and does not
   * throw it), `timed-out` when the timeout came first, `abandoned` when the
   * last subscriber left before the relay had a copy.
   */
  const runTopicSyncWithTimeout = async (
    topic: string,
  ): Promise<"completed" | "failed" | "timed-out" | "abandoned"> => {
    const earlier = handedBackByTopic.get(topic);
    handedBackByTopic.delete(topic);
    const work =
      earlier ??
      (async () => {
        await ensureOrbitdbTopicSubscribed(topic);
        const synced = await databaseService.syncAllOrbitDBRecords(topic);
        if (announceAfterSync.delete(topic)) {
          await databaseService.announceHeads(topic);
        }
        return (synced as unknown) !== false;
      })();
    // The detached run outlives the race on timeout; keep its rejection handled.
    work.catch(() => {});

    let timer: ReturnType<typeof setTimeout> | undefined;
    const expiry = new Promise<"timed-out">((resolve) => {
      timer = setTimeout(() => resolve("timed-out"), syncTimeoutMs);
      timer.unref?.();
    });
    // Looked at on a timer: gossipsub dispatches no event for the topics of a
    // peer that disconnects.
    let watch: ReturnType<typeof setInterval> | undefined;
    let handedBack = false;
    const abandoned = new Promise<"abandoned">((resolve) => {
      watch = setInterval(() => {
        if (handedBack || handedBackByTopic.size >= syncHandedBackMax) return;
        let gone = false;
        try {
          gone = nobodyHasIt(topic);
        } catch {
          // Not known, so not nobody.
        }
        if (!gone) return;
        // Counted here, before another sync's watch looks at the count.
        handedBack = true;
        noteHandedBack(topic, work);
        resolve("abandoned");
      }, NOBODY_HAS_IT_CHECK_MS);
      watch.unref?.();
    });

    try {
      const outcome = await Promise.race([
        work.then((synced) => (synced ? "completed" : "failed") as "completed" | "failed"),
        expiry,
        abandoned,
      ]);
      if (outcome === "abandoned") {
        handedBackSyncs++;
        syncLog(
          "Nobody connected has the database any more, releasing its slot:",
          topic,
        );
        return outcome;
      }
      if (outcome !== "timed-out") return outcome;

      timedOutSyncs++;
      noteTimedOut(topic, work);
      syncLog(
        "Queued OrbitDB topic sync timed out, releasing its slot:",
        inspect(
          { topic, timeoutMs: syncTimeoutMs },
          { depth: null, colors: false, compact: false },
        ),
      );
      return "timed-out";
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      if (watch !== undefined) clearInterval(watch);
    }
  };

  const noteSyncSetback = (topic: string) => {
    const previousDelayMs = syncRetryBackoff.get(topic)?.delayMs ?? 0;
    const delayMs = Math.min(
      previousDelayMs > 0 ? previousDelayMs * 2 : syncCooldownMs,
      syncMaxCooldownMs,
    );
    syncRetryBackoff.set(topic, { notBefore: Date.now() + delayMs, delayMs });
  };

  /**
   * Whether an app is subscribed to the topic: a connected peer that is not
   * known to be another relay. Unlike {@link hasKnownFollower}, a pubsub that
   * cannot name a topic's subscribers has none here: this decides whether to
   * spend a sync slot again, not whether to close a database.
   */
  const hasSubscribedApp = (topic: string): boolean => {
    if (typeof pubsub?.getSubscribers !== "function") return false;
    for (const peer of pubsub.getSubscribers(topic) ?? []) {
      if (peerRelays?.isKnownPeerRelay(peer) === true) continue;
      return true;
    }
    return false;
  };

  /** Forget a topic's failed syncs: it synced, timed out, or the relay holds it. */
  const forgetFailedSync = (topic: string) => {
    const retry = failedSyncRetries.get(topic);
    if (retry?.timer !== undefined) clearTimeout(retry.timer);
    failedSyncRetries.delete(topic);
  };

  /**
   * Run a sync that failed again, later, while an app is subscribed to its
   * topic.
   *
   * A sync used to run only on a message or a subscription on the topic. When
   * it failed (in pad: the relay's want for the access controller's `/ipfs/`
   * block ended after OrbitDB's 30 s with `LoadBlockFailedError`), an app
   * that had written everything before the relay looked sent neither again,
   * and the relay never held its database although the app stayed connected
   * and subscribed.
   *
   * Bounded three ways:
   *   - only while an app is subscribed ({@link hasSubscribedApp}), checked
   *     at the failure and again when the timer fires;
   *   - only for a database whose manifest the relay holds
   *     (`holdsOnDisk`, no network): the database exists, and its author was
   *     there to serve the manifest. A subscription alone does not make the
   *     relay spend a slot on a topic again and again;
   *   - at most `RELAY_ORBITDB_SYNC_RETRIES` times (5), the wait from
   *     `RELAY_ORBITDB_SYNC_RETRY_MS` (5 s) doubling up to the cooldown
   *     (60 s): 5, 10, 20, 40, 60 s. After that the topic waits for a
   *     message or subscription, as before.
   *
   * A message or subscription in the meantime syncs the topic at once, as
   * before; its outcome then counts as the next attempt. A sync that timed out
   * keeps its cooldown and is not run again here.
   */
  const retryFailedSync = async (topic: string): Promise<void> => {
    const previous = failedSyncRetries.get(topic);
    if (previous?.timer !== undefined) clearTimeout(previous.timer);
    const attempt = (previous?.attempt ?? 0) + 1;
    let reason: string | null = null;
    if (attempt > syncRetries) {
      reason = syncRetries > 0 ? "tried often enough" : "retries are off";
    } else if (!hasSubscribedApp(topic)) {
      reason = "no app is subscribed";
    } else if (
      typeof databaseService.holdsOnDisk === "function" &&
      !(await databaseService.holdsOnDisk(topic).catch(() => false))
    ) {
      reason = "its manifest is not held here";
    }
    if (isShuttingDown) return;
    if (reason != null) {
      failedSyncRetries.delete(topic);
      syncLog(
        "Sync failed; not running it again until the topic is seen again:",
        inspect(
          { topic, reason },
          { depth: null, colors: false, compact: false },
        ),
      );
      return;
    }
    const delayMs = Math.min(
      syncRetryMs * 2 ** (attempt - 1),
      Math.max(syncRetryMs, syncCooldownMs),
    );
    const retry: { attempt: number; timer?: ReturnType<typeof setTimeout> } = {
      attempt,
    };
    retry.timer = setTimeout(() => {
      if (failedSyncRetries.get(topic) !== retry) return;
      retry.timer = undefined;
      if (isShuttingDown) return;
      if (databaseService.isHeldOpen(topic)) {
        failedSyncRetries.delete(topic);
        return;
      }
      if (!hasSubscribedApp(topic)) {
        failedSyncRetries.delete(topic);
        syncLog(
          "Not running a failed sync again: no app is subscribed any more:",
          topic,
        );
        return;
      }
      queueTopicSync(topic);
    }, delayMs);
    retry.timer.unref?.();
    failedSyncRetries.set(topic, retry);
    syncLog(
      "Sync failed; running it again while an app is subscribed:",
      inspect(
        { topic, attempt, of: syncRetries, inMs: delayMs },
        { depth: null, colors: false, compact: false },
      ),
    );
  };

  /**
   * @param announceHeads publish the database's heads once the sync has it
   * open: for a database opened for a peer relay, see
   * {@link DatabaseService.announceHeads}.
   */
  /**
   * Reopens of databases closed for want of a follower, outside the sync
   * queue: the relay holds their entries on disk, so it opens them, holds
   * them open and publishes their heads, without the sync's wait for an
   * update that a database with nothing new never sends (about 5 s of one of
   * two slots each, so 1,000 returning databases took most of an hour).
   */
  const reopenQueue = new PQueue({ concurrency: 8 });
  const reopenPending = new Set<string>();
  const scheduleReopen = (topic: string): boolean => {
    if (reopenPending.has(topic)) return true;
    reopenPending.add(topic);
    void reopenQueue
      .add(async () => {
        try {
          if (isShuttingDown) return;
          const held = await databaseService.reopenClosedDatabase(topic);
          if (held) {
            await databaseService.announceHeads(topic);
            if (
              heldOpen != null &&
              heldOpen.max > 0 &&
              databaseService.pinnedOpenDatabases.size > heldOpen.max
            ) {
              sweepHeldOpenSoon();
            }
          } else if (!isShuttingDown && !databaseService.isHeldOpen(topic)) {
            // Not opened this way: the sync queue tries, as for any topic.
            queueTopicSync(topic, true);
          }
        } catch (error: any) {
          syncLog(
            "Reopening a closed database failed; queueing a sync:",
            topic,
            error?.message || String(error),
          );
          if (!isShuttingDown) queueTopicSync(topic, true);
        } finally {
          reopenPending.delete(topic);
        }
      })
      .catch(() => {});
    return true;
  };

  const scheduleOrbitdbTopicSync = (topic: string, announceHeads = false) => {
    if (!isDatabaseAddress(topic)) return;
    if (databaseService.syncRefusal?.(topic, false) === "database-removed") return;
    // A database closed for want of a follower is opened from disk, as after
    // a restart, and its heads are published once it is: its follower
    // subscribed before it was open here.
    if (
      heldOpen != null &&
      databaseService.wasClosedUnfollowed(topic) &&
      !databaseService.isHeldOpen(topic)
    ) {
      scheduleReopen(topic);
      return;
    }
    // Refused here rather than in the queue: a refused sync would count as a
    // failed one and be retried.
    // A database held open needs no sync and is not counted as refused.
    if (!databaseService.isHeldOpen(topic) && databaseService.syncRefusal?.(topic) != null) {
      return;
    }
    queueTopicSync(topic, announceHeads);
  };

  const queueTopicSync = (topic: string, announceHeads = false) => {
    // Noted before the check below: a sync an app's subscription queued for
    // the same topic then publishes the heads for the peer relay as well.
    if (announceHeads) announceAfterSync.add(topic);
    if (queuedOrbitdbSyncTopics.has(topic)) return;
    // OrbitDB replicates a database the relay holds open by itself, and the
    // database service pins its media from `update` events. A sync per
    // message only took a slot from databases the relay has not seen yet.
    if (databaseService.isHeldOpen(topic)) return;

    const backoff = syncRetryBackoff.get(topic);
    if (backoff !== undefined && Date.now() < backoff.notBefore) {
      // No sync now, so nothing to publish after it.
      announceAfterSync.delete(topic);
      return;
    }

    queuedOrbitdbSyncTopics.add(topic);
    syncQueue
      .add(async () => {
        activeSyncStartedAt.set(topic, Date.now());
        try {
          // Whoever announced it may have left while the sync waited its turn.
          const outcome = nobodyHasIt(topic)
            ? "passed-over"
            : await runTopicSyncWithTimeout(topic);
          if (outcome === "passed-over" || outcome === "abandoned") {
            // Neither a success nor a setback: no cooldown, so the next
            // message or subscription syncs it at once.
            forgetFailedSync(topic);
            if (outcome === "passed-over") {
              syncLog(
                "Passing over a database nobody connected has any more:",
                topic,
              );
            }
          } else if (outcome === "completed") {
            syncRetryBackoff.delete(topic);
            forgetFailedSync(topic);
          } else if (outcome === "failed") {
            // No cooldown, as before: a message or subscription syncs it at
            // once. Run again later while an app is subscribed.
            syncRetryBackoff.delete(topic);
            void retryFailedSync(topic).catch(() => {});
          } else {
            forgetFailedSync(topic);
            noteSyncSetback(topic);
          }
          if (
            heldOpen != null &&
            heldOpen.max > 0 &&
            databaseService.pinnedOpenDatabases.size > heldOpen.max
          ) {
            sweepHeldOpenSoon();
          }
        } finally {
          activeSyncStartedAt.delete(topic);
          queuedOrbitdbSyncTopics.delete(topic);
          // Asked for while the sync was already past its own announce.
          if (announceAfterSync.delete(topic) && !isShuttingDown) {
            void databaseService.announceHeads(topic).catch(() => {});
          }
          leaveTopicIfUnused(topic);
        }
      })
      .catch((error: any) => {
        forgetFailedSync(topic);
        noteSyncSetback(topic);
        syncLog(
          "Queued OrbitDB topic sync failed:",
          topic,
          error?.message || String(error),
        );
      });
  };

  /**
   * A database a peer relay is subscribed to. This relay does not take a
   * database because another relay has it:
   *   - held open here: OrbitDB exchanges by itself, nothing to do;
   *   - held on disk, not open (after a restart): opened and its heads
   *     published, so the peer gets it;
   *   - not held: left alone. No manifest is fetched and no sync is queued.
   * It is fetched from the peer relay once an app that reaches this relay
   * subscribes to it, by the ordinary path below.
   */
  const servePeerRelayTopic = (topic: string) => {
    if (databaseService.isHeldOpen(topic)) return;
    // A peer relay that sends its subscriptions again does not queue the
    // same read again.
    if (peerRelayTopicsPending.has(topic)) return;
    peerRelayTopicsPending.add(topic);
    void peerRelayTopicQueue
      .add(async () => {
        try {
          if (isShuttingDown || databaseService.isHeldOpen(topic)) return;
          if (await databaseService.holdsOnDisk(topic)) {
            scheduleOrbitdbTopicSync(topic, true);
          }
        } finally {
          peerRelayTopicsPending.delete(topic);
        }
      })
      .catch(() => {});
  };

  const pubsubMessageHandler = (event: any) => {
    if (isShuttingDown) return;
    const msg = event.detail;
    // Only the address of a database is a topic the relay acts on: nothing is
    // logged, remembered, fetched or queued for any other string.
    if (!isDatabaseAddress(msg?.topic)) return;
    const dbName = databaseService.getCachedDbName(msg.topic);
    syncLog(
      "Received pubsub message:",
      inspect(dbName ? { topic: msg.topic, dbName } : { topic: msg.topic }, {
        depth: null,
        colors: false,
        compact: false,
      }),
    );
    // Kept for a close that would otherwise drop it with Sync's queue.
    if (heldOpen != null) databaseService.noteTopicMessage(msg.topic, msg.data);
    if (peerRelays?.isKnownPeerRelay(msg.from) === true) {
      servePeerRelayTopic(msg.topic);
      return;
    }
    fetchManifestChainOnFirstSight(msg.topic);
    scheduleOrbitdbTopicSync(msg.topic);
  };

  const handleSubscriptions = (
    peerId: unknown,
    subscriptions: any[],
    fromPeerRelay: boolean,
  ) => {
    if (isShuttingDown) return;
    for (const subscription of subscriptions) {
      if (subscription.subscribe !== false && peerId != null) {
        databaseService.rememberDatabasePeer(subscription.topic, peerId);
        // A peer that subscribes is dialled for its heads by OrbitDB: the
        // database is in use, whoever the peer is.
        if (heldOpen != null) databaseService.touchHeldOpen(subscription.topic);
      }
      if (fromPeerRelay) {
        if (subscription.subscribe !== false) {
          servePeerRelayTopic(subscription.topic);
        }
        continue;
      }
      fetchManifestChainOnFirstSight(subscription.topic);
      scheduleOrbitdbTopicSync(subscription.topic);
    }
  };

  /**
   * Whether somebody connected is known to follow a database: a connected
   * peer that is not another relay is subscribed to its topic. gossipsub keeps the
   * subscribers of every topic, of the ones this relay has left as well, and
   * drops a peer from them when it disconnects.
   *
   * Another relay's subscription does not count: two connected relays that
   * hold the same database open would keep each other from ever closing it. A
   * peer not yet known to be a relay counts as an app until it is.
   *
   * A pubsub that cannot name a topic's subscribers follows everything, so
   * nothing is closed.
   */
  const hasKnownFollower = (topic: string): boolean => {
    if (typeof pubsub?.getSubscribers !== "function") return true;
    for (const peer of pubsub.getSubscribers(topic) ?? []) {
      if (peerRelays?.isKnownPeerRelay(peer) === true) continue;
      return true;
    }
    return false;
  };

  /**
   * Connected peers, not known relays, whose subscriptions gossipsub refused
   * to read (`src/services/unreadable-subscriptions.ts`). What they follow is
   * not known, so while one is connected every database counts as followed
   * and nothing is closed: "not known" must never read as "not followed". Nor
   * is a sync given up then ({@link nobodyHasIt}), whether or not databases
   * are closed, so they are tracked in either case.
   */
  const unreadable = trackUnreadableSubscriptions(pubsub);
  const peersWithUnknownFollows = (): number =>
    unreadable
      .peers()
      .filter((peer) => peerRelays?.isKnownPeerRelay(peer) !== true).length;
  let lastUnknownFollowsLogAt = 0;

  /**
   * Whether a database may count as not followed, for a close. Followed when
   * a known follower is subscribed ({@link hasKnownFollower}), and also while
   * a peer whose subscriptions could not be read is connected.
   */
  const isFollowed = (topic: string): boolean => {
    if (hasKnownFollower(topic)) return true;
    return peersWithUnknownFollows() > 0;
  };
  databaseService.peersWithUnreadableSubscriptions =
    heldOpen != null ? peersWithUnknownFollows : null;

  let sweepInFlight: Promise<void> | null = null;
  let sweepTimer: ReturnType<typeof setInterval> | undefined;
  let sweepSoon: ReturnType<typeof setTimeout> | undefined;

  const sweepHeldOpen = async (): Promise<void> => {
    if (heldOpen == null || isShuttingDown) return;
    // One look at a time; a second caller gets the one that is running.
    sweepInFlight ??= lookAtHeldOpen(heldOpen).finally(() => {
      sweepInFlight = null;
    });
    await sweepInFlight;
  };

  /**
   * When a closed database that is followed may be queued again for its
   * reopen, after one that did not open it: doubling from a second to five
   * minutes. Cleared once it is held open again.
   */
  const reopenBackoff = new Map<string, { nextAt: number; delayMs: number }>();
  const REOPEN_BACKOFF_MIN_MS = 1000;
  const REOPEN_BACKOFF_MAX_MS = 300_000;

  const lookAtHeldOpen = async (heldOpen: HeldOpenLimits): Promise<void> => {
    try {
      databaseService.forgetOldTopicMessages();
      const unknown = peersWithUnknownFollows();
      if (unknown > 0 && Date.now() - lastUnknownFollowsLogAt >= 60_000) {
        lastUnknownFollowsLogAt = Date.now();
        syncLog(
          "Closing no database: connected peers sent subscriptions this relay could not read, so what they follow is not known:",
          inspect(
            { peers: unknown, refusedSince: unreadable.refused },
            { depth: null, colors: false, compact: false },
          ),
        );
      }
      const choices = chooseDatabasesToClose(
        databaseService.heldOpenCandidates(isFollowed),
        { now: Date.now(), quietMs: heldOpen.quietMs, max: heldOpen.max },
      );
      for (const { address, reason } of choices) {
        if (isShuttingDown) return;
        // An earlier close may have taken an access-controller database with
        // it, so the count is read again for each.
        if (
          reason === "cap" &&
          databaseService.pinnedOpenDatabases.size <= heldOpen.max
        ) {
          continue;
        }
        await databaseService.closeUnfollowedDatabase(
          address,
          reason,
          isFollowed,
        );
      }
      // A closed database that is followed is opened by the sync its
      // follower's subscription queued. This catches one whose sync did not
      // run: the topic was in its cooldown, or the subscription was missed.
      //
      // Only a follower the relay knows of counts here: a peer whose
      // subscriptions could not be read keeps databases open, but does not
      // make the relay open every closed one.
      const now = Date.now();
      for (const address of reopenBackoff.keys()) {
        if (!databaseService.wasClosedUnfollowed(address)) {
          reopenBackoff.delete(address);
        }
      }
      for (const address of databaseService.closedUnfollowedAddresses()) {
        if (isShuttingDown) return;
        if (!hasKnownFollower(address)) continue;
        const backoff = reopenBackoff.get(address);
        if (backoff != null && now < backoff.nextAt) continue;
        if (queuedOrbitdbSyncTopics.has(address)) continue;
        const delayMs =
          backoff == null
            ? REOPEN_BACKOFF_MIN_MS
            : Math.min(REOPEN_BACKOFF_MAX_MS, backoff.delayMs * 2);
        // Noted before the sync runs; a sync that opens it clears it at the
        // next look.
        reopenBackoff.set(address, { nextAt: now + delayMs, delayMs });
        scheduleOrbitdbTopicSync(address);
      }
    } catch (error: any) {
      syncLog(
        "Looking for held-open databases to close failed:",
        error?.message || String(error),
      );
    }
  };

  /** Look soon, not at the next tick of the timer: the cap was passed. */
  const sweepHeldOpenSoon = () => {
    if (heldOpen == null || sweepSoon !== undefined || isShuttingDown) return;
    sweepSoon = setTimeout(() => {
      sweepSoon = undefined;
      void sweepHeldOpen();
    }, 1000);
    sweepSoon.unref?.();
  };

  if (heldOpen != null) {
    sweepTimer = setInterval(() => void sweepHeldOpen(), heldOpenSweepMs(heldOpen));
    sweepTimer.unref?.();
    syncLog(
      "Closing held-open databases nobody connected follows:",
      inspect(
        {
          quietMs: heldOpen.quietMs || "off",
          max: heldOpen.max || "off",
          sweepMs: heldOpenSweepMs(heldOpen),
        },
        { depth: null, colors: false, compact: false },
      ),
    );
  }

  const subscriptionChangeHandler = (event: any) => {
    if (isShuttingDown) return;
    // Only the address of a database is a topic the relay acts on.
    const subscriptions = (event.detail?.subscriptions ?? []).filter(
      (subscription: any) => isDatabaseAddress(subscription?.topic),
    );
    if (subscriptions.length === 0) return;
    const peerId = event.detail?.peerId;
    // A peer's subscriptions can arrive before its identify has completed, so
    // the answer may have to be waited for. Without a peer relay service the
    // handler stays synchronous.
    const verdict = peerRelays?.isPeerRelay(peerId) ?? false;
    if (typeof verdict === "boolean") {
      handleSubscriptions(peerId, subscriptions, verdict);
      return;
    }
    verdict.then(
      (fromPeerRelay) => handleSubscriptions(peerId, subscriptions, fromPeerRelay),
      () => handleSubscriptions(peerId, subscriptions, false),
    );
  };

  /**
   * Queue depth, exposed on `/pinning/stats`. A jammed queue used to be
   * indistinguishable from an idle one from outside the process: `connections`
   * looked healthy and `syncOperations` simply stopped moving, because the
   * counter is incremented inside the sync that never started.
   */
  const getQueueStats = (): OrbitdbSyncQueueStats => {
    const now = Date.now();
    let cooldownTopics = 0;
    for (const backoff of syncRetryBackoff.values()) {
      if (now < backoff.notBefore) cooldownTopics++;
    }
    let retryingTopics = 0;
    for (const retry of failedSyncRetries.values()) {
      if (retry.timer !== undefined) retryingTopics++;
    }
    const activeTopics = Array.from(activeSyncStartedAt.entries())
      .map(([topic, startedAt]) => ({ topic, runningMs: now - startedAt }))
      .sort((a, b) => b.runningMs - a.runningMs);
    return {
      waiting: syncQueue.size,
      active: syncQueue.pending,
      activeTopics,
      queuedTopics: queuedOrbitdbSyncTopics.size,
      cooldownTopics,
      retryingTopics,
      timedOutSyncs,
      detached:
        handedBackByTopic.size +
        [...timedOutAtWork.values()].reduce((sum, count) => sum + count, 0),
      handedBackSyncs,
      awaitedTopics: subscribedOrbitdbTopics.size,
    };
  };

  pubsub.addEventListener("message", pubsubMessageHandler);
  pubsub.addEventListener("subscription-change", subscriptionChangeHandler);

  return {
    getQueueStats,
    sweepHeldOpen,
    leaveUnusedTopics,
    cleanup: async () => {
      isShuttingDown = true;
      for (const topic of [...failedSyncRetries.keys()]) forgetFailedSync(topic);
      clearInterval(leaveTimer);
      handedBackByTopic.clear();
      timedOutAtWork.clear();
      if (sweepTimer !== undefined) clearInterval(sweepTimer);
      if (sweepSoon !== undefined) clearTimeout(sweepSoon);
      pubsub.removeEventListener("message", pubsubMessageHandler);
      pubsub.removeEventListener(
        "subscription-change",
        subscriptionChangeHandler,
      );
      syncQueue.pause();
      syncQueue.clear();
      fastLaneQueue.pause();
      fastLaneQueue.clear();
      peerRelayTopicQueue.pause();
      peerRelayTopicQueue.clear();
      peerRelayTopicsPending.clear();
      announceAfterSync.clear();
      fastLaneAbort.abort();
      // Cleared tasks never reach their `finally`, so drop their markers here.
      queuedOrbitdbSyncTopics.clear();
      activeSyncStartedAt.clear();
      reopenQueue.clear();
      await Promise.all([
        syncQueue.onIdle(),
        fastLaneQueue.onIdle(),
        reopenQueue.onIdle(),
        // A close that has begun is finished before OrbitDB is stopped.
        sweepInFlight,
      ]);
    },
  };
}

/** @internal Exported for tests. */
export function installOnDemandOrbitdbHeadsSupport(
  registrar: any,
  databaseService: DatabaseService,
): () => void {
  const originalGetProtocols = registrar.getProtocols?.bind(registrar);
  const originalGetHandler = registrar.getHandler?.bind(registrar);

  if (
    typeof originalGetProtocols !== "function" ||
    typeof originalGetHandler !== "function"
  ) {
    return () => {};
  }

  registrar.getProtocols = () => {
    return Array.from(
      new Set<string>([
        ...originalGetProtocols(),
        ...databaseService.getKnownHeadsProtocols(),
      ]),
    ).sort();
  };

  registrar.getHandler = (protocol: string): StreamHandlerRecordLike => {
    try {
      return originalGetHandler(protocol);
    } catch (error: any) {
      if (!databaseService.isKnownHeadsProtocol(protocol)) {
        throw error;
      }

      syncLog(
        "Providing on-demand handler for known OrbitDB heads protocol:",
        inspect({ protocol }, { depth: null, colors: false, compact: false }),
      );

      return {
        options: withOrbitdbHeadsStreamLimits(protocol, {
          runOnLimitedConnection: true,
        }),
        // libp2p 3 passes `(stream, connection)`; libp2p 2 passed one object
        // holding both, which is the shape this took until #59. OrbitDB's own
        // handler reads `connection.remotePeer` before anything else, so a
        // dropped connection made every on-demand exchange throw, and libp2p
        // reset the stream under the caller.
        handler: async (stream: any, connection: any) => {
          await databaseService.handleOnDemandHeadsProtocol(
            protocol,
            { stream, connection },
            originalGetHandler,
          );
        },
      };
    }
  };

  return () => {
    registrar.getProtocols = originalGetProtocols;
    registrar.getHandler = originalGetHandler;
  };
}

class OrbitdbReplicationService implements OrbitdbReplicationServiceApi {
  readonly [serviceDependencies]: string[] = ["@libp2p/pubsub"];
  readonly [Symbol.toStringTag] = "@le-space/orbitdb-replication-service";

  private readonly components: any;
  private readonly init: OrbitdbReplicationServiceInit;
  private libp2p: Libp2pFacade | null;
  private ipfsInstance: any | null;
  private databaseService: DatabaseService | null;
  private inventory: StorageInventory | null;
  private storageUsage: StorageUsageTracker | null;
  private storageAdmission: StorageAdmission | null = null;
  private operatorJobs: OperatorJobs | null = null;
  private cleanupSyncHandlers: (() => Promise<void>) | null;
  private syncQueueStats: (() => OrbitdbSyncQueueStats) | null;
  private sweepHeldOpen: (() => Promise<void>) | null;
  private cleanupRegistrarHooks: (() => void) | null;
  private started: boolean;

  constructor(components: any, init: OrbitdbReplicationServiceInit) {
    this.components = components;
    this.init = init;
    this.libp2p = null;
    this.ipfsInstance = null;
    this.databaseService = null;
    this.inventory = null;
    this.storageUsage = null;
    this.cleanupSyncHandlers = null;
    this.syncQueueStats = null;
    this.sweepHeldOpen = null;
    this.cleanupRegistrarHooks = null;
    this.started = false;
  }

  async start(): Promise<void> {}

  async afterStart(): Promise<void> {
    if (this.started) return;

    const libp2p = createLibp2pServiceFacade(this.components);
    const orbitdbLibp2p = withSubscriberExchange(libp2p);
    // The storage limit (S5) sits under Helia: while it is frozen no new block
    // reaches the disk, whichever way it came. The database service refuses
    // new databases, entries and media before that, with a clear reason.
    const admissionOption = this.init.storageAdmission;
    const storageAdmission =
      admissionOption !== false && this.init.storageDirectory
        ? new StorageAdmission({
            path: this.init.storageDirectory,
            limits: { ...storageAdmissionLimitsFromEnv(), ...definedOnly(admissionOption?.limits ?? {}) },
            measure: admissionOption?.measure,
          })
        : null;
    const heliaBlockstore =
      storageAdmission?.enabled === true
        ? gateBlockstore(
            this.init.blockstore as any,
            () => storageAdmission.isFrozen(),
            () => storageAdmission.noteRefused("block"),
          )
        : this.init.blockstore;
    const ipfs = await createHeliaWithLibp2p(orbitdbLibp2p.libp2p, {
      datastore: this.init.datastore,
      blockstore: heliaBlockstore,
    }).start();
    const databaseService = new DatabaseService();
    databaseService.onDatabaseOpened = (dbAddress) => {
      const subscribers = orbitdbLibp2p.exchangeWithSubscribers(dbAddress);
      if (subscribers > 0) {
        syncLog(
          "Exchanging heads with the peers subscribed before the database was opened:",
          inspect({ dbAddress, subscribers }, { depth: null, colors: false, compact: false }),
        );
      }
    };

    // The restart-proof record of what this relay holds. Loaded before the
    // replication handlers are wired, so the first sync after a restart
    // already lands on a populated inventory rather than re-dating records
    // the relay has held for weeks.
    const inventory = new StorageInventory({ datastore: this.init.datastore });
    try {
      await inventory.load();
    } catch (error) {
      // Bookkeeping must not stop the relay from starting.
      syncLog(
        "Storage inventory unavailable, continuing without it: %s",
        error instanceof Error ? error.message : String(error),
      );
    }
    databaseService.inventory = inventory;
    databaseService.localBlockstore = this.init.blockstore as any;

    // The disk figures of S3. Measured on an interval and only read from cache
    // by `/pinning/stats` and `/metrics`, so neither route can be used to make
    // the relay walk its own blockstore.
    const storageUsage = this.init.storageDirectory
      ? new StorageUsageTracker({
          directories: storageDirectoriesFor(this.init.storageDirectory),
          readPinCounts: () => databaseService.pinCounts(),
          countHeliaPins: () => databaseService.countHeliaPins(),
        })
      : null;
    databaseService.storageUsage = storageUsage;
    databaseService.storageAdmission = storageAdmission?.enabled ? storageAdmission : null;
    // Measured once before anything is taken in, so a relay that starts on a
    // full disk is frozen from its first sync on.
    await storageAdmission?.start();
    setStorageAdmissionProvider(
      storageAdmission?.enabled ? () => storageAdmission.state() : null,
    );

    // Operator removal and GC (S7). The removed databases are loaded before
    // the replication handlers are wired, so none of them is synced again.
    const operatorJobs = new OperatorJobs({
      datastore: this.init.datastore as any,
      databaseService,
      orbitdbDirectory: this.init.orbitdbDirectory,
    });
    await operatorJobs.load();

    try {
      await databaseService.initialize(ipfs as any, this.init.orbitdbDirectory, this.init.accessControllers);
      const cleanupRegistrarHooks = installOnDemandOrbitdbHeadsSupport(
        this.components.registrar,
        databaseService,
      );
      const replicationHandlers = setupOrbitdbReplicationHandlers(
        libp2p,
        databaseService,
        {
          peerRelays: this.findPeerRelayService(),
          orbitdbSubscribed: orbitdbLibp2p.subscribedByOrbitdb,
          heldOpen: {
            ...heldOpenLimitsFromEnv(),
            ...checkHeldOpenOption(definedOnly(this.init.heldOpen)),
          },
        },
      );
      setHeldOpenProvider(() => databaseService.pinnedOpenDatabases.size);

      // After `initialize`, so the first measurement sees OrbitDB's directory
      // and a live Helia pin set rather than an empty one.
      storageUsage?.start();
      // The usage snapshot carries no inventory summary of its own; without
      // this merge relay_storage_inventory_total never had a value in
      // production (0.11.4, 0.11.5), while the unit test, which hands the
      // gauges a hand-built snapshot, passed.
      setStorageMetricsProvider(
        storageUsage
          ? () => {
              const snapshot = storageUsage.snapshot();
              return snapshot ? { ...snapshot, inventory: inventory?.summary() ?? null } : null;
            }
          : null,
      );

      this.libp2p = libp2p;
      this.ipfsInstance = ipfs;
      this.databaseService = databaseService;
      this.inventory = inventory;
      this.storageUsage = storageUsage;
      this.storageAdmission = storageAdmission;
      this.operatorJobs = operatorJobs;
      this.cleanupSyncHandlers = replicationHandlers.cleanup;
      this.syncQueueStats = replicationHandlers.getQueueStats;
      this.sweepHeldOpen = replicationHandlers.sweepHeldOpen;
      this.cleanupRegistrarHooks = cleanupRegistrarHooks;
      this.started = true;
    } catch (error) {
      storageAdmission?.stop();
      setStorageAdmissionProvider(null);
      try {
        this.cleanupRegistrarHooks?.();
      } catch {
        // ignore cleanup failures
      }
      this.cleanupRegistrarHooks = null;
      databaseService.beginShutdown();
      try {
        await databaseService.stop();
      } catch {
        // ignore cleanup failures
      }
      try {
        await ipfs.stop();
      } catch {
        // ignore cleanup failures
      }
      throw error;
    }
  }

  async beforeStop(): Promise<void> {
    if (!this.started && this.databaseService == null && this.ipfs == null)
      return;

    const cleanupSyncHandlers = this.cleanupSyncHandlers;
    const cleanupRegistrarHooks = this.cleanupRegistrarHooks;
    const databaseService = this.databaseService;
    const ipfs = this.ipfsInstance;
    const inventory = this.inventory;
    const storageUsage = this.storageUsage;
    const storageAdmission = this.storageAdmission;
    const operatorJobs = this.operatorJobs;

    this.started = false;
    this.storageAdmission = null;
    this.operatorJobs = null;
    this.cleanupSyncHandlers = null;
    this.syncQueueStats = null;
    this.sweepHeldOpen = null;
    this.cleanupRegistrarHooks = null;
    this.databaseService = null;
    this.inventory = null;
    this.storageUsage = null;
    this.ipfsInstance = null;
    this.libp2p = null;

    databaseService?.beginShutdown();
    storageAdmission?.stop();
    setStorageAdmissionProvider(null);

    // A running job finishes its current step; queued ones are dropped (their
    // audit records say "queued").
    try {
      await operatorJobs?.stop();
    } catch {
      // ignore cleanup failures
    }

    try {
      await cleanupSyncHandlers?.();
    } catch {
      // ignore cleanup failures
    }

    try {
      cleanupRegistrarHooks?.();
    } catch {
      // ignore cleanup failures
    }

    try {
      await databaseService?.stop();
    } catch {
      // ignore cleanup failures
    }

    // Before the relay closes the datastore and blockstore underneath it: a
    // directory walk still running would otherwise lstat files LevelDB is
    // removing as it closes.
    setStorageMetricsProvider(null);
    setHeldOpenProvider(null);
    try {
      await storageUsage?.stop();
    } catch {
      // ignore cleanup failures
    }

    // After the service stopped writing to it, and before the relay closes the
    // datastore underneath it.
    try {
      await inventory?.stop();
    } catch {
      // ignore cleanup failures
    }

    try {
      await ipfs?.stop();
    } catch {
      // ignore cleanup failures
    }
  }

  async stop(): Promise<void> {}

  get ipfs(): any | null {
    return this.ipfsInstance;
  }

  get orbitdb(): any | null {
    return this.databaseService?.orbitdb ?? null;
  }

  createPinningHttpHandlers(): PinningHttpHandlers {
    const handlers = this.requireDatabaseService().createPinningHttpHandlers();
    // Read the queue stats per call, not once here: the handler set is built
    // as the relay wires up its HTTP server, and stays in use across restarts
    // of the replication service underneath it.
    return {
      ...handlers,
      operatorJobs: () => this.operatorJobs,
      getStats: () => {
        const syncQueue = this.syncQueueStats?.();
        const stats = handlers.getStats();
        return syncQueue == null ? stats : { ...stats, syncQueue };
      },
    };
  }

  async syncAllOrbitDBRecords(dbAddress: string): Promise<void> {
    await this.requireDatabaseService().syncAllOrbitDBRecords(dbAddress);
  }

  /**
   * Look at the held-open databases now instead of at the next tick of the
   * timer. Does nothing when neither limit is set.
   */
  async sweepHeldOpenDatabases(): Promise<void> {
    await this.sweepHeldOpen?.();
  }

  /** The node's peer relay service, if it has one. */
  private findPeerRelayService(): PeerRelayClassifier | null {
    try {
      const service = this.components[
        this.init.peerRelayServiceName ?? "peerRelays"
      ];
      return typeof service?.isPeerRelay === "function" &&
        typeof service?.isKnownPeerRelay === "function"
        ? service
        : null;
    } catch {
      // libp2p's components throw for a service that is not there.
      return null;
    }
  }

  private requireDatabaseService(): DatabaseService {
    if (this.databaseService == null) {
      throw new Error("OrbitDB replication service is not started");
    }
    return this.databaseService;
  }
}

export function orbitdbReplicationService(init: OrbitdbReplicationServiceInit) {
  return (components: any): OrbitdbReplicationServiceApi => {
    return new OrbitdbReplicationService(components, init);
  };
}

export type { PinningHttpHandlers };
