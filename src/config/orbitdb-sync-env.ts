/**
 * Bounds on pubsub-driven OrbitDB topic syncs.
 *
 * The relay reacts to gossipsub `subscription-change` / `message` events by
 * queueing a sync for the announced topic. That queue has a small fixed
 * concurrency, and the work it runs — `loadManifest` and friends — has no abort
 * path of its own, so a database that never finishes syncing used to hold its
 * slot forever. Two of those disabled p2p discovery for the whole relay while
 * HTTP `POST /pinning/sync` kept answering, because that path bypasses the
 * queue. These knobs are what stops a stuck database from becoming a stuck node.
 */

/** How long a queued topic sync may hold its slot before we stop waiting. */
export const DEFAULT_ORBITDB_TOPIC_SYNC_TIMEOUT_MS = 120000

/**
 * How long a topic is held out of the queue after a sync timed out (or its
 * queued task threw). Without it, a permanently broken database would be
 * re-queued the instant its slot is released and would still monopolise the
 * queue — the same jam, only with a timer in it. A sync that finished and
 * failed gets no cooldown; it is run again while an app is subscribed
 * (`DEFAULT_ORBITDB_TOPIC_SYNC_RETRY_MS` below).
 */
export const DEFAULT_ORBITDB_TOPIC_SYNC_COOLDOWN_MS = 60000

/** Ceiling for the doubling cooldown, so a hopeless topic is still retried now and then. */
export const DEFAULT_ORBITDB_TOPIC_SYNC_MAX_COOLDOWN_MS = 15 * 60 * 1000

/**
 * How soon a sync that failed is run again while an app is still subscribed
 * to its topic. The wait doubles with each attempt, up to the cooldown above.
 *
 * Without it a failed sync waited for the next message or subscription on the
 * topic, and an app that had written everything before the relay looked sent
 * neither: pad's private projects stayed off the relay although the browser
 * stayed connected and subscribed for minutes.
 */
export const DEFAULT_ORBITDB_TOPIC_SYNC_RETRY_MS = 5000

/** How many times a failed sync is run again before it waits for the topic again. */
export const DEFAULT_ORBITDB_TOPIC_SYNC_RETRIES = 5

/**
 * How many syncs may run on at once after giving their slot back. A sync
 * cannot be stopped, so a slot given back is one more sync at work: without a
 * bound, whoever subscribes, waits for the sync to begin and leaves could
 * start as many as it likes, where two slots were the limit.
 */
export const DEFAULT_ORBITDB_TOPIC_SYNC_HANDED_BACK_MAX = 8

/**
 * How often the relay looks at the topics it subscribed to ahead of a sync,
 * to leave the ones nobody is on any more. gossipsub tells of no topic when a
 * peer disconnects, so they are looked at on a timer.
 */
export const DEFAULT_ORBITDB_TOPIC_LEAVE_MS = 30000

/**
 * How long `pubsub.subscribe()` may take before a queued topic sync gives up on
 * it. Belt and braces: gossipsub subscribes synchronously, so this never fires
 * in practice, but `pubsub` is untyped at the call site. The hang this was
 * originally meant to catch turned out to be the manifest fetch alongside it.
 */
export const DEFAULT_ORBITDB_SUBSCRIBE_TIMEOUT_MS = 15000

function envInt(name: string, defaultVal: number): number {
  const raw = process.env[name]
  if (raw === undefined || raw === '') return defaultVal
  const n = Number(raw)
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : defaultVal
}

export function getOrbitdbTopicSyncTimeoutMs(): number {
  return envInt('RELAY_ORBITDB_SYNC_TIMEOUT_MS', DEFAULT_ORBITDB_TOPIC_SYNC_TIMEOUT_MS)
}

export function getOrbitdbTopicSyncCooldownMs(): number {
  return envInt('RELAY_ORBITDB_SYNC_COOLDOWN_MS', DEFAULT_ORBITDB_TOPIC_SYNC_COOLDOWN_MS)
}

export function getOrbitdbTopicSyncMaxCooldownMs(): number {
  return envInt('RELAY_ORBITDB_SYNC_MAX_COOLDOWN_MS', DEFAULT_ORBITDB_TOPIC_SYNC_MAX_COOLDOWN_MS)
}

export function getOrbitdbTopicSyncRetryMs(): number {
  return envInt('RELAY_ORBITDB_SYNC_RETRY_MS', DEFAULT_ORBITDB_TOPIC_SYNC_RETRY_MS)
}

/** `0` switches the retries off. */
export function getOrbitdbTopicSyncRetries(): number {
  return envInt('RELAY_ORBITDB_SYNC_RETRIES', DEFAULT_ORBITDB_TOPIC_SYNC_RETRIES)
}

/**
 * How many syncs may run on at once after giving their slot back, because
 * nobody had the database any more. Above that a sync keeps its slot, as it
 * did before slots were given back. `0`: no slot is given back.
 */
export function getOrbitdbTopicSyncHandedBackMax(): number {
  return envInt('RELAY_ORBITDB_SYNC_HANDED_BACK_MAX', DEFAULT_ORBITDB_TOPIC_SYNC_HANDED_BACK_MAX)
}

/** How often the relay looks which topics it subscribed to for a sync it may leave. */
export function getOrbitdbTopicLeaveMs(): number {
  return Math.max(1, envInt('RELAY_ORBITDB_TOPIC_LEAVE_MS', DEFAULT_ORBITDB_TOPIC_LEAVE_MS))
}

export function getOrbitdbSubscribeTimeoutMs(): number {
  return envInt('RELAY_ORBITDB_SUBSCRIBE_TIMEOUT_MS', DEFAULT_ORBITDB_SUBSCRIBE_TIMEOUT_MS)
}

/**
 * The fast lane (#66): on first sight of a topic, fetch the blocks a peer needs
 * to `orbitdb.open()` it — the manifest and its access controller — outside
 * the sync queue. A guest opening somebody else's fresh list gives up after
 * OrbitDB's 30 s block timeout, and the queue alone held new lists ~52 s late.
 */

/** Chain fetches run at once. Each is a handful of bounded block fetches. */
export const DEFAULT_ORBITDB_FAST_LANE_CONCURRENCY = 8

/** How long one block of the chain may take before the fetch gives up. */
export const DEFAULT_ORBITDB_FAST_LANE_BLOCK_TIMEOUT_MS = 5000

/** How soon a topic whose chain could not be fetched may be tried again. */
export const DEFAULT_ORBITDB_FAST_LANE_RETRY_MS = 30000

export function getOrbitdbFastLaneConcurrency(): number {
  return Math.max(1, envInt('RELAY_ORBITDB_FAST_LANE_CONCURRENCY', DEFAULT_ORBITDB_FAST_LANE_CONCURRENCY))
}

export function getOrbitdbFastLaneBlockTimeoutMs(): number {
  return envInt('RELAY_ORBITDB_FAST_LANE_BLOCK_TIMEOUT_MS', DEFAULT_ORBITDB_FAST_LANE_BLOCK_TIMEOUT_MS)
}

export function getOrbitdbFastLaneRetryMs(): number {
  return envInt('RELAY_ORBITDB_FAST_LANE_RETRY_MS', DEFAULT_ORBITDB_FAST_LANE_RETRY_MS)
}
