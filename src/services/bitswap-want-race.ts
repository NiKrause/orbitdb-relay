/**
 * Bitswap's want for a block listens for the block only after the want was
 * sent, so a block that arrives in between is dropped.
 *
 * `WantList.addEntry` in `@helia/bitswap` (4.0.20, still so in 4.0.22) first
 * awaits `sendMessagesDebounced()`, which waits for the sends already in
 * flight, and only then waits for the `block` (or `presence`) event of the
 * CID. A peer that connects meanwhile is given the whole wantlist at once
 * (`peerConnected`). When its block comes back before the want listens, the
 * event fires with nobody listening, the entry is cancelled, and the want
 * waits until its signal ends it. For the relay that is a database open that
 * hangs until the sync timeout, holding one of the two slots of its sync
 * queue. With ten apps arriving at once it happened in about half the runs of
 * `bench/repro-concurrent-arrivals.mjs`.
 *
 * deContact fixes the same with a pnpm patch of `want-list.js`. A pnpm patch
 * does not reach an install of the relay from npm, so the relay replaces
 * `addEntry` on its own want list with the same steps in the order the patch
 * gives them: listen first, then send. `BitswapBlockBroker` is not exported;
 * the want list is reached through the broker bitswap hands to Helia
 * (`withRelayBitswap` in `orbitdb-replication-service.ts`).
 *
 * The replacement is made only when `addEntry` still sends before it listens,
 * as its source shows. A bitswap that fixed it upstream, or changed it, keeps
 * its own.
 *
 * The same replacement answers a want that comes in just after its block
 * arrived ({@link RECENT_BLOCK_MS}). The relay asks for one block from
 * several places at once: the fast lane, the sync and the on-demand heads
 * exchange all open the same access controller. Helia's `get` asks bitswap
 * only when the block is not in the local blockstore, so a `get` that looked
 * while the block was on its way reaches the want list after the block came
 * and before the `get` that received it has stored it. In bitswap that want
 * waits for a block that has come and gone: within the send debounce it rides
 * on the entry the arrival marked `cancel`, which `sendMessages` skips and
 * deletes, so it is never sent; after that it is sent, but the peer that sent
 * the block does not send it again within its `doNotResendBlockWindow`
 * (5 s), and nothing asks it later. Either way the want ends with its
 * signal: OrbitDB's 30 s, `LoadBlockFailedError`, a failed sync (pad CI run
 * 50658843047: the controller block the fast lane had held 103 ms after first
 * sight). So each block that answers a want is kept for a few seconds, and a
 * want for it in that time is answered with it.
 *
 * And a want the relay gives up on is cancelled at the peers it was sent to.
 * Bitswap never sends a cancel: `sendMessages` skips every entry marked
 * `cancel`, so the peer keeps the want. For a stock Helia peer that is fatal
 * to every later want of the block: a peer that answered "don't have" marks
 * the want `haveBlock: false` and looks in its blockstore again only when a
 * block is put there, and Helia's `put` (7.1.0) announces the block to
 * bitswap before it stores it, so that look misses too. A later want for the
 * same block finds the old one and is not looked at. The relay's next sync
 * asked the app for the block every time and never got it, although the app
 * had it (`mocha/failed-sync-retry.mjs`). A cancel deletes the want at the
 * peer, and the next want is looked at afresh. The cancel goes out only when
 * no other want of the relay waits for the block: bitswap shares one entry
 * among all of them, and the first that ends would otherwise cancel it for
 * the rest.
 */
import { base64 } from "multiformats/bases/base64";
import { equals as uint8ArrayEquals } from "uint8arrays/equals";
import { toString as uint8ArrayToString } from "uint8arrays/to-string";

/** `addEntry` of @helia/bitswap 4.0.6 to 4.0.22: the send, then the wait. */
const SENDS_BEFORE_IT_LISTENS =
  /await this\.sendMessagesDebounced\(\);\s*try\s*\{\s*if \(options\.wantType === WantType\.WantBlock\)\s*\{\s*const event = await raceEvent\(/;

/** `WantType` of bitswap's protobuf message, as protons names its values. */
const WANT_BLOCK = "WantBlock";
const WANT_HAVE = "WantHave";

type WantEvent = { detail: { cid: { multihash: { digest: Uint8Array } } } };

/**
 * How long a block that answered a want is kept for a want of it that comes
 * in late. Longer than the peer's `doNotResendBlockWindow` (5 s) and than
 * Helia's look in the local blockstore takes by far.
 */
export const RECENT_BLOCK_MS = 10_000;
/** At most this many such blocks are kept, and at most this many bytes. */
const RECENT_BLOCKS_MAX = 64;
const RECENT_BLOCKS_MAX_BYTES = 8 * 1024 * 1024;

/** A block that answered a want: as a `block` event's detail, and when it came. */
type RecentBlock = { detail: any; at: number; bytes: number };

/** Per want list, by bitswap's key of a CID (base64 of its multihash). */
const recentBlocksOf = new WeakMap<object, Map<string, RecentBlock>>();

const keyOf = (cid: any): string =>
  uint8ArrayToString(cid.multihash.bytes, "base64");

/** Drop what is older than {@link RECENT_BLOCK_MS}, then the oldest above the bounds. */
function prune(recent: Map<string, RecentBlock>, now: number): void {
  let bytes = 0;
  for (const [key, entry] of recent) {
    if (now - entry.at > RECENT_BLOCK_MS) recent.delete(key);
    else bytes += entry.bytes;
  }
  // A Map iterates in insertion order: the oldest first.
  for (const [key, entry] of recent) {
    if (recent.size <= RECENT_BLOCKS_MAX && bytes <= RECENT_BLOCKS_MAX_BYTES) {
      break;
    }
    recent.delete(key);
    bytes -= entry.bytes;
  }
}

/**
 * Keep a block that answered a want of `wantList`, from the event that
 * answered it: a `block`, or a `presence` that carries the block. Called by
 * the waiting want as the event comes, before bitswap marks the entry
 * `cancel`. Only blocks a want was waiting for are kept, so a peer cannot put
 * a block in front of a want it has not seen.
 */
function keepAnsweringBlock(wantList: any, cidStr: string, detail: any): void {
  if (detail?.cid == null || !(detail.block instanceof Uint8Array)) return;
  let recent = recentBlocksOf.get(wantList);
  if (recent == null) {
    recent = new Map();
    recentBlocksOf.set(wantList, recent);
  }
  const now = Date.now();
  recent.delete(cidStr);
  recent.set(cidStr, {
    // `Bitswap.want` reads `connection.remotePeer`; a presence has no
    // connection, only its sender.
    detail: {
      sender: detail.sender,
      cid: detail.cid,
      block: detail.block,
      connection: detail.connection ?? { remotePeer: detail.sender },
    },
    at: now,
    bytes: detail.block.byteLength,
  });
  prune(recent, now);
}

/**
 * The answer to a want from a block that arrived within
 * {@link RECENT_BLOCK_MS}: the `block` event's detail for a want-block, the
 * `presence` bitswap dispatches with it for a want-have. Undefined when there
 * is none.
 */
function recentAnswer(wantList: any, cidStr: string, wantType: string): unknown {
  const recent = recentBlocksOf.get(wantList);
  if (recent == null) return undefined;
  prune(recent, Date.now());
  const entry = recent.get(cidStr);
  if (entry == null) return undefined;
  const { detail } = entry;
  return wantType === WANT_HAVE
    ? { sender: detail.sender, cid: detail.cid, has: true, block: detail.block }
    : detail;
}

/** How many wants of each entry are waiting, per entry of a want list. */
const waitersOf = new WeakMap<object, number>();

/**
 * Tell each peer that `entry` was sent to that the want is withdrawn, as
 * bitswap's `sendMessages` means to and does not (see the header). The
 * message is built as bitswap's `QueuedBitswapMessage`, keyed alike, so the
 * network can merge it with one already queued for the peer.
 */
function cancelAtPeers(wantList: any, entry: any, cidStr: string): void {
  for (const [peerId, sentWants] of wantList.peers?.entries?.() ?? []) {
    if (!sentWants.has(cidStr)) continue;
    const message = {
      full: false,
      pendingBytes: 0,
      wantlist: new Map([
        [
          base64.encode(entry.cid.multihash.bytes),
          {
            cid: entry.cid.bytes,
            priority: entry.priority,
            wantType: entry.wantType,
            cancel: true,
            sendDontHave: entry.sendDontHave,
          },
        ],
      ]),
      blocks: new Map(),
      blockPresences: new Map(),
    };
    void Promise.resolve()
      .then(() => wantList.network.sendMessage(peerId, message))
      .catch((error: unknown) => {
        wantList.log?.("could not cancel the want for %c at %p - %e", entry.cid, peerId, error);
      });
  }
}

/**
 * The first `type` event whose CID has `digest`, as `race-event` waits for it
 * in bitswap: rejected with an `AbortError` named "Want was aborted" when
 * `signal` ends first.
 */
function nextEvent(
  target: EventTarget,
  type: string,
  digest: Uint8Array,
  signal: AbortSignal | undefined,
  onMatch?: (detail: any) => void,
): { promise: Promise<WantEvent>; stop: () => void } {
  let stop = () => {};
  const promise = new Promise<WantEvent>((resolve, reject) => {
    const aborted = () => {
      const error = new Error("Want was aborted");
      error.name = "AbortError";
      return error;
    };
    if (signal?.aborted === true) {
      reject(aborted());
      return;
    }
    const onEvent = (event: Event) => {
      const detail = (event as unknown as WantEvent).detail;
      if (!uint8ArrayEquals(digest, detail.cid.multihash.digest)) return;
      stop();
      try {
        onMatch?.(detail);
      } catch {
        // Keeping the block is a courtesy to later wants; this one has it.
      }
      resolve(event as unknown as WantEvent);
    };
    const onAbort = () => {
      stop();
      reject(aborted());
    };
    stop = () => {
      target.removeEventListener(type, onEvent);
      signal?.removeEventListener("abort", onAbort);
    };
    target.addEventListener(type, onEvent);
    signal?.addEventListener("abort", onAbort);
  });
  return { promise, stop: () => stop() };
}

/**
 * `WantList.addEntry` of @helia/bitswap 4.0.20, except that the want listens
 * before it is sent. Called with the want list as `this`.
 */
async function addEntryListeningFirst(
  this: any,
  cid: any,
  options: any,
): Promise<unknown> {
  const cidStr = keyOf(cid);
  // The block came a moment ago, for another want: the want list will not
  // see it again (see the header).
  if (options?.signal?.aborted !== true) {
    const answer = recentAnswer(this, cidStr, options?.wantType ?? WANT_BLOCK);
    if (answer !== undefined) return answer;
  }
  let entry = this.wants.get(cidStr);
  if (entry == null) {
    entry = {
      cid,
      priority: options.priority ?? 1,
      wantType: options.wantType ?? WANT_BLOCK,
      cancel: false,
      sendDontHave: true,
      onProgress: [],
    };
    this.wants.set(cidStr, entry);
  } else if (entry.cancel === true && (waitersOf.get(entry) ?? 0) === 0) {
    // Cancelled a moment ago, and not deleted yet: the want would ride on an
    // entry that `sendMessages` skips and deletes. Want it again, from every
    // peer, as a new entry would.
    entry.cancel = false;
    for (const sentWants of this.peers?.values?.() ?? []) sentWants.delete(cidStr);
  }
  waitersOf.set(entry, (waitersOf.get(entry) ?? 0) + 1);
  if (options.onProgress != null) {
    entry.onProgress.push({
      onProgress: options.onProgress,
      signal: options.signal,
    });
  }
  // upgrade want-have to want-block if the new want is a WantBlock but the
  // previous want was a WantHave
  if (entry.wantType === WANT_HAVE && options.wantType === WANT_BLOCK) {
    entry.wantType = WANT_BLOCK;
  }
  const answer = nextEvent(
    this,
    options.wantType === WANT_BLOCK ? "block" : "presence",
    cid.multihash.digest,
    options?.signal,
    (detail) => keepAnsweringBlock(this, cidStr, detail),
  );
  // Settled before it is awaited when the signal ends during the send.
  answer.promise.catch(() => {});
  try {
    // broadcast changes
    await this.sendMessagesDebounced();
    const event = await answer.promise;
    return event.detail;
  } finally {
    answer.stop();
    const waiters = (waitersOf.get(entry) ?? 1) - 1;
    waitersOf.set(entry, waiters);
    // Another want still waits for the block: the entry stays wanted.
    if (options.signal?.aborted === true && waiters === 0) {
      this.log("want for %c was aborted, cancelling want", cid);
      if (entry.cancel !== true) cancelAtPeers(this, entry, cidStr);
      entry.cancel = true;
      // broadcast changes
      await this.sendMessagesDebounced();
    }
  }
}

/**
 * Make `wantList` listen for a block before it sends the want for it, answer
 * a want that comes in just after its block arrived with that block, and
 * cancel at the peers a want the relay gave up on.
 *
 * @param wantList - bitswap's `WantList`, as `broker.bitswap.wantList`.
 * @returns true when `addEntry` was replaced; false when this bitswap's
 * `addEntry` does not send before it listens, or `wantList` is not one.
 */
export function listenBeforeWantIsSent(wantList: any): boolean {
  const addEntry = wantList?.addEntry;
  if (typeof addEntry !== "function") return false;
  if (addEntry === addEntryListeningFirst) return true;
  if (!SENDS_BEFORE_IT_LISTENS.test(Function.prototype.toString.call(addEntry))) {
    return false;
  }
  wantList.addEntry = addEntryListeningFirst;
  return true;
}
