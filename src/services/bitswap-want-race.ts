/**
 * Bitswap's want for a block listens for the block only after the want was
 * sent, so a block that arrives in between is dropped.
 *
 * `WantList.addEntry` in `@helia/bitswap` (4.0.20, still so in 4.0.23) first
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
 *
 * Two more corrections are about whom a want is sent to, and when. They
 * replace other methods of the want list, each only while its source shows
 * the shape described here (4.0.20 to 4.0.23):
 *
 *   - `sendMessagesDebounced` waits until the sends in flight are through to
 *     every peer. One peer that no longer answers (a phone that fell asleep, a
 *     browser closed without a goodbye) held back every want to all the
 *     others until the send to it timed out, 10 s later, and again with the
 *     next want. Now each peer is sent to by itself
 *     ({@link sendToEachPeerByItself}).
 *   - `peerConnected` gives a new peer the whole want list, and enters it
 *     among the peers only when that send is through. A want that came up in
 *     between went to the other peers and never to this one. Now it is sent
 *     to it afterwards ({@link sendLateWantsToNewPeer}).
 *
 * deContact carries both as a pnpm patch too (NiKrause/deContact#349); with
 * that patch in place the relay leaves the want list as it finds it.
 */
import { base64 } from "multiformats/bases/base64";
import { equals as uint8ArrayEquals } from "uint8arrays/equals";
import { toString as uint8ArrayToString } from "uint8arrays/to-string";

/** `addEntry` of @helia/bitswap 4.0.6 to 4.0.23: the send, then the wait. */
const SENDS_BEFORE_IT_LISTENS =
  /await this\.sendMessagesDebounced\(\);\s*try\s*\{\s*if \(options\.wantType === WantType\.WantBlock\)\s*\{\s*const event = await raceEvent\(/;

/** `sendMessagesDebounced` of @helia/bitswap 4.0.6 to 4.0.23: waits for the sends in flight. */
const WAITS_FOR_THE_SENDS = /await this\.sendingMessages\?\.promise;/;
/** `sendMessages` of the same versions: resolves that wait once every peer was sent to. */
const SENDS_TO_ALL_BEFORE_THE_NEXT =
  /this\.sendingMessages = pDefer\(\);\s*await Promise\.all\([\s\S]*this\.sendingMessages\.resolve\(\);/;
/** `peerConnected` of the same versions: the send, then the entry among the peers, and no more. */
const ENTERS_A_PEER_AFTER_THE_SEND =
  /await this\.network\.sendMessage\([\s\S]*this\.peers\.set\(peerId, sentWants\);/;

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

/** An entry of bitswap's want list, as far as it is read here. */
type WantEntry = {
  cid: any;
  priority: number;
  wantType: string;
  cancel: boolean;
  sendDontHave: boolean;
  onProgress: Array<{ onProgress: (event: unknown) => void }>;
};

/**
 * A message that wants `entries`, or withdraws them. Built as bitswap's
 * `QueuedBitswapMessage` and keyed alike, so the network can merge it with one
 * already queued for the peer.
 */
function wantlistMessage(entries: Iterable<WantEntry>, cancel: boolean): object {
  const wantlist = new Map<string, object>();
  for (const entry of entries) {
    wantlist.set(base64.encode(entry.cid.multihash.bytes), {
      cid: entry.cid.bytes,
      priority: entry.priority,
      wantType: entry.wantType,
      cancel,
      sendDontHave: entry.sendDontHave,
    });
  }
  return {
    full: false,
    pendingBytes: 0,
    wantlist,
    blocks: new Map(),
    blockPresences: new Map(),
  };
}

/** Tell a peer that `entries` are no longer wanted. */
function sendCancels(wantList: any, peerId: any, entries: WantEntry[]): void {
  void Promise.resolve()
    .then(() => wantList.network.sendMessage(peerId, wantlistMessage(entries, true)))
    .catch((error: unknown) => {
      wantList.log?.("could not cancel %d wants at %p - %e", entries.length, peerId, error);
    });
}

/**
 * The sends of wants under way, one per peer at most, by the peer's set of
 * sent wants: bitswap makes a new set with every connect, so a peer that
 * comes back is not held up by the send that was under way when it left.
 */
const sendsUnderWay = new WeakMap<
  Set<string>,
  {
    /** Wants came up for the peer meanwhile. */
    more: boolean;
    /** Wants on their way to the peer that were given up meanwhile. */
    givenUp: Map<string, WantEntry>;
  }
>();

/**
 * Tell each peer that `entry` was sent to that the want is withdrawn, as
 * bitswap's `sendMessages` means to and does not (see the header). A peer the
 * want is still on its way to is told once it has got it: a cancel sent
 * beside it could arrive first.
 */
function cancelAtPeers(wantList: any, entry: WantEntry, cidStr: string): void {
  for (const [peerId, sentWants] of wantList.peers?.entries?.() ?? []) {
    if (!sentWants.has(cidStr)) continue;
    const underWay = sendsUnderWay.get(sentWants);
    if (underWay != null) underWay.givenUp.set(cidStr, entry);
    else sendCancels(wantList, peerId, [entry]);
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
    // No peer was sent this one. A peer that was being given the want list
    // while an earlier want for the block ended still has that one noted.
    for (const sentWants of this.peers?.values?.() ?? []) sentWants.delete(cidStr);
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

/**
 * Send `unsent` to one peer, and note it as sent before it is: whatever else
 * goes out meanwhile must not send it again. When the send fails the peer
 * does not have them, and the next send to it tries again, as in bitswap.
 */
async function sendWantsTo(
  wantList: any,
  peerId: any,
  sentWants: Set<string>,
  unsent: Array<[string, WantEntry]>,
): Promise<void> {
  const underWay = { more: false, givenUp: new Map<string, WantEntry>() };
  sendsUnderWay.set(sentWants, underWay);
  for (const [key] of unsent) sentWants.add(key);
  try {
    await wantList.network.sendMessage(
      peerId,
      wantlistMessage(unsent.map(([, entry]) => entry), false),
      {
        onProgress: (event: unknown) => {
          for (const { onProgress } of wantList.wants.values()) {
            for (const listener of onProgress) listener.onProgress(event);
          }
        },
      },
    );
  } catch (error) {
    for (const [key] of unsent) sentWants.delete(key);
    underWay.givenUp.clear();
    wantList.log?.error?.("error sending wants to %p - %e", peerId, error);
  } finally {
    sendsUnderWay.delete(sentWants);
  }
  // Gone, or back with a connection of its own that was given the whole list.
  if (wantList.peers.get(peerId) !== sentWants) return;
  if (underWay.givenUp.size > 0) {
    sendCancels(wantList, peerId, [...underWay.givenUp.values()]);
  }
  if (underWay.more) await wantList.sendMessagesDebounced();
}

/**
 * `WantList.sendMessages` of @helia/bitswap 4.0.20, except that no peer waits
 * for another. Called with the want list as `this`.
 *
 * A peer still being sent to is passed over, and gets what came up meanwhile
 * when that send is through or has failed. So a peer that does not answer
 * costs one of the 50 places of bitswap's send queue, as before, and not one
 * per want.
 */
async function sendMessagesToEachPeer(this: any): Promise<void> {
  const sends: Array<Promise<void>> = [];
  for (const [peerId, sentWants] of [...this.peers.entries()]) {
    const unsent: Array<[string, WantEntry]> = [];
    for (const [key, entry] of this.wants.entries()) {
      if (entry.cancel !== true && !sentWants.has(key)) unsent.push([key, entry]);
    }
    if (unsent.length === 0) continue;
    const underWay = sendsUnderWay.get(sentWants);
    if (underWay != null) underWay.more = true;
    else sends.push(sendWantsTo(this, peerId, sentWants, unsent));
  }
  // The sends are queued: cancelled wants go off the list and off the peers'.
  for (const [key, entry] of [...this.wants.entries()]) {
    if (entry.cancel !== true) continue;
    this.wants.delete(key);
    for (const sentWants of this.peers.values()) sentWants.delete(key);
  }
  await Promise.all(sends);
}

/** `WantList.sendMessagesDebounced` without its wait for the sends in flight. */
async function sendMessagesSoon(this: any): Promise<void> {
  clearTimeout(this.sendMessagesTimeout);
  this.sendMessagesTimeout = setTimeout(() => {
    void this.sendMessages().catch((error: unknown) => {
      this.log("error sending messages to peers - %e", error);
    });
  }, this.sendWantlistDebounce);
}

const sourceOf = (method: unknown): string =>
  typeof method === "function" ? Function.prototype.toString.call(method) : "";

/**
 * Make `wantList` send to each peer by itself: a peer that no longer answers
 * holds back no want from the others.
 *
 * @param wantList - bitswap's `WantList`, as `broker.bitswap.wantList`.
 * @returns true when `sendMessages` and `sendMessagesDebounced` were
 * replaced; false when this bitswap's do not wait for each other, or
 * `wantList` is not one.
 */
export function sendToEachPeerByItself(wantList: any): boolean {
  if (wantList?.sendMessages === sendMessagesToEachPeer) return true;
  if (
    !WAITS_FOR_THE_SENDS.test(sourceOf(wantList?.sendMessagesDebounced)) ||
    !SENDS_TO_ALL_BEFORE_THE_NEXT.test(sourceOf(wantList?.sendMessages))
  ) {
    return false;
  }
  wantList.sendMessages = sendMessagesToEachPeer;
  wantList.sendMessagesDebounced = sendMessagesSoon;
  return true;
}

/** Want lists whose `peerConnected` was replaced. */
const sendsLateWants = new WeakSet<object>();

/**
 * Make `wantList` send a peer that has just connected what was wanted while
 * it was being given the want list.
 *
 * @param wantList - bitswap's `WantList`, as `broker.bitswap.wantList`.
 * @returns true when `peerConnected` was replaced; false when this bitswap's
 * does so itself, or `wantList` is not one.
 */
export function sendLateWantsToNewPeer(wantList: any): boolean {
  if (wantList != null && sendsLateWants.has(wantList)) return true;
  const peerConnected = wantList?.peerConnected;
  const source = sourceOf(peerConnected);
  if (
    !ENTERS_A_PEER_AFTER_THE_SEND.test(source) ||
    source.includes("sendMessages")
  ) {
    return false;
  }
  wantList.peerConnected = async function (this: any, peerId: any): Promise<void> {
    await peerConnected.call(this, peerId);
    // Not entered when the send failed.
    const sentWants = this.peers.get(peerId);
    if (sentWants == null) return;
    for (const [key, entry] of this.wants.entries()) {
      if (entry.cancel === true || sentWants.has(key)) continue;
      await this.sendMessagesDebounced();
      return;
    }
  };
  sendsLateWants.add(wantList);
  return true;
}
