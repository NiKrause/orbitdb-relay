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
 */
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
 * The first `type` event whose CID has `digest`, as `race-event` waits for it
 * in bitswap: rejected with an `AbortError` named "Want was aborted" when
 * `signal` ends first.
 */
function nextEvent(
  target: EventTarget,
  type: string,
  digest: Uint8Array,
  signal: AbortSignal | undefined,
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
  const cidStr = uint8ArrayToString(cid.multihash.bytes, "base64");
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
  }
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
    if (options.signal?.aborted === true) {
      this.log("want for %c was aborted, cancelling want", cid);
      entry.cancel = true;
      // broadcast changes
      await this.sendMessagesDebounced();
    }
  }
}

/**
 * Make `wantList` listen for a block before it sends the want for it.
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
