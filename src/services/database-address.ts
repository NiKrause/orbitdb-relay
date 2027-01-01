/**
 * What the relay takes for the address of an OrbitDB database, when the
 * string comes from outside: a pubsub topic, a request, a record.
 *
 * Anybody who connects can name a topic, and the relay works on a topic that
 * looks like a database's: it subscribes, fetches, opens. So a string is
 * looked at here before anything is done with it, and everything else is left
 * alone:
 *
 *   - OrbitDB opens a string that is no address as the *name* of a new
 *     database, and the relay must never make one;
 *   - a CID is parsed from the string, and base58 takes time that grows with
 *     the square of the length, so the length is bounded before the parse;
 *   - the string goes into logs, into tables kept per database, and into the
 *     relay's own subscriptions.
 *
 * An address is `/orbitdb/<cid>` with the CID in base58btc, as OrbitDB writes
 * it. OrbitDB's own `isValidAddress` also takes the hash alone, a Windows
 * path, and repeated prefixes; none of those is a pubsub topic of a database.
 */
import { isValidAddress } from "@orbitdb/core";

/**
 * Longest address accepted. A CID with a 256-bit hash is 49 characters in
 * base58btc and one with a 512-bit hash about 93, after the 9 of `/orbitdb/`.
 */
export const MAX_DATABASE_ADDRESS_LENGTH = 128;

const ADDRESS = /^\/orbitdb\/[1-9A-HJ-NP-Za-km-z]{1,119}$/;

/** Whether `value` is the address of an OrbitDB database, in the one form the relay acts on. */
export function isDatabaseAddress(value: unknown): value is string {
  if (typeof value !== "string") return false;
  if (value.length > MAX_DATABASE_ADDRESS_LENGTH || !ADDRESS.test(value)) {
    return false;
  }
  try {
    return isValidAddress(value) === true;
  } catch {
    return false;
  }
}

/**
 * Longest access-controller address of a manifest the relay works with.
 * Usually `/<type>/<cid>`; a controller may write its address another way, so
 * only the length is bounded here, before anything parses a CID out of it.
 */
export const MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH = 512;

/**
 * Longest text taken for a CID: an entry's hash in a request, a media CID in
 * a record, the CID in a gateway path. A CID with a 512-bit hash is about 112
 * characters in base32.
 */
export const MAX_CID_TEXT_LENGTH = 128;

/** Whether `value` is short enough to be parsed as a CID. */
export function isCidText(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    value.length <= MAX_CID_TEXT_LENGTH
  );
}
