import { createHash } from 'node:crypto'
import { base58btc } from 'multiformats/bases/base58'
import { CID } from 'multiformats/cid'
import * as Digest from 'multiformats/hashes/digest'

/**
 * A made-up database address with the form of a real one: `/orbitdb/` and
 * the base58btc CID (dag-cbor, sha2-256) of a manifest nobody has. The same
 * label gives the same address.
 *
 * The relay acts only on a topic or an address that is a database's address
 * (`src/services/database-address.ts`), so a test that means "some database"
 * cannot write `/orbitdb/some-name` any more.
 */
export function fakeAddress(label) {
  const digest = Digest.create(0x12, createHash('sha256').update(String(label)).digest())
  return `/orbitdb/${CID.createV1(0x71, digest).toString(base58btc)}`
}
