/**
 * Read OrbitDB's heads exchange one head at a time, however the stream cuts it.
 *
 * OrbitDB's Sync (4.0.2 to 4.0.4) sends the heads of a log one after another on the
 * `/orbitdb/heads/<address>` stream, with nothing between them, and reads every
 * chunk the stream hands it as exactly one head (`receiveHeads` in
 * `@orbitdb/core/src/sync.js`). A stream hands its reader whatever arrived in
 * one muxer message, so (orbitdb/orbitdb#1261):
 *
 * - a log with two heads, as two peers that wrote before they met have, often
 *   arrives as one chunk, and the decode fails with `CBOR decode error: too
 *   many terminals, data makes no sense`. Neither head is taken;
 * - a head larger than the muxer's message, such as a contact card with a
 *   photo, arrives in several chunks, and each fails with `CBOR decode error:
 *   not enough data for type`.
 *
 * Nothing changes on the wire. Every head is one dag-cbor block (with
 * replication encryption, the block that wraps the ciphertext), so the bytes
 * are collected and handed to OrbitDB one CBOR item at a time, where each item
 * ends. A head may be {@link MAX_HEAD_BYTES} long at most, and a stream that
 * ends inside a head is an error, which OrbitDB reports as it reports any
 * failed exchange; the heads that came whole before it are kept.
 *
 * deContact fixes the same in its pnpm patch of `@orbitdb/core` 4.0.2, inside
 * `receiveHeads` (NiKrause/deContact#279; upstream proposal orbitdb/orbitdb#1265).
 * A pnpm patch applies only to installs from a repository that carries it, and
 * the relay runs from npm (`npx`, the deContact relay, `install-on-server.sh`)
 * and from the Aleph image, which installs without `patches/`. So the relay
 * does it in its own code, on the streams it hands OrbitDB: the libp2p facade
 * of `orbitdb-replication-service.ts` frames the stream of every heads protocol
 * it registers a handler for or dials. With an OrbitDB that splits heads
 * itself, each chunk it gets from here holds one head, which it reads as one.
 */
import { Uint8ArrayList } from 'uint8arraylist'

import { isOrbitdbHeadsProtocol } from './identify-announcements.js'

/**
 * The longest head the relay takes from a heads exchange, in bytes. It is the
 * default limit of a libp2p stream's read buffer and of a bitswap message, and
 * the limit of deContact's patch.
 */
export const MAX_HEAD_BYTES = 4 * 1024 * 1024

/** Marks a stream whose reading is framed already, so it is framed once. */
const FRAMED = Symbol.for('orbitdb-relay.heads-framed')

/**
 * Where the first CBOR item in a list of bytes ends.
 *
 * Only the structure is read: the type and length of each part. Any CBOR with
 * definite lengths is accepted, which covers every dag-cbor block. Whether the
 * item is a valid block is left to its decoder.
 *
 * @param bytes - The bytes received so far.
 * @param maxLength - The longest item to accept, in bytes.
 * @returns The length of the first item in bytes, or `undefined` while
 * `bytes` does not hold all of it yet.
 * @throws If the item has an indefinite length or a reserved value, or is
 * longer than `maxLength`.
 */
export function cborItemLength(bytes: Uint8ArrayList, maxLength: number): number | undefined {
  let pos = 0
  let remaining = 1 // items still to be read, nested ones included

  while (remaining > 0) {
    if (pos >= bytes.byteLength) return undefined
    const initial = bytes.get(pos)
    const major = initial >> 5
    const info = initial & 0x1f
    if (info > 27) {
      throw new Error('CBOR item has an indefinite length or a reserved value')
    }
    // Values below 24 are the argument itself; 24 to 27 announce 1, 2, 4 or 8
    // bytes that hold it.
    const argumentLength = info < 24 ? 0 : 1 << (info - 24)
    if (pos + 1 + argumentLength > bytes.byteLength) return undefined
    let argument = info
    if (argumentLength > 0) {
      argument = 0
      for (let i = 1; i <= argumentLength; i++) {
        argument = argument * 256 + bytes.get(pos + i)
      }
    }
    pos += 1 + argumentLength
    remaining--

    if (major === 2 || major === 3) {
      // byte string or text string: the argument is its length
      pos += argument
    } else if (major === 4) {
      // array: the argument is its number of items
      remaining += argument
    } else if (major === 5) {
      // map: the argument is its number of key and value pairs
      remaining += 2 * argument
    } else if (major === 6) {
      // tag: one item follows
      remaining += 1
    }
    // Integers and simple values (major 0, 1 and 7) end with their argument.

    // Every item still to be read takes at least one byte.
    if (pos + remaining > maxLength) {
      throw new Error(`CBOR item is longer than ${maxLength} bytes`)
    }
  }

  return pos <= bytes.byteLength ? pos : undefined
}

/**
 * The CBOR items of a byte source, one at a time, however its chunks cut them.
 *
 * @param source - Chunks as a libp2p stream yields them.
 * @param maxLength - The longest item to accept, in bytes.
 * @throws If the source ends inside an item, or an item is refused by
 * {@link cborItemLength}. Items yielded before are not taken back.
 */
export async function* cborItems(
  source: AsyncIterable<Uint8Array | Uint8ArrayList>,
  maxLength = MAX_HEAD_BYTES,
): AsyncGenerator<Uint8Array> {
  const bytes = new Uint8ArrayList()
  for await (const chunk of source) {
    bytes.append(chunk)
    let length = cborItemLength(bytes, maxLength)
    while (length !== undefined) {
      const item = bytes.subarray(0, length)
      bytes.consume(length)
      yield item
      length = cborItemLength(bytes, maxLength)
    }
  }
  if (bytes.byteLength > 0) {
    throw new Error(`Heads exchange ended in the middle of a head (${bytes.byteLength} bytes left)`)
  }
}

/**
 * Make `stream` yield one head per chunk to whoever reads it.
 *
 * Only reading changes: the stream's own iterator is wrapped on the stream
 * itself, so it stays the same object (the relay compares heads streams by
 * identity while deciding whether one is still in flight) and sending,
 * closing and its events are untouched.
 *
 * @param stream - A heads-protocol stream as libp2p 3 hands it out.
 * @returns The same stream.
 */
export function frameOrbitdbHeadsStream<T>(stream: T): T {
  const target = stream as any
  if (target == null || typeof target[Symbol.asyncIterator] !== 'function' || target[FRAMED] === true) {
    return stream
  }
  const read = target[Symbol.asyncIterator].bind(target)
  Object.defineProperty(target, Symbol.asyncIterator, {
    configurable: true,
    value: () => cborItems({ [Symbol.asyncIterator]: read })[Symbol.asyncIterator](),
  })
  Object.defineProperty(target, FRAMED, { configurable: true, value: true })
  return stream
}

/**
 * A stream handler for `protocol` that reads heads one at a time: the handler
 * itself for any other protocol.
 *
 * libp2p 3 calls a handler with `(stream, connection)`; the libp2p 2 shape, one
 * object holding both, is framed as well.
 */
export function withOrbitdbHeadsFraming<H>(protocol: string, handler: H): H {
  if (!isOrbitdbHeadsProtocol(protocol) || typeof handler !== 'function') return handler
  const framed = function (this: unknown, first: any, ...rest: unknown[]) {
    if (first != null && typeof first[Symbol.asyncIterator] !== 'function' && first.stream != null) {
      frameOrbitdbHeadsStream(first.stream)
    } else {
      frameOrbitdbHeadsStream(first)
    }
    return (handler as any).call(this, first, ...rest)
  }
  return framed as H
}

/**
 * A stream `dialProtocol` returned, framed when it is a heads stream: the
 * protocol it negotiated, or else the only one asked for, is a heads protocol.
 */
export function frameDialedOrbitdbHeadsStream<T>(stream: T, protocols: readonly string[]): T {
  const negotiated = (stream as any)?.protocol
  const protocol = typeof negotiated === 'string' && negotiated !== '' ? negotiated : protocols.length === 1 ? protocols[0] : undefined
  return isOrbitdbHeadsProtocol(protocol) ? frameOrbitdbHeadsStream(stream) : stream
}
