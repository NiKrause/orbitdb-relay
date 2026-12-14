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
 *
 *
 * What it costs is bounded:
 * - Time: each byte is looked at once. The scan keeps its place between
 *   chunks and skips the contents of strings, so the work for a stream is
 *   linear in the bytes it delivers, however they are cut.
 * - Time held: a head must be complete {@link HEAD_DEADLINE_MS} after its
 *   first byte, or its stream is ended and what it held is given back.
 * - Memory: a stream holds at most one head in progress (at most
 *   {@link MAX_HEAD_BYTES}), and gives back what it no longer needs once a
 *   head is complete. Each stream's first {@link FREE_BYTES_PER_STREAM} are
 *   its own; beyond them all streams of one remote peer share
 *   {@link MAX_BUFFERED_HEAD_BYTES_PER_PEER} and all streams of the process
 *   {@link MAX_BUFFERED_HEAD_BYTES}. A stream that would go past a share ends
 *   with an error. So one peer cannot keep another peer's heads out: a head
 *   up to the free size never meets the process limit, and a larger one meets
 *   it only once several peers fill their shares for at most the deadline.
 *   The facade also limits each connection to
 *   {@link HEADS_STREAMS_PER_CONNECTION} heads streams per database and
 *   direction.
 */
import { isOrbitdbHeadsProtocol } from './identify-announcements.js'

/**
 * The longest head the relay takes from a heads exchange, in bytes. It is the
 * default limit of a libp2p stream's read buffer and of a bitswap message, and
 * the limit of deContact's patch.
 */
export const MAX_HEAD_BYTES = 4 * 1024 * 1024

/** What one stream may hold outside the shared limits. */
export const FREE_BYTES_PER_STREAM = 64 * 1024

/** What the streams of one remote peer may hold together, their free bytes included. */
export const MAX_BUFFERED_HEAD_BYTES_PER_PEER = 16 * 1024 * 1024

/** What all streams of the process may hold together beyond their free bytes. */
export const MAX_BUFFERED_HEAD_BYTES = 64 * 1024 * 1024

/** How long after its first byte a head must be complete. */
export const HEAD_DEADLINE_MS = 30_000

/**
 * Heads streams per connection, database and direction. A peer exchanges heads
 * once per database; both sides may start at the same moment, and the relay's
 * on-demand handler may open one more.
 */
export const HEADS_STREAMS_PER_CONNECTION = 4

/** Marks a stream whose reading is framed already, so it is framed once. */
const FRAMED = Symbol.for('orbitdb-relay.heads-framed')

/** Bytes held beyond the free ones, all streams of the process. */
let sharedBytes = 0
/** Bytes held by the streams of each remote peer, free ones included. */
const peerBytes = new Map<string, number>()

/** Bytes the streams of the process hold beyond their free bytes (for tests and diagnostics). */
export function bufferedHeadBytesInUse(): number {
  return sharedBytes
}

/** Bytes the streams of one remote peer hold (for tests and diagnostics). */
export function bufferedHeadBytesOfPeer(peer: string): number {
  return peerBytes.get(peer) ?? 0
}

type Chunk = Uint8Array | Iterable<Uint8Array>

const beyondFree = (capacity: number) => Math.max(0, capacity - FREE_BYTES_PER_STREAM)

/**
 * Splits bytes that arrive in pieces into the CBOR items they hold.
 *
 * Only the structure is read: the type and length of each part. Any CBOR with
 * definite lengths is accepted, which covers every dag-cbor block. Whether an
 * item is a valid block is left to its decoder.
 *
 * The scan keeps its place (`pos`, `remaining`) between pushes and never reads
 * a byte twice, apart from a header of at most 9 bytes that arrived cut; the
 * contents of strings are skipped. The bytes live in one buffer with a read
 * offset; it is compacted, grown or shrunk only when a push would not fit or
 * most of it has been consumed, so copying is linear as well.
 */
export class CborItemSplitter {
  private buffer = new Uint8Array(0)
  private start = 0
  private end = 0
  /** Bytes of the current item scanned so far, from `start`. */
  private pos = 0
  /** Items of the current item still to be read, nested ones included. */
  private remaining = 1

  /**
   * @param maxLength - The longest item to accept, in bytes.
   * @param options.peer - The remote peer whose share this splitter draws on;
   * without it only the process-wide limit applies.
   * @param options.limits - false: no shared limit at all (a one-off scan).
   */
  constructor(
    private readonly maxLength = MAX_HEAD_BYTES,
    private readonly options: { peer?: string; limits?: boolean } = {},
  ) {}

  /** Bytes received that are not part of a complete item yet. */
  pending(): number {
    return this.end - this.start
  }

  /**
   * Add bytes; the items they complete, in order.
   *
   * @throws If an item has an indefinite length or a reserved value, is longer
   * than `maxLength`, or a share of buffered bytes is spent. The splitter is
   * of no further use then.
   */
  push(chunk: Chunk): Uint8Array[] {
    if (chunk instanceof Uint8Array) {
      this.append(chunk)
    } else {
      for (const part of chunk) this.append(part)
    }
    const items: Uint8Array[] = []
    let length = this.scan()
    while (length !== undefined) {
      items.push(this.buffer.slice(this.start, this.start + length))
      this.start += length
      this.pos = 0
      this.remaining = 1
      length = this.scan()
    }
    if (this.start === this.end) {
      this.start = 0
      this.end = 0
    }
    if (items.length > 0) this.shrink()
    return items
  }

  /** Give the buffer and what it holds of the shared limits back. */
  release(): void {
    this.start = 0
    this.end = 0
    this.resize(0)
  }

  private append(bytes: Uint8Array): void {
    if (bytes.byteLength === 0) return
    if (this.end + bytes.byteLength > this.buffer.byteLength) {
      const live = this.end - this.start
      const needed = live + bytes.byteLength
      if (needed <= this.buffer.byteLength && this.start >= this.buffer.byteLength / 2) {
        // half the buffer or more is consumed: move what is left to the front
        this.buffer.copyWithin(0, this.start, this.end)
        this.start = 0
        this.end = live
      } else {
        this.resize(Math.max(needed, this.buffer.byteLength * 2, 1024))
      }
    }
    this.buffer.set(bytes, this.end)
    this.end += bytes.byteLength
  }

  /** Once most of the buffer is unused, give it back, down to what is pending. */
  private shrink(): void {
    const live = this.end - this.start
    if (this.buffer.byteLength > FREE_BYTES_PER_STREAM && live * 4 <= this.buffer.byteLength) {
      this.resize(live === 0 ? 0 : Math.max(live * 2, 1024))
    }
  }

  /**
   * Move what is pending into a buffer of `size` bytes, after taking or giving
   * back the difference from the shares it draws on.
   */
  private resize(size: number): void {
    const before = this.buffer.byteLength
    if (size !== before && this.options.limits !== false) {
      const shared = beyondFree(size) - beyondFree(before)
      const peer = this.options.peer
      const ofPeer = peer != null ? (peerBytes.get(peer) ?? 0) : 0
      if (shared > 0 && sharedBytes + shared > MAX_BUFFERED_HEAD_BYTES) {
        throw new Error(`Heads exchange buffers are full (${MAX_BUFFERED_HEAD_BYTES} bytes for all peers)`)
      }
      if (peer != null && size > before && ofPeer + (size - before) > MAX_BUFFERED_HEAD_BYTES_PER_PEER) {
        throw new Error(`Heads exchange buffers of this peer are full (${MAX_BUFFERED_HEAD_BYTES_PER_PEER} bytes)`)
      }
      sharedBytes += shared
      if (peer != null) {
        const next = ofPeer + (size - before)
        if (next > 0) peerBytes.set(peer, next)
        else peerBytes.delete(peer)
      }
    }
    const live = this.end - this.start
    const next = new Uint8Array(size)
    if (live > 0) next.set(this.buffer.subarray(this.start, this.end))
    this.buffer = next
    this.start = 0
    this.end = live
  }

  /** The length of the current item once it is complete, else `undefined`. */
  private scan(): number | undefined {
    const available = this.end - this.start
    const bytes = this.buffer
    while (this.remaining > 0) {
      if (this.pos >= available) return undefined
      const at = this.start + this.pos
      const initial = bytes[at]
      const major = initial >> 5
      const info = initial & 0x1f
      if (info > 27) {
        throw new Error('CBOR item has an indefinite length or a reserved value')
      }
      // Values below 24 are the argument itself; 24 to 27 announce 1, 2, 4 or 8
      // bytes that hold it.
      const argumentLength = info < 24 ? 0 : 1 << (info - 24)
      if (this.pos + 1 + argumentLength > available) return undefined
      let argument = info
      if (argumentLength > 0) {
        argument = 0
        for (let i = 1; i <= argumentLength; i++) {
          argument = argument * 256 + bytes[at + i]
        }
      }
      this.pos += 1 + argumentLength
      this.remaining--

      if (major === 2 || major === 3) {
        // byte string or text string: the argument is its length
        this.pos += argument
      } else if (major === 4) {
        // array: the argument is its number of items
        this.remaining += argument
      } else if (major === 5) {
        // map: the argument is its number of key and value pairs
        this.remaining += 2 * argument
      } else if (major === 6) {
        // tag: one item follows
        this.remaining += 1
      }
      // Integers and simple values (major 0, 1 and 7) end with their argument.

      // Every item still to be read takes at least one byte.
      if (this.pos + this.remaining > this.maxLength) {
        throw new Error(`CBOR item is longer than ${this.maxLength} bytes`)
      }
    }
    // A string's contents may still be on their way.
    return this.pos <= available ? this.pos : undefined
  }
}

/**
 * Where the first CBOR item in `bytes` ends: its length, or `undefined` while
 * `bytes` does not hold all of it yet.
 *
 * @throws As {@link CborItemSplitter.push}.
 */
export function cborItemLength(bytes: Chunk, maxLength = MAX_HEAD_BYTES): number | undefined {
  const splitter = new CborItemSplitter(maxLength, { limits: false })
  const [first] = splitter.push(bytes instanceof Uint8Array ? bytes : Array.from(bytes))
  return first?.byteLength
}

export type CborItemsOptions = {
  /** The longest item to accept, in bytes. */
  maxLength?: number
  /** The remote peer whose share the stream draws on. */
  peer?: string
  /** How long after its first byte an item must be complete. */
  deadlineMs?: number
  /**
   * Called once when an item misses its deadline, after what the stream held
   * is given back; it should end the source (the framed stream aborts itself).
   */
  onDeadline?: (error: Error) => void
}

/**
 * The CBOR items of a byte source, one at a time, however its chunks cut them.
 *
 * @throws If the source ends inside an item, an item misses its deadline, or
 * an item is refused by {@link CborItemSplitter.push}. Items yielded before
 * are not taken back.
 */
export async function* cborItems(
  source: AsyncIterable<Chunk>,
  options: CborItemsOptions = {},
): AsyncGenerator<Uint8Array> {
  const deadlineMs = options.deadlineMs ?? HEAD_DEADLINE_MS
  const splitter = new CborItemSplitter(options.maxLength ?? MAX_HEAD_BYTES, { peer: options.peer })
  let timer: ReturnType<typeof setTimeout> | undefined
  let missed: Error | undefined
  const stopClock = () => {
    if (timer !== undefined) clearTimeout(timer)
    timer = undefined
  }
  try {
    for await (const chunk of source) {
      if (missed) throw missed
      const items = splitter.push(chunk)
      if (splitter.pending() === 0) {
        stopClock()
      } else if (timer === undefined || items.length > 0) {
        // a new item has begun: its clock starts now
        stopClock()
        timer = setTimeout(() => {
          missed = new Error(`Heads exchange: a head was not complete ${deadlineMs} ms after its first byte`)
          splitter.release()
          options.onDeadline?.(missed)
        }, deadlineMs)
        timer.unref?.()
      }
      for (const item of items) yield item
    }
    if (missed) throw missed
    if (splitter.pending() > 0) {
      throw new Error(`Heads exchange ended in the middle of a head (${splitter.pending()} bytes left)`)
    }
  } finally {
    stopClock()
    splitter.release()
  }
}

/**
 * Make `stream` yield one head per chunk to whoever reads it.
 *
 * Only reading changes: the stream's own iterator is wrapped on the stream
 * itself, so it stays the same object (the relay compares heads streams by
 * identity while deciding whether one is still in flight) and sending,
 * closing and its events are untouched. A head that misses its deadline aborts
 * the stream.
 *
 * @param stream - A heads-protocol stream as libp2p 3 hands it out.
 * @param options.peer - The remote peer, whose share the stream draws on.
 * @returns The same stream.
 */
export function frameOrbitdbHeadsStream<T>(stream: T, options: { peer?: string; deadlineMs?: number } = {}): T {
  const target = stream as any
  if (target == null || typeof target[Symbol.asyncIterator] !== 'function' || target[FRAMED] === true) {
    return stream
  }
  const read = target[Symbol.asyncIterator].bind(target)
  Object.defineProperty(target, Symbol.asyncIterator, {
    configurable: true,
    value: () =>
      cborItems(
        { [Symbol.asyncIterator]: read },
        {
          peer: options.peer,
          deadlineMs: options.deadlineMs,
          onDeadline: (error) => {
            try {
              target.abort?.(error)
            } catch {
              // the stream is ending either way
            }
          },
        },
      )[Symbol.asyncIterator](),
  })
  Object.defineProperty(target, FRAMED, { configurable: true, value: true })
  return stream
}

/** The remote peer of a connection, as a string, if there is one. */
const peerOf = (connection: any): string | undefined => {
  const peer = connection?.remotePeer
  return peer != null ? String(peer) : undefined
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
  const framed = function (this: unknown, first: any, ...rest: any[]) {
    if (first != null && typeof first[Symbol.asyncIterator] !== 'function' && first.stream != null) {
      frameOrbitdbHeadsStream(first.stream, { peer: peerOf(first.connection) })
    } else {
      frameOrbitdbHeadsStream(first, { peer: peerOf(rest[0]) })
    }
    return (handler as any).call(this, first, ...rest)
  }
  return framed as H
}

/**
 * A stream `dialProtocol` returned, framed when it is a heads stream: the
 * protocol it negotiated, or else the only one asked for, is a heads protocol.
 *
 * @param peer - The remote peer of the connection the stream belongs to.
 */
export function frameDialedOrbitdbHeadsStream<T>(stream: T, protocols: readonly string[], peer?: string): T {
  const negotiated = (stream as any)?.protocol
  const protocol = typeof negotiated === 'string' && negotiated !== '' ? negotiated : protocols.length === 1 ? protocols[0] : undefined
  return isOrbitdbHeadsProtocol(protocol) ? frameOrbitdbHeadsStream(stream, { peer }) : stream
}

/**
 * Handler options for `protocol` with at most
 * {@link HEADS_STREAMS_PER_CONNECTION} streams per connection and direction
 * when it is a heads protocol; `options` unchanged for any other.
 */
export function withOrbitdbHeadsStreamLimits<O extends Record<string, unknown> | undefined>(
  protocol: string,
  options: O,
): O {
  if (!isOrbitdbHeadsProtocol(protocol)) return options
  return {
    ...(options ?? {}),
    maxInboundStreams: HEADS_STREAMS_PER_CONNECTION,
    maxOutboundStreams: HEADS_STREAMS_PER_CONNECTION,
  } as unknown as O
}
