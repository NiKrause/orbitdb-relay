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
 * What it costs is bounded:
 * - Time: each byte is looked at once. The scan keeps its place between
 *   chunks and skips the contents of strings, so the work for a stream is
 *   linear in the bytes it delivers, however they are cut.
 * - Time held: a head must arrive within {@link HEAD_DEADLINE_MS} of waiting
 *   for its bytes, or its stream is ended and what it held is given back. Only
 *   time spent waiting on the peer counts; time OrbitDB spends on the heads
 *   before it does not. A head of the largest size needs about 140 KB/s; a
 *   card with a photo of a few hundred KB, about 10 KB/s.
 * - Memory: a stream holds at most one head in progress (at most
 *   {@link MAX_HEAD_BYTES}), and gives back what it no longer needs once a
 *   head is complete. A stream's first {@link FREE_BYTES_PER_STREAM} come
 *   from one pool of the process ({@link MAX_FREE_HEAD_BYTES}), the rest from
 *   another ({@link MAX_BUFFERED_HEAD_BYTES}); all streams of one remote peer
 *   together hold at most {@link MAX_BUFFERED_HEAD_BYTES_PER_PEER}. When a
 *   pool is full, the peer that holds the most of it loses a stream, not the
 *   peer asking: a peer that holds less than every other holder of a pool
 *   always gets its head in. Peers that each hold as much as their share can
 *   still delay one another's heads, and keep doing so for as long as they
 *   keep sending.
 * - The facade also limits each connection to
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

/** What each stream takes from the pool of small buffers before the shared pool. */
export const FREE_BYTES_PER_STREAM = 64 * 1024

/** The pool of small buffers: the first bytes of every stream of the process. */
export const MAX_FREE_HEAD_BYTES = 64 * 1024 * 1024

/** The shared pool: what streams of the process hold beyond their first bytes. */
export const MAX_BUFFERED_HEAD_BYTES = 64 * 1024 * 1024

/** What the streams of one remote peer may hold together, from both pools. */
export const MAX_BUFFERED_HEAD_BYTES_PER_PEER = 16 * 1024 * 1024

/** How long a head may take to arrive, counting only time spent waiting on the peer. */
export const HEAD_DEADLINE_MS = 30_000

/**
 * Heads streams per connection, database and direction. A peer exchanges heads
 * once per database; both sides may start at the same moment, and the relay's
 * on-demand handler may open one more.
 */
export const HEADS_STREAMS_PER_CONNECTION = 4

/** Marks a stream whose reading is framed already, so it is framed once. */
const FRAMED = Symbol.for('orbitdb-relay.heads-framed')

type Chunk = Uint8Array | Iterable<Uint8Array>

type PoolName = 'free' | 'shared'

/** The part of a buffer of `capacity` bytes that comes from each pool. */
const fromPool = (pool: PoolName, capacity: number): number =>
  pool === 'free' ? Math.min(capacity, FREE_BYTES_PER_STREAM) : Math.max(0, capacity - FREE_BYTES_PER_STREAM)

const POOL_LIMIT: Record<PoolName, number> = { free: MAX_FREE_HEAD_BYTES, shared: MAX_BUFFERED_HEAD_BYTES }

/** What the pools hold, and what each peer holds of each. */
const pools = {
  free: { total: 0, byPeer: new Map<string, number>() },
  shared: { total: 0, byPeer: new Map<string, number>() },
}
/** What each peer holds of both pools together. */
const peerBytes = new Map<string, number>()
/** Every splitter that holds bytes of a pool, by peer. */
const holders = new Map<string, Set<CborItemSplitter>>()

const ANONYMOUS = ''

const addTo = (map: Map<string, number>, key: string, delta: number) => {
  const next = (map.get(key) ?? 0) + delta
  if (next > 0) map.set(key, next)
  else map.delete(key)
}

/** Bytes the shared pool holds (for tests and diagnostics). */
export function bufferedHeadBytesInUse(): number {
  return pools.shared.total
}

/** Bytes the pool of small buffers holds (for tests and diagnostics). */
export function freeHeadBytesInUse(): number {
  return pools.free.total
}

/** Bytes the streams of one remote peer hold, from both pools (for tests and diagnostics). */
export function bufferedHeadBytesOfPeer(peer: string): number {
  return peerBytes.get(peer) ?? 0
}

/** How many streams hold bytes of either pool (for tests and diagnostics). */
export function streamsHoldingHeadBytes(): number {
  let count = 0
  for (const mine of holders.values()) count += mine.size
  return count
}

/** How many peers hold bytes of either pool (for tests and diagnostics). */
export function peersHoldingHeadBytes(): number {
  return peerBytes.size
}

/**
 * The streams to take away so that `needs` more bytes fit into each pool: in
 * each pool that would overflow, the biggest stream of the peer that holds the
 * most of it, as long as that peer holds more of it than `requester` would
 * after the grant. Planned for both pools before any stream is taken, so that
 * no stream gives way for a request that is refused all the same.
 *
 * @returns The streams to take away, or `null` when there is no room to make.
 */
function planRoom(needs: Record<PoolName, number>, requester: string): CborItemSplitter[] | null {
  const totals: Record<PoolName, number> = { free: pools.free.total, shared: pools.shared.total }
  const byPeer: Record<PoolName, Map<string, number>> = {
    free: new Map(pools.free.byPeer),
    shared: new Map(pools.shared.byPeer),
  }
  const victims: CborItemSplitter[] = []
  for (const pool of ['free', 'shared'] as const) {
    while (needs[pool] > 0 && totals[pool] + needs[pool] > POOL_LIMIT[pool]) {
      let largest: string | undefined
      let most = 0
      for (const [peer, bytes] of byPeer[pool]) {
        if (bytes > most) {
          most = bytes
          largest = peer
        }
      }
      const requesterAfter = (byPeer[pool].get(requester) ?? 0) + needs[pool]
      if (largest == null || largest === requester || most <= requesterAfter) return null
      // its stream that holds the most of this pool
      let victim: CborItemSplitter | undefined
      for (const splitter of holders.get(largest) ?? []) {
        if (victims.includes(splitter)) continue
        if (victim == null || splitter.held(pool) > victim.held(pool)) victim = splitter
      }
      if (victim == null || victim.held(pool) === 0) return null
      victims.push(victim)
      for (const each of ['free', 'shared'] as const) {
        totals[each] -= victim.held(each)
        addTo(byPeer[each], largest, -victim.held(each))
      }
    }
  }
  return victims
}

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
  private evicted: Error | undefined
  private readonly peer: string
  /** Called when the splitter gives way to another peer's stream. */
  onEvict: ((error: Error) => void) | undefined
  /** How often the buffer was compacted and resized (for tests). */
  readonly stats = { compactions: 0, resizes: 0 }

  /**
   * @param maxLength - The longest item to accept, in bytes.
   * @param options.peer - The remote peer whose share this splitter draws on.
   * @param options.limits - false: no pool at all (a one-off scan).
   */
  constructor(
    private readonly maxLength = MAX_HEAD_BYTES,
    private readonly options: { peer?: string; limits?: boolean } = {},
  ) {
    this.peer = options.peer ?? ANONYMOUS
  }

  /** Bytes received that are not part of a complete item yet. */
  pending(): number {
    return this.end - this.start
  }

  /** The size of the buffer (for tests). */
  capacity(): number {
    return this.buffer.byteLength
  }

  /** What this splitter holds of `pool`. */
  held(pool: PoolName): number {
    return this.options.limits === false ? 0 : fromPool(pool, this.buffer.byteLength)
  }

  /**
   * Add bytes; the items they complete, in order.
   *
   * @throws If an item has an indefinite length or a reserved value, is longer
   * than `maxLength`, a pool or the peer's share is spent, or the splitter gave
   * way to another peer. The splitter is of no further use then.
   */
  push(chunk: Chunk): Uint8Array[] {
    if (this.evicted) throw this.evicted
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

  /** Give the buffer and what it holds of the pools back. */
  release(): void {
    this.start = 0
    this.end = 0
    this.resize(0)
  }

  /** Give way to another peer's stream: release, and refuse any further push. */
  evict(error: Error): void {
    if (this.evicted) return
    this.evicted = error
    this.release()
    this.onEvict?.(error)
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
        this.stats.compactions++
      } else {
        this.resize(Math.max(needed, this.buffer.byteLength * 2, 1024))
      }
    }
    this.buffer.set(bytes, this.end)
    this.end += bytes.byteLength
  }

  /** Once three quarters of the buffer are unused, give them back, down to twice what is pending. */
  private shrink(): void {
    const live = this.end - this.start
    if (this.buffer.byteLength > FREE_BYTES_PER_STREAM && live * 4 <= this.buffer.byteLength) {
      this.resize(live === 0 ? 0 : Math.max(live * 2, 1024))
    }
  }

  /**
   * Move what is pending into a buffer of `size` bytes, after taking or giving
   * back the difference from the pools and the peer's share.
   */
  private resize(size: number): void {
    const before = this.buffer.byteLength
    if (size === before) return
    if (this.options.limits !== false) {
      const peer = this.peer
      const growth = size - before
      if (growth > 0 && peer !== ANONYMOUS && (peerBytes.get(peer) ?? 0) + growth > MAX_BUFFERED_HEAD_BYTES_PER_PEER) {
        throw new Error(`Heads exchange buffers of this peer are full (${MAX_BUFFERED_HEAD_BYTES_PER_PEER} bytes)`)
      }
      const needs = {
        free: Math.max(0, fromPool('free', size) - fromPool('free', before)),
        shared: Math.max(0, fromPool('shared', size) - fromPool('shared', before)),
      }
      const victims = planRoom(needs, peer)
      if (victims == null) {
        throw new Error(`Heads exchange buffers are full (${MAX_FREE_HEAD_BYTES} and ${MAX_BUFFERED_HEAD_BYTES} bytes for all peers)`)
      }
      for (const victim of victims) {
        victim.evict(new Error('Heads exchange: this stream gave way to another peer, its peer held the most buffered head bytes'))
      }
      for (const pool of ['free', 'shared'] as const) {
        const delta = fromPool(pool, size) - fromPool(pool, before)
        pools[pool].total += delta
        addTo(pools[pool].byPeer, peer, delta)
      }
      if (peer !== ANONYMOUS) addTo(peerBytes, peer, growth)
      let mine = holders.get(peer)
      if (size > 0) {
        if (mine == null) holders.set(peer, (mine = new Set()))
        mine.add(this)
      } else if (mine != null) {
        mine.delete(this)
        if (mine.size === 0) holders.delete(peer)
      }
    }
    const live = this.end - this.start
    const next = new Uint8Array(size)
    if (live > 0) next.set(this.buffer.subarray(this.start, this.end))
    this.buffer = next
    this.start = 0
    this.end = live
    this.stats.resizes++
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
  /** How long an item may take to arrive, counting only time spent waiting on the source. */
  deadlineMs?: number
  /**
   * Called once when the stream has to end, after what it held is given back:
   * an item missed its deadline, or the stream gave way to another peer's. It
   * should end the source (the framed stream aborts itself).
   */
  onDeadline?: (error: Error) => void
}

/**
 * The CBOR items of a byte source, one at a time, however its chunks cut them.
 *
 * The deadline counts only time spent waiting on the source for an item that
 * has begun; time the reader spends on items already handed over does not.
 *
 * @throws If the source ends inside an item, an item misses its deadline, the
 * stream gives way to another peer's, or an item is refused by
 * {@link CborItemSplitter.push}. Items yielded before are not taken back.
 */
export async function* cborItems(
  source: AsyncIterable<Chunk>,
  options: CborItemsOptions = {},
): AsyncGenerator<Uint8Array> {
  const deadlineMs = options.deadlineMs ?? HEAD_DEADLINE_MS
  const splitter = new CborItemSplitter(options.maxLength ?? MAX_HEAD_BYTES, { peer: options.peer })
  const iterator = source[Symbol.asyncIterator]()
  let ended: Error | undefined
  const end = (error: Error) => {
    if (ended) return
    ended = error
    options.onDeadline?.(error)
  }
  splitter.onEvict = end
  /** What is left of the deadline of the item in progress. */
  let left = deadlineMs
  let timer: ReturnType<typeof setTimeout> | undefined
  const stopClock = () => {
    if (timer !== undefined) clearTimeout(timer)
    timer = undefined
  }
  let done = false
  try {
    for (;;) {
      let waitedFrom = 0
      if (splitter.pending() > 0) {
        // waiting on the peer for the rest of an item: the clock runs
        waitedFrom = Date.now()
        timer = setTimeout(() => {
          timer = undefined
          splitter.release()
          end(new Error(`Heads exchange: a head did not arrive within ${deadlineMs} ms of waiting for it`))
        }, Math.max(0, left))
        timer.unref?.()
      }
      const next = await iterator.next()
      if (timer !== undefined) {
        stopClock()
        left -= Date.now() - waitedFrom
      }
      if (ended) throw ended
      if (next.done) {
        done = true
        break
      }
      const wasPending = splitter.pending()
      const items = splitter.push(next.value)
      if (splitter.pending() > 0 && (items.length > 0 || wasPending === 0)) {
        // a new item has begun: it has the whole deadline
        left = deadlineMs
      }
      // the clock does not run while the reader works on these
      for (const item of items) yield item
    }
    if (splitter.pending() > 0) {
      throw new Error(`Heads exchange ended in the middle of a head (${splitter.pending()} bytes left)`)
    }
  } finally {
    stopClock()
    splitter.onEvict = undefined
    splitter.release()
    if (!done) {
      try {
        await iterator.return?.()
      } catch {
        // the error that ended the reading is the one to report
      }
    }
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
