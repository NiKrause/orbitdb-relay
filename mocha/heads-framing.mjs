import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'

import * as dagCbor from '@ipld/dag-cbor'
import { CID } from 'multiformats/cid'
import { Uint8ArrayList } from 'uint8arraylist'
import { Entry, Identities, KeyStore, MemoryStorage } from '@orbitdb/core'
import Sync from '@orbitdb/core/src/sync.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * OrbitDB (4.0.2 to 4.0.4) sends the heads of a log one after another on the heads
 * exchange, with nothing between them, and reads every stream chunk as exactly
 * one head (orbitdb/orbitdb#1261). The relay hands OrbitDB its heads streams
 * framed: one CBOR item per chunk, however the muxer cut them
 * (src/services/orbitdb-heads-framing.ts).
 *
 * The cases are those of deContact's spec for its patch of @orbitdb/core
 * (NiKrause/deContact#279, src/lib/network/heads-framing.spec.js), run here
 * against OrbitDB's own Sync (4.0.4, which still takes each chunk as one
 * head) with the relay's framing in front of
 * it. Made-up books and people; the entries are OrbitDB's own.
 */

const BOOK = fakeAddress('zdpuAwolkenfabrikExampleBookAaaaaaaaaaaaaaaaaaaaaaa')
const MAX = 4 * 1024 * 1024
const list = (...parts) => new Uint8ArrayList(...parts.map((part) => Uint8Array.from(part)))
const cid = CID.parse('zdpuAsxVFKAoY6z8LnLsUtTKkGB4deEcXmhyAEbwkefaLsXR6')

/** values of every shape an entry is made of, the last one an entry's own */
const values = [
  0,
  23,
  24,
  255,
  65536,
  Number.MAX_SAFE_INTEGER,
  -1,
  -1000,
  1.5,
  true,
  false,
  null,
  '',
  'a text',
  'x'.repeat(300 * 1024),
  new Uint8Array(0),
  new Uint8Array(70000),
  [],
  [1, [2, [3, []]]],
  {},
  { a: 1, b: { c: [cid, cid], d: 'e' } },
  {
    id: 'log',
    payload: { op: 'PUT', key: null, value: 'from A' },
    next: [cid],
    refs: [cid, cid, cid],
    clock: { id: 'abc', time: 3 },
    v: 2,
    key: 'key',
    identity: 'identity',
    sig: 'sig',
  },
]

let framing
const loadFraming = async () => {
  framing ??= await import('../dist/services/orbitdb-heads-framing.js')
}

describe('where the first CBOR item in a list of bytes ends', () => {
  before(loadFraming)

  it('is the length of a whole item', () => {
    for (const value of values) {
      const bytes = dagCbor.encode(value)
      assert.equal(framing.cborItemLength(new Uint8ArrayList(bytes), MAX), bytes.byteLength)
    }
  })

  it('is not known while any part of the item is missing', () => {
    for (const value of values) {
      const bytes = dagCbor.encode(value)
      const step = Math.max(1, Math.floor(bytes.byteLength / 50))
      for (let length = 0; length < bytes.byteLength; length += step) {
        assert.equal(framing.cborItemLength(new Uint8ArrayList(bytes.subarray(0, length)), MAX), undefined)
      }
      assert.equal(framing.cborItemLength(new Uint8ArrayList(bytes.subarray(0, bytes.byteLength - 1)), MAX), undefined)
    }
  })

  it('is the length of the first of several items, also spread over many buffers', () => {
    const first = dagCbor.encode(values.at(-1))
    const second = dagCbor.encode({ a: 1 })
    assert.equal(framing.cborItemLength(new Uint8ArrayList(first, second, first), MAX), first.byteLength)
    const pieces = new Uint8ArrayList()
    for (let i = 0; i < first.byteLength; i += 7) pieces.append(first.subarray(i, i + 7))
    assert.equal(framing.cborItemLength(pieces, MAX), first.byteLength)
  })

  it('reads arguments of 1, 2, 4 and 8 bytes', () => {
    assert.equal(framing.cborItemLength(list([0x18, 0xff]), MAX), 2)
    assert.equal(framing.cborItemLength(list([0x19, 0xff, 0xff]), MAX), 3)
    assert.equal(framing.cborItemLength(list([0x1a, 0xff, 0xff, 0xff, 0xff]), MAX), 5)
    assert.equal(framing.cborItemLength(list([0x1b, 0, 0, 0, 0, 0, 0, 0, 1]), MAX), 9)
    assert.equal(framing.cborItemLength(list([0xf9, 0x3c, 0x00]), MAX), 3)
    assert.equal(framing.cborItemLength(list([0xfb, 0x3f, 0xf8, 0, 0, 0, 0, 0, 0]), MAX), 9)
  })

  it('refuses an item of indefinite length, and a reserved value', () => {
    assert.throws(() => framing.cborItemLength(list([0x9f, 0x01, 0xff]), MAX), /indefinite/)
    assert.throws(() => framing.cborItemLength(list([0x5f, 0x41, 0x00, 0xff]), MAX), /indefinite/)
    assert.throws(() => framing.cborItemLength(list([0x82, 0x01, 0xbf]), MAX), /indefinite/)
    assert.throws(() => framing.cborItemLength(list([0x1c]), MAX), /reserved/)
  })

  it('refuses an item longer than the limit as soon as its header says so', () => {
    // a byte string of 1 MiB, of which only the header has arrived
    assert.throws(() => framing.cborItemLength(list([0x5a, 0x00, 0x10, 0x00, 0x00]), 1024), /longer than 1024 bytes/)
    // a map that announces more pairs than the limit can hold
    assert.throws(() => framing.cborItemLength(list([0xbb, 0, 0, 0, 1, 0, 0, 0, 0]), 1024), /longer than 1024 bytes/)
    const bytes = dagCbor.encode('x'.repeat(1000))
    assert.equal(framing.cborItemLength(new Uint8ArrayList(bytes), bytes.byteLength), bytes.byteLength)
    assert.throws(() => framing.cborItemLength(new Uint8ArrayList(bytes), bytes.byteLength - 1), /longer than/)
  })
})

/** `count` entries of one book, as a log stores them: with hash and bytes; `size`: bytes of text in each */
async function entries(count, size = 0) {
  const keystore = await KeyStore({ storage: await MemoryStorage() })
  const identities = await Identities({ keystore, storage: await MemoryStorage() })
  const identity = await identities.createIdentity({ id: 'example' })
  const made = []
  for (let i = 0; i < count; i++) {
    made.push(await Entry.encode(await Entry.create(identity, BOOK, { op: 'PUT', key: `card-${i}`, value: { i, text: 'x'.repeat(size) } })))
  }
  return made
}

/**
 * OrbitDB's Sync for a book with no heads of its own, on a node that is not
 * there: the handler it registers for the heads exchange is called with a
 * stream that yields `chunks`, as a peer's dial would. With `framed`, the
 * handler is registered the way the relay's libp2p facade registers it.
 *
 * @param {Uint8Array[]} chunks what the stream hands its reader, piece by piece
 * @returns {Promise<{ synced: string[], errors: string[] }>} the hashes handed to onSynced, and what Sync reported
 */
async function received(chunks, { framed = true } = {}) {
  let handler
  const nothing = () => {}
  const pubsub = {
    addEventListener: nothing,
    removeEventListener: nothing,
    subscribe: async () => {},
    unsubscribe: async () => {},
    getSubscribers: () => [],
    publish: async () => {},
  }
  const libp2p = {
    // OrbitDB 4.0.4 starts Sync only on a started node
    status: 'started',
    services: { pubsub },
    handle: async (protocol, registered) => {
      handler = framed ? framing.withOrbitdbHeadsFraming(protocol, registered) : registered
    },
    unhandle: async () => {},
    addEventListener: nothing,
    removeEventListener: nothing,
    dialProtocol: async () => {
      throw new Error('nobody to dial')
    },
  }
  const log = { id: BOOK, heads: async () => [], has: async () => false, storage: { get: async () => undefined }, encryption: {} }
  const synced = []
  const errors = []
  const sync = await Sync({ ipfs: { libp2p }, log, onSynced: async (entry) => synced.push(entry.hash) })
  sync.events.on('error', (error) => errors.push(error.message))
  const stream = {
    send: nothing,
    close: async () => {},
    async *[Symbol.asyncIterator]() {
      yield* chunks
    },
  }
  await handler(stream, { remotePeer: { toString: () => 'peer-a' } })
  await sync.stop()
  return { synced, errors }
}

const joined = (...parts) => new Uint8ArrayList(...parts).subarray()

describe("OrbitDB's heads exchange, framed by the relay", () => {
  before(loadFraming)

  it('takes one head from one chunk, as before', async () => {
    const [head] = await entries(1)
    assert.deepEqual(await received([head.bytes]), { synced: [head.hash], errors: [] })
  })

  it('takes every head of a chunk that holds several: a book two people wrote into before they heard of each other', async () => {
    const heads = await entries(4)
    const chunk = joined(...heads.map((head) => head.bytes))
    // OrbitDB 4.0.4 alone takes none of them
    const unframed = await received([chunk], { framed: false })
    assert.deepEqual(unframed.synced, [])
    assert.match(unframed.errors.join('\n'), /too many terminals/)
    assert.deepEqual(await received([chunk]), { synced: heads.map((head) => head.hash), errors: [] })
  })

  it('takes a head that arrives in several chunks: a card with a photo', async () => {
    const [large] = await entries(1, 300 * 1024)
    const chunks = []
    for (let at = 0; at < large.bytes.byteLength; at += 64 * 1024) chunks.push(large.bytes.subarray(at, at + 64 * 1024))
    assert.ok(chunks.length > 4)
    // OrbitDB 4.0.4 alone fails on the first piece
    const unframed = await received(chunks, { framed: false })
    assert.deepEqual(unframed.synced, [])
    assert.match(unframed.errors.join('\n'), /not enough data for type/)
    assert.deepEqual(await received(chunks), { synced: [large.hash], errors: [] })
  })

  it('takes heads however the chunks cut them: the end of one and the start of the next in one chunk', async () => {
    const heads = await entries(3)
    const all = joined(...heads.map((head) => head.bytes))
    const first = heads[0].bytes.byteLength
    const chunks = [all.subarray(0, first - 5), all.subarray(first - 5, first + 9), all.subarray(first + 9)]
    assert.deepEqual(await received(chunks), { synced: heads.map((head) => head.hash), errors: [] })
  })

  it('reports a stream that ends in the middle of a head, and keeps what came whole before it', async () => {
    const [whole, cut] = await entries(2)
    const result = await received([whole.bytes, cut.bytes.subarray(0, cut.bytes.byteLength - 1)])
    assert.deepEqual(result.synced, [whole.hash])
    assert.deepEqual(result.errors, [`Heads exchange ended in the middle of a head (${cut.bytes.byteLength - 1} bytes left)`])
  })
})

describe('which streams the relay frames', () => {
  before(loadFraming)

  const streamOf = (chunks, extra = {}) => ({
    ...extra,
    async *[Symbol.asyncIterator]() {
      yield* chunks
    },
  })
  const read = async (stream) => {
    const out = []
    for await (const chunk of stream) out.push(chunk.subarray())
    return out
  }

  it('frames a heads stream once, and keeps it the same object', async () => {
    const heads = await entries(2)
    const stream = streamOf([joined(...heads.map((head) => head.bytes))])
    assert.equal(framing.frameOrbitdbHeadsStream(stream), stream)
    const framedOnce = stream[Symbol.asyncIterator]
    assert.equal(framing.frameOrbitdbHeadsStream(stream), stream)
    assert.equal(stream[Symbol.asyncIterator], framedOnce, 'not wrapped a second time')
    assert.deepEqual(await read(stream), heads.map((head) => head.bytes))
  })

  it('limits heads streams per connection, and leaves other protocols alone', () => {
    const limits = framing.withOrbitdbHeadsStreamLimits('/orbitdb/heads/orbitdb/zdpuA', { runOnLimitedConnection: true })
    assert.deepEqual(limits, {
      runOnLimitedConnection: true,
      maxInboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
      maxOutboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
    })
    const other = { runOnLimitedConnection: true }
    assert.equal(framing.withOrbitdbHeadsStreamLimits('/ipfs/bitswap/1.2.0', other), other)
  })

  it('leaves handlers and dialled streams of other protocols alone', async () => {
    const handler = async () => {}
    assert.equal(framing.withOrbitdbHeadsFraming('/ipfs/bitswap/1.2.0', handler), handler)
    assert.notEqual(framing.withOrbitdbHeadsFraming('/orbitdb/heads/orbitdb/zdpuA', handler), handler)

    const heads = await entries(2)
    const chunk = joined(...heads.map((head) => head.bytes))
    const other = framing.frameDialedOrbitdbHeadsStream(streamOf([chunk], { protocol: '/ipfs/id/1.0.0' }), ['/ipfs/id/1.0.0'])
    assert.equal((await read(other)).length, 1)
    const dialled = framing.frameDialedOrbitdbHeadsStream(streamOf([chunk], { protocol: '/orbitdb/heads/orbitdb/zdpuA' }), ['/orbitdb/heads/orbitdb/zdpuA'])
    assert.equal((await read(dialled)).length, 2)
  })
})

describe('what reading heads costs', () => {
  before(loadFraming)

  /** `bytes` cut into pieces of `size` */
  const pieces = (bytes, size) => {
    const out = []
    for (let at = 0; at < bytes.byteLength; at += size) out.push(bytes.subarray(at, at + size))
    return out
  }
  const itemsOf = async (chunks, maxLength) => {
    const out = []
    for await (const item of framing.cborItems((async function* () { yield* chunks })(), maxLength)) out.push(item)
    return out
  }

  it('is linear in the bytes received: a head of the largest size, in pieces of 1 KiB, well under a second', async () => {
    // an array of as many zeros as fit into the limit: one header, then one byte per item
    const bytes = new Uint8Array(MAX)
    const count = MAX - 5
    bytes.set([0x9a, (count >>> 24) & 0xff, (count >>> 16) & 0xff, (count >>> 8) & 0xff, count & 0xff])
    const chunks = pieces(bytes, 1024)
    const started = performance.now()
    const items = await itemsOf(chunks)
    const elapsed = performance.now() - started
    assert.equal(items.length, 1)
    assert.equal(items[0].byteLength, MAX)
    assert.ok(elapsed < 1000, `took ${Math.round(elapsed)} ms`)
  })

  it('is linear in the bytes received: many heads, in pieces of 1 KiB', async () => {
    const one = dagCbor.encode(values.at(-1))
    const all = new Uint8ArrayList()
    for (let i = 0; i < 20000; i++) all.append(one)
    const chunks = pieces(all.subarray(), 1024)
    const started = performance.now()
    const items = await itemsOf(chunks)
    const elapsed = performance.now() - started
    assert.equal(items.length, 20000)
    assert.ok(elapsed < 1000, `took ${Math.round(elapsed)} ms`)
  })

  it('is linear in the bytes received: a head of the largest size, in pieces of 16 bytes', async () => {
    const bytes = new Uint8Array(MAX)
    const count = MAX - 5
    bytes.set([0x9a, (count >>> 24) & 0xff, (count >>> 16) & 0xff, (count >>> 8) & 0xff, count & 0xff])
    const splitter = new framing.CborItemSplitter()
    const started = performance.now()
    let items = []
    try {
      for (let at = 0; at < bytes.byteLength; at += 16) items = items.concat(splitter.push(bytes.subarray(at, at + 16)))
    } finally {
      splitter.release()
    }
    const elapsed = performance.now() - started
    assert.equal(items.length, 1)
    assert.ok(elapsed < 1000, `took ${Math.round(elapsed)} ms`)
  })

  it('is linear in the bytes received: many heads in one chunk', async () => {
    const one = dagCbor.encode(values.at(-1))
    const all = new Uint8ArrayList()
    for (let i = 0; i < 20000; i++) all.append(one)
    const started = performance.now()
    const items = await itemsOf([all.subarray()])
    const elapsed = performance.now() - started
    assert.equal(items.length, 20000)
    assert.ok(elapsed < 1000, `took ${Math.round(elapsed)} ms`)
  })

  it('gives its buffer back when a stream ends, whole or cut', async () => {
    const before = framing.bufferedHeadBytesInUse()
    const [head] = await entries(1, 300 * 1024)
    await itemsOf(pieces(head.bytes, 64 * 1024))
    assert.equal(framing.bufferedHeadBytesInUse(), before)
    await assert.rejects(itemsOf([head.bytes.subarray(0, 100 * 1024)]), /ended in the middle of a head/)
    assert.equal(framing.bufferedHeadBytesInUse(), before)
  })

  /** a byte string that announces `length` bytes, cut one byte short of its end */
  const unfinished = (length) => {
    const header = Uint8Array.from([0x5a, (length >>> 24) & 0xff, (length >>> 16) & 0xff, (length >>> 8) & 0xff, length & 0xff])
    return [header, new Uint8Array(length - 1)]
  }
  const complete = (length) => dagCbor.encode(new Uint8Array(length))

  const held = []
  /** a splitter of `peer` that holds an unfinished head of `length` bytes */
  const holding = (peer, length) => {
    const splitter = new framing.CborItemSplitter(MAX, { peer })
    held.push(splitter)
    splitter.push(unfinished(length))
    return splitter
  }
  const releaseHeld = () => {
    for (const splitter of held.splice(0)) splitter.release()
  }
  const assertNothingHeld = () => {
    assert.equal(framing.bufferedHeadBytesInUse(), 0)
    assert.equal(framing.freeHeadBytesInUse(), 0)
    assert.equal(framing.peersHoldingHeadBytes(), 0)
    assert.equal(framing.streamsHoldingHeadBytes(), 0)
  }

  it("keeps one peer within its share, and out of another peer's way", () => {
    try {
      for (let i = 0; i < 4; i++) holding('peer-a', MAX - 5)
      assert.ok(framing.bufferedHeadBytesOfPeer('peer-a') > framing.MAX_BUFFERED_HEAD_BYTES_PER_PEER - 1024)
      assert.throws(() => holding('peer-a', 1024 * 1024), /buffers of this peer are full/)
      const small = new framing.CborItemSplitter(MAX, { peer: 'peer-b' })
      held.push(small)
      assert.equal(small.push(complete(200)).length, 1)
      const large = new framing.CborItemSplitter(MAX, { peer: 'peer-b' })
      held.push(large)
      assert.equal(large.push(complete(2 * 1024 * 1024)).length, 1)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('makes the peer that holds the most of a full shared pool give way, not the one asking', () => {
    try {
      const evicted = []
      for (const peer of ['peer-a', 'peer-c', 'peer-d', 'peer-e']) {
        for (let i = 0; i < 4; i++) {
          const splitter = holding(peer, MAX - 5)
          splitter.onEvict = (error) => evicted.push({ peer, error })
        }
      }
      // a large head from a peer that holds nothing gets in: one of the others gives way
      const photo = new framing.CborItemSplitter(MAX, { peer: 'peer-f' })
      held.push(photo)
      assert.equal(photo.push(complete(2 * 1024 * 1024)).length, 1)
      assert.equal(evicted.length, 1)
      assert.match(evicted[0].error.message, /gave way to another peer/)
      const victim = held.find((splitter) => splitter.capacity() === 0 && splitter !== photo)
      assert.throws(() => victim.push(new Uint8Array(1)), /gave way/)
      assert.ok(framing.bufferedHeadBytesInUse() <= framing.MAX_BUFFERED_HEAD_BYTES)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('refuses a peer that already holds as much of a full pool as any other', () => {
    try {
      for (const peer of ['peer-a', 'peer-c', 'peer-d', 'peer-e']) for (let i = 0; i < 4; i++) holding(peer, MAX - 5)
      // peer-a holds the most already: it cannot push the others out
      const more = new framing.CborItemSplitter(MAX, { peer: 'peer-a' })
      held.push(more)
      assert.throws(() => more.push(unfinished(2 * 1024 * 1024)), /full/)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('does not make a peer give way to one that would then hold as much', () => {
    // a stream whose buffer holds exactly `shared` bytes of the shared pool
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const two = 2 * 1024 * 1024
    try {
      for (let p = 1; p <= 15; p++) for (let i = 0; i < 2; i++) sharedOf(`peer-${p}`, two)
      sharedOf('peer-16', two)
      sharedOf('peer-r', two)
      assert.equal(framing.bufferedHeadBytesInUse(), framing.MAX_BUFFERED_HEAD_BYTES)
      // peer-r would hold 4 MiB, as much as the largest holders: nobody gives way
      assert.throws(() => sharedOf('peer-r', two), /full/)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('takes the biggest stream of the peer that holds the most', () => {
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const mib = 1024 * 1024
    try {
      // peer-most holds 5 MiB in three streams, peer-middle 2 MiB, the rest 1 MiB each
      // the peer holding the most comes last, so that it is not simply the first one met
      for (let p = 0; p < 57; p++) sharedOf(`peer-one-${p}`, mib)
      const middle = [sharedOf('peer-middle', mib), sharedOf('peer-middle', mib)]
      const others = [sharedOf('peer-most', mib), sharedOf('peer-most', mib)]
      const biggest = sharedOf('peer-most', 3 * mib)
      assert.equal(framing.bufferedHeadBytesInUse(), framing.MAX_BUFFERED_HEAD_BYTES)
      const newcomer = new framing.CborItemSplitter(MAX, { peer: 'peer-new' })
      held.push(newcomer)
      newcomer.push(unfinished(mib))
      assert.equal(biggest.capacity(), 0, 'the biggest stream of the peer holding the most gave way')
      for (const splitter of [...others, ...middle]) assert.ok(splitter.capacity() > 0)
      assert.equal(held.filter((splitter) => splitter.capacity() === 0).length, 1, 'one stream gave way')
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('takes a second stream of the same peer when one is not enough, never the same one twice', () => {
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const mib = 1024 * 1024
    try {
      for (let p = 0; p < 55; p++) sharedOf(`peer-one-${p}`, mib)
      const a = [sharedOf('peer-a', 3 * mib), sharedOf('peer-a', 3 * mib), sharedOf('peer-a', 3 * mib)]
      assert.equal(framing.bufferedHeadBytesInUse(), framing.MAX_BUFFERED_HEAD_BYTES)
      // more than the biggest stream of peer-a, which still holds the most after one gave way
      const request = new framing.CborItemSplitter(MAX, { peer: 'peer-new' })
      held.push(request)
      const [header, body] = unfinished(3.5 * mib + framing.FREE_BYTES_PER_STREAM - 4)
      request.push(new Uint8ArrayList(header, body).subarray())
      assert.equal(a.filter((splitter) => splitter.capacity() === 0).length, 2, 'two streams of peer-a gave way')
      assert.ok(framing.bufferedHeadBytesInUse() <= framing.MAX_BUFFERED_HEAD_BYTES)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('chooses the second stream to give way by what each peer holds after the first', () => {
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const mib = 1024 * 1024
    try {
      for (let p = 0; p < 56; p++) sharedOf(`peer-one-${p}`, mib)
      sharedOf('peer-half', mib / 2)
      // peer-a holds 4 MiB, peer-b 3.5 MiB
      const aBig = sharedOf('peer-a', 3 * mib)
      const aSmall = sharedOf('peer-a', mib)
      const bBig = sharedOf('peer-b', 2 * mib)
      const bSmall = sharedOf('peer-b', 1.5 * mib)
      assert.equal(framing.bufferedHeadBytesInUse(), framing.MAX_BUFFERED_HEAD_BYTES)
      const request = new framing.CborItemSplitter(MAX, { peer: 'peer-new' })
      held.push(request)
      const [header, body] = unfinished(3.25 * mib + framing.FREE_BYTES_PER_STREAM - 4)
      request.push(new Uint8ArrayList(header, body).subarray())
      // after peer-a's 3 MiB stream, peer-b holds the most: its biggest stream goes next
      assert.equal(aBig.capacity(), 0)
      assert.equal(bBig.capacity(), 0)
      assert.ok(aSmall.capacity() > 0, "peer-a's small stream stays")
      assert.ok(bSmall.capacity() > 0)
      assert.ok(framing.bufferedHeadBytesInUse() <= framing.MAX_BUFFERED_HEAD_BYTES)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('takes no stream away for a request it refuses all the same', () => {
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const two = 2 * 1024 * 1024
    const evicted = []
    try {
      // the shared pool full, peer-r holding as much as it may push for
      for (let p = 1; p <= 15; p++) for (let i = 0; i < 2; i++) sharedOf(`peer-${p}`, two)
      sharedOf('peer-16', two)
      sharedOf('peer-r', two)
      // the pool of small buffers full too, of peers that hold more of it than peer-r
      const perStream = framing.FREE_BYTES_PER_STREAM
      const left = (framing.MAX_FREE_HEAD_BYTES - framing.freeHeadBytesInUse()) / perStream
      for (let i = 0; i < left; i++) holding(`peer-small-${i % 4}`, perStream - 4).onEvict = (e) => evicted.push(e)
      assert.equal(framing.freeHeadBytesInUse(), framing.MAX_FREE_HEAD_BYTES)
      const streams = framing.streamsHoldingHeadBytes()
      // one chunk that needs both pools; the shared one refuses it, so nobody gives way in the other
      const request = new framing.CborItemSplitter(MAX, { peer: 'peer-r' })
      held.push(request)
      const [header, body] = unfinished(two + perStream - 4)
      assert.throws(() => request.push(new Uint8ArrayList(header, body).subarray()), /full/)
      assert.deepEqual(evicted, [])
      assert.equal(framing.streamsHoldingHeadBytes(), streams)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('aborts a framed stream that gives way to another peer', async () => {
    const sharedOf = (peer, shared) => holding(peer, shared + framing.FREE_BYTES_PER_STREAM - 4)
    const mib = 1024 * 1024
    let aborted
    let endSource
    const ended = new Promise((resolve) => (endSource = resolve))
    const stream = {
      abort: (error) => {
        aborted = error
        endSource()
      },
      async *[Symbol.asyncIterator]() {
        yield* unfinished(4 * mib - framing.FREE_BYTES_PER_STREAM)
        await ended
      },
    }
    framing.frameOrbitdbHeadsStream(stream, { peer: 'peer-framed' })
    const reading = (async () => { for await (const _ of stream) {} })()
    try {
      await delay(20)
      // the others hold less than the framed stream's peer
      for (let p = 0; p < 20; p++) sharedOf(`peer-fill-${p}`, 3 * mib)
      const newcomer = new framing.CborItemSplitter(MAX, { peer: 'peer-new' })
      held.push(newcomer)
      newcomer.push(unfinished(2 * mib))
      await assert.rejects(reading, /gave way/)
      assert.match(aborted.message, /gave way/)
    } finally {
      releaseHeld()
      endSource()
    }
    assertNothingHeld()
  })

  it('counts the first bytes of every stream in a pool of their own, with the same fairness', () => {
    // as many small unfinished heads as the pool of small buffers takes, from four peers
    const perStream = framing.FREE_BYTES_PER_STREAM
    const streams = framing.MAX_FREE_HEAD_BYTES / perStream
    try {
      for (let i = 0; i < streams; i++) holding(`peer-${i % 4}`, perStream - 4)
      assert.equal(framing.freeHeadBytesInUse(), framing.MAX_FREE_HEAD_BYTES)
      assert.equal(framing.bufferedHeadBytesInUse(), 0)
      // a small head from somebody else still gets in, and one stream of theirs gives way
      const newcomer = new framing.CborItemSplitter(MAX, { peer: 'peer-new' })
      held.push(newcomer)
      assert.equal(newcomer.push(complete(200)).length, 1)
      assert.ok(framing.freeHeadBytesInUse() <= framing.MAX_FREE_HEAD_BYTES)
    } finally {
      releaseHeld()
    }
    assertNothingHeld()
  })

  it('ends a stream whose head does not arrive in time, and gives back what it held at once', async () => {
    let endSource
    const ended = new Promise((resolve) => (endSource = resolve))
    const source = (async function* () {
      yield unfinished(1024 * 1024)
      await ended
    })()
    let deadline
    let heldAtDeadline
    const onDeadline = (error) => {
      deadline = error
      heldAtDeadline = framing.bufferedHeadBytesOfPeer('peer-slow')
      endSource()
    }
    const reading = (async () => {
      for await (const _ of framing.cborItems(source, { peer: 'peer-slow', deadlineMs: 50, onDeadline })) {
        // nothing completes
      }
    })()
    await assert.rejects(reading, /did not arrive within 50 ms/)
    assert.match(deadline.message, /did not arrive/)
    assert.equal(heldAtDeadline, 0)
    assertNothingHeld()
  })

  it('does not hand on a head that completes after its deadline', async () => {
    const [header, body] = unfinished(1000)
    let resume
    const late = new Promise((resolve) => (resume = resolve))
    const source = (async function* () {
      yield header
      await late
      // the rest arrives, but too late
      yield body
      yield Uint8Array.of(0)
    })()
    const got = []
    const reading = (async () => {
      for await (const item of framing.cborItems(source, { deadlineMs: 30, onDeadline: () => resume() })) got.push(item)
    })()
    await assert.rejects(reading, /did not arrive/)
    assert.deepEqual(got, [])
  })

  it('aborts a framed stream whose head does not arrive in time', async () => {
    let aborted
    let endSource
    const ended = new Promise((resolve) => (endSource = resolve))
    const stream = {
      abort: (error) => {
        aborted = error
        endSource()
      },
      async *[Symbol.asyncIterator]() {
        yield unfinished(1000)[0]
        await ended
      },
    }
    framing.frameOrbitdbHeadsStream(stream, { deadlineMs: 50 })
    await assert.rejects((async () => { for await (const _ of stream) {} })(), /did not arrive/)
    assert.match(aborted.message, /did not arrive/)
  })

  it("does not count the reader's time against the next head", async () => {
    // head 1 and the first byte of head 2 in one chunk; the reader takes longer
    // over head 1 than the deadline, and the rest of head 2 is there at once
    const first = complete(100)
    const second = complete(200)
    const source = (async function* () {
      yield new Uint8ArrayList(first, second.subarray(0, 1)).subarray()
      yield second.subarray(1)
    })()
    const got = []
    for await (const item of framing.cborItems(source, { deadlineMs: 50 })) {
      got.push(item)
      await delay(150)
    }
    assert.deepEqual(got.map((b) => Buffer.from(b)), [Buffer.from(first), Buffer.from(second)])
  })

  it('gives each head its own deadline', async () => {
    // each head takes 0.6 of the deadline to arrive; the second begins in the chunk that ends the first
    const first = complete(100)
    const second = complete(100)
    const source = (async function* () {
      yield first.subarray(0, 50)
      await delay(60)
      yield new Uint8ArrayList(first.subarray(50), second.subarray(0, 50)).subarray()
      await delay(60)
      yield second.subarray(50)
    })()
    const got = []
    for await (const item of framing.cborItems(source, { deadlineMs: 100 })) got.push(item)
    assert.deepEqual(got.map((b) => Buffer.from(b)), [Buffer.from(first), Buffer.from(second)])
  })

  it('lets a stream that holds only complete heads wait as long as it likes', async () => {
    const one = complete(100)
    const source = (async function* () {
      yield one
      await delay(150)
      yield one
    })()
    const got = []
    for await (const item of framing.cborItems(source, { deadlineMs: 50 })) got.push(item)
    assert.equal(got.length, 2)
  })

  it('stops the clock when the source fails in the middle of a head', async () => {
    let called = false
    const source = (async function* () {
      yield unfinished(1000)[0]
      throw new Error('connection lost')
    })()
    await assert.rejects(
      (async () => { for await (const _ of framing.cborItems(source, { deadlineMs: 50, onDeadline: () => (called = true) })) {} })(),
      /connection lost/,
    )
    await delay(120)
    assert.equal(called, false)
  })

  it('counts every wait for the same head together', async () => {
    // four waits of 40 ms, each under the deadline of 100 ms, together over it
    const [header, body] = unfinished(4000)
    const source = (async function* () {
      yield header
      for (let at = 0; at < 3; at++) {
        await delay(40)
        yield body.subarray(at * 1000, (at + 1) * 1000)
      }
      await delay(40)
      yield body.subarray(3000)
    })()
    await assert.rejects((async () => { for await (const _ of framing.cborItems(source, { deadlineMs: 100 })) {} })(), /did not arrive/)
  })

  it('closes the source when the reader stops early', async () => {
    let closed = false
    const source = (async function* () {
      try {
        yield complete(100)
        yield complete(100)
      } finally {
        closed = true
      }
    })()
    for await (const _ of framing.cborItems(source)) break
    assert.equal(closed, true)
  })

  it('reports why the reading ended, not a failure to close the source', async () => {
    const source = {
      [Symbol.asyncIterator]() {
        let sent = false
        return {
          next: async () => (sent ? { done: true, value: undefined } : ((sent = true), { done: false, value: Uint8Array.of(0x9f) })),
          return: async () => {
            throw new Error('could not close')
          },
        }
      },
    }
    await assert.rejects((async () => { for await (const _ of framing.cborItems(source)) {} })(), /indefinite length/)
  })

  it('stops the clock when the reader stops early', async () => {
    let called = false
    const source = (async function* () {
      yield complete(100)
      yield unfinished(1000)[0]
      await delay(1000)
    })()
    for await (const _ of framing.cborItems(source, { deadlineMs: 50, onDeadline: () => (called = true) })) break
    await delay(120)
    assert.equal(called, false)
  })

  it('gives back what a large head held once it is complete, while the stream stays open', async () => {
    const big = complete(3 * 1024 * 1024)
    const small = complete(10)
    let release
    const later = new Promise((resolve) => (release = resolve))
    const source = (async function* () {
      yield* pieces(big, 64 * 1024)
      await later
      yield small
    })()
    const iterator = framing.cborItems(source, { peer: 'peer-big' })[Symbol.asyncIterator]()
    assert.equal((await iterator.next()).value.byteLength, big.byteLength)
    assert.equal(framing.bufferedHeadBytesOfPeer('peer-big'), 0)
    assert.equal(framing.bufferedHeadBytesInUse(), 0)
    release()
    assert.equal((await iterator.next()).value.byteLength, small.byteLength)
    assert.equal((await iterator.next()).done, true)
  })

  it('compacts its buffer and still hands on every head byte for byte', () => {
    // heads of 300 and 20000 bytes in pieces that end inside them: what is left
    // of a piece is moved to the front of the buffer again and again
    const heads = []
    for (let i = 0; i < 50; i++) {
      const size = i % 5 === 4 ? 20000 : 300
      heads.push(dagCbor.encode({ i, bytes: Uint8Array.from({ length: size - 40 }, (_, k) => (i * 31 + k) & 0xff), list: [i, -i, i / 2] }))
    }
    const all = new Uint8ArrayList(...heads).subarray()
    for (const size of [200, 7, 1000]) {
      const splitter = new framing.CborItemSplitter(MAX, { peer: `peer-compact-${size}` })
      const got = []
      try {
        for (const piece of pieces(all, size)) got.push(...splitter.push(piece))
        assert.ok(splitter.stats.compactions > 0, `pieces of ${size}: the buffer was compacted`)
      } finally {
        splitter.release()
      }
      assert.equal(got.length, heads.length, `pieces of ${size}`)
      for (let i = 0; i < heads.length; i++) assert.ok(Buffer.from(got[i]).equals(Buffer.from(heads[i])), `pieces of ${size}: head ${i}`)
    }
    assertNothingHeld()
  })

  it('shrinks its buffer once three quarters are unused, to twice what is pending', () => {
    const splitter = new framing.CborItemSplitter(MAX, { peer: 'peer-shrink' })
    try {
      // a complete head of 3 MiB and the first 200 KiB of the next, in one chunk
      const next = unfinished(300 * 1024)
      const startOfNext = new Uint8ArrayList(next[0], next[1].subarray(0, 200 * 1024 - 5)).subarray()
      splitter.push(new Uint8ArrayList(complete(3 * 1024 * 1024), startOfNext).subarray())
      assert.equal(splitter.pending(), 200 * 1024)
      assert.equal(splitter.capacity(), 2 * 200 * 1024)
    } finally {
      splitter.release()
    }
    const keeps = new framing.CborItemSplitter(MAX, { peer: 'peer-shrink' })
    try {
      // 1 MiB pending of a buffer of 2.5 MiB: more than a quarter is in use, so it stays
      const next = unfinished(2 * 1024 * 1024)
      const startOfNext = new Uint8ArrayList(next[0], next[1].subarray(0, 1024 * 1024 - 5)).subarray()
      const chunk = new Uint8ArrayList(complete(1.5 * 1024 * 1024), startOfNext).subarray()
      keeps.push(chunk)
      assert.equal(keeps.pending(), 1024 * 1024)
      assert.equal(keeps.capacity(), chunk.byteLength)
    } finally {
      keeps.release()
    }
    assertNothingHeld()
  })

  it('hands on exactly the heads it was sent, however they are cut', async () => {
    const cid = CID.parse('zdpuAsxVFKAoY6z8LnLsUtTKkGB4deEcXmhyAEbwkefaLsXR6')
    const heads = [
      ...(await entries(6)).map((head) => head.bytes),
      ...(await entries(3, 20 * 1024)).map((head) => head.bytes),
      dagCbor.encode({ link: cid, bytes: Uint8Array.from({ length: 300 }, (_, i) => (i * 7 + 1) & 0xff), text: 'é'.repeat(100), list: [1, -2, 3.5, null, true] }),
    ]
    // enough of them, back to back, that the buffer is compacted many times
    const sent = []
    for (let round = 0; round < 8; round++) sent.push(...heads)
    const all = new Uint8ArrayList(...sent).subarray()
    const check = async (chunks, label) => {
      const items = await itemsOf(chunks)
      assert.equal(items.length, sent.length, label)
      for (let i = 0; i < sent.length; i++) assert.deepEqual(items[i], sent[i], `${label}: head ${i}`)
    }
    for (const size of [1, 7, 1000]) await check(pieces(all, size), `pieces of ${size}`)
    // every point at which two heads can be cut in two
    const two = new Uint8ArrayList(heads[0], heads.at(-1)).subarray()
    for (let at = 1; at < two.byteLength; at++) {
      const items = await itemsOf([two.subarray(0, at), two.subarray(at)])
      assert.deepEqual(items, [heads[0], heads.at(-1)], `cut at ${at}`)
    }
  })
})

describe("the relay's libp2p facade and heads streams", () => {
  let service
  before(async () => {
    await loadFraming()
    service = await import('../dist/services/orbitdb-replication-service.js')
  })

  const HEADS = '/orbitdb/heads/orbitdb/zdpuAexample'
  const stream = () => ({ protocol: HEADS, async *[Symbol.asyncIterator]() {} })

  it('registers heads handlers framed and with stream limits, and frames the heads streams it dials', async () => {
    const registered = []
    const opened = stream()
    const components = {
      events: new EventTarget(),
      registrar: { handle: async (protocol, handler, options) => registered.push({ protocol, handler, options }) },
      connectionManager: {
        openConnection: async () => ({ remotePeer: { toString: () => 'peer-x' }, newStream: async () => opened }),
      },
    }
    const facade = service.createLibp2pServiceFacade(components)
    const handler = async () => {}
    await facade.handle(HEADS, handler, { runOnLimitedConnection: true })
    await facade.handle('/other/1.0.0', handler, { runOnLimitedConnection: true })
    assert.deepEqual(registered[0].options, {
      runOnLimitedConnection: true,
      maxInboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
      maxOutboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
    })
    assert.notEqual(registered[0].handler, handler, 'framed')
    assert.deepEqual(registered[1].options, { runOnLimitedConnection: true })
    assert.equal(registered[1].handler, handler)

    const before = opened[Symbol.asyncIterator]
    assert.equal(await facade.dialProtocol('peer-x', HEADS), opened)
    assert.notEqual(opened[Symbol.asyncIterator], before, 'framed')
  })

  it('charges what heads streams hold to the remote peer, received and dialled', async () => {
    let release
    const later = new Promise((resolve) => (release = resolve))
    const unfinishedStream = () => ({
      protocol: HEADS,
      async *[Symbol.asyncIterator]() {
        // a byte string of 1 MiB, of which half has arrived
        yield Uint8Array.of(0x5a, 0x00, 0x10, 0x00, 0x00)
        yield new Uint8Array(512 * 1024)
        await later
      },
    })
    const registered = []
    const dialled = unfinishedStream()
    const components = {
      events: new EventTarget(),
      registrar: { handle: async (protocol, handler) => registered.push(handler) },
      connectionManager: {
        openConnection: async () => ({ remotePeer: { toString: () => 'peer-dialled' }, newStream: async () => dialled }),
      },
    }
    const facade = service.createLibp2pServiceFacade(components)
    const readOn = (stream) => {
      const iterator = stream[Symbol.asyncIterator]()
      return { started: iterator.next(), iterator }
    }
    let received
    await facade.handle(HEADS, async (stream) => {
      received = readOn(stream)
    })
    const inbound = unfinishedStream()
    await registered[0](inbound, { remotePeer: { toString: () => 'peer-received' } })
    const outbound = readOn(await facade.dialProtocol('peer-dialled', HEADS))
    await delay(20)
    assert.ok(framing.bufferedHeadBytesOfPeer('peer-received') >= 512 * 1024)
    assert.ok(framing.bufferedHeadBytesOfPeer('peer-dialled') >= 512 * 1024)
    release()
    await Promise.allSettled([received.started, outbound.started])
    await received.iterator.return?.()
    await outbound.iterator.return?.()
    assert.equal(framing.bufferedHeadBytesOfPeer('peer-received'), 0)
    assert.equal(framing.bufferedHeadBytesOfPeer('peer-dialled'), 0)
  })

  it('answers a heads protocol of a database it knows with stream limits', () => {
    const registrar = {
      getProtocols: () => [],
      getHandler: () => {
        throw Object.assign(new Error('unhandled'), { name: 'UnhandledProtocolError' })
      },
    }
    const databaseService = { getKnownHeadsProtocols: () => [HEADS], isKnownHeadsProtocol: (protocol) => protocol === HEADS }
    const restore = service.installOnDemandOrbitdbHeadsSupport(registrar, databaseService)
    try {
      assert.deepEqual(registrar.getHandler(HEADS).options, {
        runOnLimitedConnection: true,
        maxInboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
        maxOutboundStreams: framing.HEADS_STREAMS_PER_CONNECTION,
      })
    } finally {
      restore()
    }
  })
})
