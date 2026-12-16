/**
 * Which connected peers have sent subscriptions this relay could not read.
 *
 * gossipsub learns a peer's subscriptions from the RPCs it sends. On a
 * (re)connect an app sends all of them in one RPC. gossipsub refuses to read
 * an RPC that is over one of its decode bounds (`decodeRpcLimits`, e.g. more
 * than `maxSubscriptions` subscriptions; `RELAY_PUBSUB_MAX_SUBSCRIPTIONS`
 * lowers that one): it drops the whole RPC, logs it at debug level and
 * dispatches nothing. The relay then knows none of the subscriptions in it,
 * and the peer, still subscribed, does not send them again.
 *
 * For deciding whether a database is followed (closing unfollowed databases,
 * `src/services/unfollowed-databases.ts`) "no subscription known" must not be
 * read as "not followed" for such a peer. This module notices those RPCs and
 * keeps the peer marked until it disconnects.
 *
 * How: gossipsub reads each peer's inbound stream in `pipePeerReadStream`.
 * That method is wrapped on the instance, and each RPC that carries
 * subscriptions (a top-level protobuf field 1, found by skipping over the
 * fields without decoding them) is decoded once more with gossipsub's own
 * `decodeRpc`, with its own bounds. If that throws, gossipsub drops it as
 * well, and the peer is marked. RPCs without subscriptions, nearly all of
 * them, are only skipped over.
 */

type PeerIdLike = { toString(): string }

export type UnreadableSubscriptions = {
  /**
   * Connected peers whose subscriptions this relay could not read, and which
   * have not disconnected since.
   */
  peers(): PeerIdLike[]
  /** How many RPCs with subscriptions could not be read, since the start. */
  readonly refused: number
}

const TRACKER = Symbol.for('orbitdb-relay.unreadable-subscriptions')

/**
 * Whether an RPC may carry subscriptions: a top-level field 1, or bytes that
 * cannot be skipped over as protobuf (gossipsub will refuse them too, and
 * what they held is unknown).
 */
export function mayCarrySubscriptions(bytes: Uint8Array): boolean {
  let offset = 0
  const varint = (): number | null => {
    let value = 0
    let shift = 0
    while (offset < bytes.length && shift < 49) {
      const byte = bytes[offset++]
      value += (byte & 0x7f) * 2 ** shift
      if ((byte & 0x80) === 0) return value
      shift += 7
    }
    return null
  }
  while (offset < bytes.length) {
    const key = varint()
    if (key == null) return true
    const field = Math.floor(key / 8)
    if (field === 1) return true
    switch (key & 7) {
      case 0:
        if (varint() == null) return true
        break
      case 1:
        offset += 8
        break
      case 2: {
        const length = varint()
        if (length == null) return true
        offset += length
        break
      }
      case 5:
        offset += 4
        break
      default:
        return true
    }
  }
  return offset !== bytes.length
}

function chunkBytes(chunk: any): Uint8Array | null {
  if (chunk instanceof Uint8Array) return chunk
  if (typeof chunk?.subarray === 'function') {
    const bytes = chunk.subarray()
    return bytes instanceof Uint8Array ? bytes : null
  }
  return null
}

/**
 * Watch a gossipsub instance for RPCs with subscriptions it cannot read.
 * Idempotent: a second call returns the tracker of the first. A pubsub that is
 * not gossipsub (no `pipePeerReadStream` or `decodeRpc`) gets a tracker that
 * never marks a peer.
 *
 * Install it before peers connect: an RPC gossipsub read before is not seen.
 * `src/config/libp2p.ts` does so as gossipsub is created; the replication
 * service calls it again when it starts, for a node built without that.
 *
 * @param pubsub - The node's pubsub service.
 * @param options - `onRefused` is told of each refused RPC and its peer.
 */
export function trackUnreadableSubscriptions(
  pubsub: any,
  options: { onRefused?: (peer: PeerIdLike) => void } = {},
): UnreadableSubscriptions {
  if (pubsub == null || typeof pubsub !== 'object') {
    return { peers: () => [], refused: 0 }
  }
  const existing = pubsub[TRACKER] as UnreadableSubscriptions | undefined
  if (existing != null) return existing

  const marked = new Map<string, PeerIdLike>()
  let refused = 0
  const connected = (id: string): boolean => {
    if (typeof pubsub.getPeers !== 'function') return true
    try {
      return pubsub.getPeers().some((peer: PeerIdLike) => String(peer) === id)
    } catch {
      return true
    }
  }
  const tracker: UnreadableSubscriptions = {
    peers() {
      const out: PeerIdLike[] = []
      for (const [id, peer] of marked) {
        // Forgotten once the peer has gone: what it sends after it comes
        // back is read afresh.
        if (connected(id)) out.push(peer)
        else marked.delete(id)
      }
      return out
    },
    get refused() {
      return refused
    },
  }

  const pipe = pubsub.pipePeerReadStream
  if (typeof pipe === 'function' && typeof pubsub.decodeRpc === 'function') {
    pubsub.pipePeerReadStream = function (peerId: PeerIdLike, source: AsyncIterable<any>, ...rest: any[]) {
      const watched = (async function* () {
        for await (const chunk of source) {
          const bytes = chunkBytes(chunk)
          if (bytes != null && mayCarrySubscriptions(bytes)) {
            try {
              pubsub.decodeRpc(bytes)
            } catch {
              refused++
              marked.set(String(peerId), peerId)
              try {
                options.onRefused?.(peerId)
              } catch {
                // a listener's failure is not the stream's
              }
            }
          }
          yield chunk
        }
      })()
      return pipe.call(this, peerId, watched, ...rest)
    }
  }

  Object.defineProperty(pubsub, TRACKER, { value: tracker, enumerable: false })
  return tracker
}
