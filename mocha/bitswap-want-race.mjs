import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import * as Block from 'multiformats/block'
import * as dagCbor from '@ipld/dag-cbor'
import { sha256 } from 'multiformats/hashes/sha2'
import { generateKeyPair } from '@libp2p/crypto/keys'
import { peerIdFromPrivateKey } from '@libp2p/peer-id'
import { CID } from 'multiformats/cid'
import { toString as uint8ArrayToString } from 'uint8arrays/to-string'

import { closeRelayServiceNode, createRelayServiceNode } from './lib/relay-replication-harness.mjs'

/**
 * Bitswap's want for a block listened for the block only after the want was
 * sent, and a block that came back in between was dropped
 * (src/services/bitswap-want-race.ts). The relay makes its want list listen
 * first. It also sends to each peer by itself, and sends a new peer what was
 * wanted while it was being given the list.
 *
 * The cases run against bitswap's own WantList, which @helia/bitswap does not
 * export; it is loaded from its file. The window is made by holding the sends
 * that are in flight, as a peer that connects meanwhile holds them in the
 * relay.
 */

const encode = (value) => Block.encode({ value, codec: dagCbor, hasher: sha256 })

let WantList
let cidToPrefix
let listenBeforeWantIsSent
let sendToEachPeerByItself
let sendLateWantsToNewPeer

const quietLog = Object.assign(() => {}, { error: () => {}, trace: () => {} })

async function waitUntil(check, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs
  while (!check()) {
    if (Date.now() > deadline) assert.fail(`timed out after ${timeoutMs}ms`)
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

function createWantList() {
  return new WantList(
    {
      network: new EventTarget(),
      logger: { forComponent: () => quietLog },
      getHasher: async () => sha256,
    },
    { sendWantlistDebounce: 1 },
  )
}

/**
 * Ask `wantList` for `block` while sends are in flight, and let the block
 * arrive before they are done.
 *
 * @returns what the want gave, or the error it ended with
 */
async function wantWhileSendsAreInFlight(wantList, block, wantType = 'block') {
  let finishSends
  wantList.sendingMessages = { promise: new Promise((resolve) => (finishSends = resolve)) }
  const want = (wantType === 'block'
    ? wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(1500) })
    : wantList.addEntry(block.cid, { wantType: 'WantHave', signal: AbortSignal.timeout(1500) })
  ).then((answer) => answer, (error) => error)

  // A peer answers the whole wantlist it was given on connecting.
  await new Promise((resolve) => setImmediate(resolve))
  const detail = { sender: 'peer', cid: block.cid, block: block.bytes }
  wantList.safeDispatchEvent('block', { detail })
  wantList.safeDispatchEvent('presence', { detail: { ...detail, has: true } })

  finishSends()
  return await want
}

describe('the relay bitswap want list', function () {
  this.timeout(30000)

  before(async () => {
    ;({ WantList } = await import(
      new URL('../node_modules/@helia/bitswap/dist/src/want-list.js', import.meta.url).href
    ))
    ;({ cidToPrefix } = await import(
      new URL('../node_modules/@helia/bitswap/dist/src/utils/cid-prefix.js', import.meta.url).href
    ))
    ;({ listenBeforeWantIsSent, sendToEachPeerByItself, sendLateWantsToNewPeer } = await import(
      '../dist/services/bitswap-want-race.js'
    ))
  })

  it('loses a block that arrives before the want listens, as bitswap ships it', async () => {
    const block = await encode({ arrives: 'early' })
    const answer = await wantWhileSendsAreInFlight(createWantList(), block)
    assert.ok(answer instanceof Error, 'the want gave a block')
    assert.equal(answer.message, 'Want was aborted')
  })

  it('takes a block that arrives before the want was sent', async () => {
    const block = await encode({ arrives: 'early' })
    const wantList = createWantList()
    assert.equal(listenBeforeWantIsSent(wantList), true)
    const answer = await wantWhileSendsAreInFlight(wantList, block)
    assert.ok(!(answer instanceof Error), answer?.message)
    assert.deepEqual(answer.block, block.bytes)
    assert.ok(answer.cid.equals(block.cid))
  })

  it('takes a presence that arrives before the want was sent', async () => {
    const block = await encode({ arrives: 'early', want: 'have' })
    const wantList = createWantList()
    listenBeforeWantIsSent(wantList)
    const answer = await wantWhileSendsAreInFlight(wantList, block, 'presence')
    assert.ok(!(answer instanceof Error), answer?.message)
    assert.equal(answer.has, true)
  })

  it('still ends a want when its signal does, and cancels it', async () => {
    const block = await encode({ arrives: 'never' })
    const wantList = createWantList()
    listenBeforeWantIsSent(wantList)
    const answer = await wantList
      .wantBlock(block.cid, { signal: AbortSignal.timeout(200) })
      .then((value) => value, (error) => error)
    assert.ok(answer instanceof Error)
    assert.equal(answer.message, 'Want was aborted')
    assert.equal(answer.name, 'AbortError')
    const entry = [...wantList.wants.values()].find(({ cid }) => cid.equals(block.cid))
    assert.equal(entry?.cancel, true)
    assert.equal(wantList.listenerCount?.('block') ?? 0, 0, 'a listener was left behind')
  })

  it('takes the block of a want sent the ordinary way', async () => {
    const block = await encode({ arrives: 'after the send' })
    const wantList = createWantList()
    listenBeforeWantIsSent(wantList)
    const want = wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(1500) })
    await new Promise((resolve) => setTimeout(resolve, 20))
    wantList.safeDispatchEvent('block', { detail: { sender: 'peer', cid: block.cid, block: block.bytes } })
    assert.deepEqual((await want).block, block.bytes)
  })

  /**
   * A want list with one connected peer; `sends` records what it was sent:
   * the CIDs it wants (`keys`) and those it cancels (`cancels`).
   */
  const createWantListWithPeer = async () => {
    const sends = []
    const network = new EventTarget()
    network.sendMessage = async (peerId, message) => {
      const entries = [...message.wantlist.values()]
      sends.push({
        peerId,
        keys: entries.filter((entry) => entry.cancel !== true).map((entry) => keyOf(CID.decode(entry.cid))),
        cancels: entries.filter((entry) => entry.cancel === true).map((entry) => keyOf(CID.decode(entry.cid))),
      })
    }
    const wantList = new WantList(
      {
        network,
        logger: { forComponent: () => quietLog },
        getHasher: async () => sha256,
      },
      { sendWantlistDebounce: 1 },
    )
    const peer = peerIdFromPrivateKey(await generateKeyPair('Ed25519'))
    await wantList.peerConnected(peer)
    return { wantList, peer, sends }
  }

  const keyOf = (cid) => uint8ArrayToString(cid.multihash.bytes, 'base64')

  /** The peer's answer: the block, as bitswap's network hands it over. */
  const blockArrives = (wantList, peer, block) =>
    wantList.receiveMessage(
      { remotePeer: peer },
      {
        blocks: [{ prefix: cidToPrefix(block.cid), data: block.bytes }],
        blockPresences: [],
      },
    )

  const settle = (promise) => promise.then((value) => value, (error) => error)

  describe('a want that comes in just after its block arrived', () => {
    // The relay asks for the same block from several places at once: the
    // fast lane, the sync and the on-demand heads exchange all open the same
    // access controller (#66). Helia's `get` looks in the local blockstore
    // first and asks bitswap only when the block is not there. A `get` whose
    // look came back empty while the block was on its way reaches the want
    // list after the block has arrived and before the `get` that received it
    // has stored it. Its want then waits for a block that has come and gone:
    //
    //   - within bitswap's debounce, the arrival has marked the entry
    //     `cancel`, the new want reuses it, and `sendMessages` skips it and
    //     deletes it, so the want is never sent;
    //   - after that, the want is sent again, but the peer that sent the block
    //     does not send it again within its `doNotResendBlockWindow` (5 s),
    //     and nothing asks it later.
    //
    // Either way the want ends with its signal, which for OrbitDB's access
    // controller is 30 s: `LoadBlockFailedError`, "Want was aborted", and the
    // relay's sync of the database fails (pad CI run 50658843047, block
    // `bafyreiczo…`, which the fast lane had held 103 ms after first sight).

    /**
     * One want answered by the peer, then a second want for the same block
     * `afterMs` later. The peer does not send the block again: that is its
     * `doNotResendBlockWindow`.
     */
    const secondWantAfter = async (wantList, peer, sends, block, afterMs) => {
      const first = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(3000) }))
      await waitUntil(() => sends.some(({ keys }) => keys.includes(keyOf(block.cid))))
      // The synchronous part of `receiveMessage` dispatches the block and
      // marks the entry `cancel`; the rest is the debounced send.
      const arrived = blockArrives(wantList, peer, block)
      if (afterMs > 0) {
        await arrived
        await new Promise((resolve) => setTimeout(resolve, afterMs))
      }
      const second = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(1500) }))
      await arrived
      return { first: await first, second: await second }
    }

    it('loses it, as bitswap ships it', async () => {
      const block = await encode({ arrives: 'once', ships: 'as is' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      const { first, second } = await secondWantAfter(wantList, peer, sends, block, 0)
      assert.deepEqual(first.block, block.bytes)
      assert.ok(second instanceof Error, 'the second want got a block')
      assert.equal(second.message, 'Want was aborted')
      // Never sent: the second want rode on the cancelled entry.
      const sent = sends.filter(({ keys }) => keys.includes(keyOf(block.cid)))
      assert.equal(sent.length, 1)
    })

    it('is answered with that block while the entry is still cancelled', async () => {
      const block = await encode({ arrives: 'once', want: 'at once' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const { first, second } = await secondWantAfter(wantList, peer, sends, block, 0)
      assert.deepEqual(first.block, block.bytes)
      assert.ok(!(second instanceof Error), second?.message)
      assert.deepEqual(second.block, block.bytes)
      assert.ok(second.cid.equals(block.cid))
      assert.ok(peer.equals(second.connection.remotePeer), 'the block is not credited to the peer that sent it')
    })

    it('is answered with that block after the entry is gone', async () => {
      const block = await encode({ arrives: 'once', want: 'a moment later' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const { second } = await secondWantAfter(wantList, peer, sends, block, 50)
      assert.ok(!(second instanceof Error), second?.message)
      assert.deepEqual(second.block, block.bytes)
    })

    it('is answered with a presence for a want-have', async () => {
      const block = await encode({ arrives: 'once', want: 'have' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const first = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(3000) }))
      await waitUntil(() => sends.some(({ keys }) => keys.includes(keyOf(block.cid))))
      const arrived = blockArrives(wantList, peer, block)
      const have = await settle(
        wantList.addEntry(block.cid, { wantType: 'WantHave', signal: AbortSignal.timeout(1500) }),
      )
      await arrived
      await first
      assert.ok(!(have instanceof Error), have?.message)
      assert.equal(have.has, true)
      assert.ok(peer.equals(have.sender))
    })

    it('keeps no block it did not want', async () => {
      // A peer cannot put a block in front of a want it has not seen yet.
      const block = await encode({ arrives: 'unasked' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      await blockArrives(wantList, peer, block)
      const want = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(300) }))
      await waitUntil(() => sends.some(({ keys }) => keys.includes(keyOf(block.cid))))
      const answer = await want
      assert.ok(answer instanceof Error, 'a block nobody wanted answered a later want')
      assert.equal(answer.message, 'Want was aborted')
    })
  })

  describe('a want that ends unanswered', () => {
    // Bitswap never sends a cancel (`sendMessages` skips every entry marked
    // `cancel`), so the peer keeps the want. A stock Helia peer that answered
    // "don't have" marks it `haveBlock: false` and does not look for the block
    // again until one is put in its blockstore, and Helia's `put` announces
    // the block before it stores it, so that look misses as well. Every later
    // want of the relay for the block then meets the old one and is ignored,
    // although the peer has the block (`failed-sync-retry.mjs`).

    const sentWith = (sends, field, block) => sends.filter((send) => send[field].includes(keyOf(block.cid)))

    it('stays wanted at the peer, as bitswap ships it', async () => {
      const block = await encode({ answered: 'never', ships: 'as is' })
      const { wantList, sends } = await createWantListWithPeer()
      const answer = await settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(100) }))
      assert.equal(answer.message, 'Want was aborted')
      await new Promise((resolve) => setTimeout(resolve, 50))
      assert.equal(sentWith(sends, 'keys', block).length, 1)
      assert.equal(sentWith(sends, 'cancels', block).length, 0)
    })

    it('is cancelled at the peer it was sent to', async () => {
      const block = await encode({ answered: 'never', want: 'cancelled' })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const answer = await settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(100) }))
      assert.equal(answer.message, 'Want was aborted')
      await waitUntil(() => sentWith(sends, 'cancels', block).length > 0)
      const [cancel] = sentWith(sends, 'cancels', block)
      assert.ok(peer.equals(cancel.peerId))
      assert.equal(sentWith(sends, 'keys', block).length, 1)
    })

    it('stays wanted at the peer while another want for the block waits', async () => {
      const block = await encode({ answered: 'later', wants: 2 })
      const { wantList, peer, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const later = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(3000) }))
      const sooner = await settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(100) }))
      assert.equal(sooner.message, 'Want was aborted')
      await new Promise((resolve) => setTimeout(resolve, 50))
      assert.equal(sentWith(sends, 'cancels', block).length, 0, 'the want was cancelled while another waited')
      const entry = [...wantList.wants.values()].find(({ cid }) => cid.equals(block.cid))
      assert.equal(entry?.cancel, false)
      await blockArrives(wantList, peer, block)
      const answer = await later
      assert.ok(!(answer instanceof Error), answer?.message)
      assert.deepEqual(answer.block, block.bytes)
    })

    it('is wanted again when a want comes in just after it was cancelled', async () => {
      const block = await encode({ answered: 'never', want: 'again' })
      const { wantList, sends } = await createWantListWithPeer()
      listenBeforeWantIsSent(wantList)
      const first = await settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(100) }))
      assert.equal(first.message, 'Want was aborted')
      // Before the debounced send has deleted the cancelled entry.
      const again = settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(1000) }))
      await waitUntil(() => sentWith(sends, 'keys', block).length === 2)
      const entry = [...wantList.wants.values()].find(({ cid }) => cid.equals(block.cid))
      assert.equal(entry?.cancel, false)
      assert.equal((await again).message, 'Want was aborted')
    })
  })

  /**
   * A want list over a network whose sends the test holds: `send(peer)` is
   * awaited before a message counts as sent. `told(peer, block)` is what the
   * peer was sent for the block, in order; `started(peer)` how many sends to
   * it have begun.
   */
  const createWantListOver = (send) => {
    const sent = []
    const begun = []
    const network = new EventTarget()
    network.sendMessage = async (peerId, message) => {
      begun.push(String(peerId))
      const entries = [...message.wantlist.values()]
      await send(peerId)
      for (const entry of entries) {
        sent.push({
          peer: String(peerId),
          key: keyOf(CID.decode(entry.cid)),
          what: entry.cancel === true ? 'cancel' : 'want',
        })
      }
    }
    const wantList = new WantList(
      { network, logger: { forComponent: () => quietLog }, getHasher: async () => sha256 },
      { sendWantlistDebounce: 1 },
    )
    return {
      wantList,
      told: (peer, block) =>
        sent.filter(({ peer: to, key }) => to === String(peer) && key === keyOf(block.cid)).map(({ what }) => what),
      started: (peer) => begun.filter((to) => to === String(peer)).length,
    }
  }

  const newPeer = async () => peerIdFromPrivateKey(await generateKeyPair('Ed25519'))
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
  const want = (wantList, block, ms = 5000) =>
    settle(wantList.wantBlock(block.cid, { signal: AbortSignal.timeout(ms) }))

  /** A promise the test settles itself. */
  const gate = () => {
    const held = {}
    held.promise = new Promise((resolve, reject) => Object.assign(held, { open: resolve, fail: reject }))
    held.promise.catch(() => {})
    return held
  }

  const correct = (wantList) => {
    assert.equal(listenBeforeWantIsSent(wantList), true)
    assert.equal(sendToEachPeerByItself(wantList), true)
    assert.equal(sendLateWantsToNewPeer(wantList), true)
  }

  describe('a want that comes up while a new peer is being given the list', () => {
    // `peerConnected` enters the peer among the peers only once the list is
    // through: `sendMessages` did not know it yet, and nothing sent it the
    // want afterwards.

    /** `later` is wanted while `alice` is being sent the list with `first`. */
    const wantDuringConnect = async (prepare) => {
      const [first, later, alice] = [await encode({ want: 'first' }), await encode({ want: 'later' }), await newPeer()]
      const listIsThrough = gate()
      const { wantList, told } = createWantListOver(() => listIsThrough.promise)
      prepare(wantList)
      want(wantList, first)
      await pause(20)
      const connected = wantList.peerConnected(alice)
      want(wantList, later)
      await pause(20)
      listIsThrough.open()
      await connected
      return { wantList, told, alice, first, later }
    }

    it('never reaches that peer, as bitswap ships it', async () => {
      const { told, alice, first, later } = await wantDuringConnect(() => {})
      await pause(300)
      assert.deepEqual(told(alice, first), ['want'])
      assert.deepEqual(told(alice, later), [])
    })

    it('is sent to it afterwards', async () => {
      const { told, alice, first, later } = await wantDuringConnect(correct)
      await waitUntil(() => told(alice, later).length > 0)
      await pause(50)
      assert.deepEqual(told(alice, first), ['want'], 'the list was sent again')
      assert.deepEqual(told(alice, later), ['want'])
    })

    it('is sent to it for a block that was given up meanwhile, too', async () => {
      const [block, alice] = [await encode({ given: 'up' }), await newPeer()]
      const listIsThrough = gate()
      const { wantList, told } = createWantListOver(() => listIsThrough.promise)
      correct(wantList)
      const first = want(wantList, block, 60)
      await pause(20)
      const connected = wantList.peerConnected(alice)
      assert.equal((await first).message, 'Want was aborted')
      await pause(20)
      listIsThrough.open()
      await connected
      want(wantList, block)
      await waitUntil(() => told(alice, block).length === 2)
      assert.deepEqual(told(alice, block), ['want', 'want'])
    })
  })

  describe('a peer that no longer answers', () => {
    // `sendMessagesDebounced` waited until the sends in flight were through to
    // every peer: a send to a peer that is gone without a goodbye ends after
    // 10 s, and until then no other peer was asked for anything.

    const createWithSilentPeer = async (prepare) => {
      const [silent, bob, before, after] = [
        await newPeer(),
        await newPeer(),
        await encode({ want: 'before' }),
        await encode({ want: 'after' }),
      ]
      const answers = gate()
      const { wantList, told, started } = createWantListOver(async (peer) => {
        if (silent.equals(peer)) await answers.promise
      })
      prepare(wantList)
      await wantList.peerConnected(silent)
      await wantList.peerConnected(bob)
      want(wantList, before)
      await waitUntil(() => told(bob, before).length === 1)
      return { wantList, told, started, answers, silent, bob, before, after }
    }

    it('holds back every want from the others, as bitswap ships it', async () => {
      const { wantList, told, answers, bob, after } = await createWithSilentPeer(() => {})
      want(wantList, after)
      await pause(300)
      assert.deepEqual(told(bob, after), [])
      // Until the send to the silent peer has ended.
      answers.open()
      await waitUntil(() => told(bob, after).length === 1)
    })

    it('holds back no want from the others', async () => {
      const { wantList, told, bob, before, after } = await createWithSilentPeer(correct)
      want(wantList, after)
      await waitUntil(() => told(bob, after).length > 0, 300)
      await pause(50)
      assert.deepEqual([told(bob, before), told(bob, after)], [['want'], ['want']])
    })

    it('is sent to once at a time, however many wants come up', async () => {
      // bitswap's network sends to 50 peers at a time: a send per want would
      // let one silent peer take all of the places, and hold back the others
      // again.
      const { wantList, told, started, bob, silent } = await createWithSilentPeer(correct)
      const blocks = await Promise.all(Array.from({ length: 60 }, (_, i) => encode({ want: i })))
      for (const block of blocks) {
        want(wantList, block)
        await waitUntil(() => told(bob, block).length === 1)
      }
      assert.equal(started(silent), 1)
    })

    it('gets what came up meanwhile once it answers, each want once', async () => {
      const { wantList, told, answers, silent, before, after } = await createWithSilentPeer(correct)
      want(wantList, after)
      await pause(50)
      assert.deepEqual([told(silent, before), told(silent, after)], [[], []])
      answers.open()
      await waitUntil(() => told(silent, after).length > 0)
      await pause(50)
      assert.deepEqual([told(silent, before), told(silent, after)], [['want'], ['want']])
    })

    it('is told of a want given up on its way there, after the want', async () => {
      const { wantList, told, started, answers, silent, after } = await createWithSilentPeer(correct)
      answers.open()
      await pause(20)
      const held = gate()
      wantList.network.sendMessage = ((sendMessage) => async (peer, message) => {
        const isWant = [...message.wantlist.values()].some(({ cancel }) => !cancel)
        if (isWant && silent.equals(peer)) await held.promise
        return await sendMessage(peer, message)
      })(wantList.network.sendMessage)
      assert.equal((await want(wantList, after, 50)).message, 'Want was aborted')
      await pause(50)
      assert.deepEqual(told(silent, after), [], 'the cancel went ahead of the want')
      held.open()
      await waitUntil(() => told(silent, after).length === 2)
      assert.deepEqual(told(silent, after), ['want', 'cancel'])
      assert.equal(started(silent), 3)
    })

    it('is sent a want that could not be sent with the next one', async () => {
      const [peer, first, next] = [await newPeer(), await encode({ sent: 'no' }), await encode({ sent: 'yes' })]
      let reachable = false
      const { wantList, told, started } = createWantListOver(async () => {
        if (!reachable) throw new Error('no stream')
      })
      correct(wantList)
      await wantList.peerConnected(peer)
      want(wantList, first)
      await waitUntil(() => started(peer) === 1)
      await pause(100)
      assert.equal(started(peer), 1, 'tried again with nothing new to send')
      reachable = true
      want(wantList, next)
      await waitUntil(() => told(peer, next).length === 1)
      assert.deepEqual([told(peer, first), told(peer, next)], [['want'], ['want']])
    })
  })

  it('leaves alone a want list that sends to each peer by itself already', () => {
    // As deContact's pnpm patch of bitswap makes it.
    const patched = {
      async sendMessagesDebounced() {
        clearTimeout(this.sendMessagesTimeout)
      },
      async sendMessages() {
        await Promise.all([])
      },
      async peerConnected(peerId) {
        const sentWants = new Set()
        await this.network.sendMessage(peerId, {})
        this.peers.set(peerId, sentWants)
        await this.sendMessagesDebounced()
      },
    }
    const { sendMessagesDebounced, sendMessages, peerConnected } = patched
    assert.equal(sendToEachPeerByItself(patched), false)
    assert.equal(sendLateWantsToNewPeer(patched), false)
    assert.deepEqual(patched, { sendMessagesDebounced, sendMessages, peerConnected })
    assert.equal(sendToEachPeerByItself(null), false)
    assert.equal(sendLateWantsToNewPeer(null), false)
  })

  it('leaves alone a want list that listens before it sends', () => {
    const addEntry = async function addEntry() {
      // listens, then sends
    }
    const wantList = { addEntry }
    assert.equal(listenBeforeWantIsSent(wantList), false)
    assert.equal(wantList.addEntry, addEntry)
    assert.equal(listenBeforeWantIsSent(null), false)
  })

  it('is what the relay runs', async () => {
    const tempRoot = await mkdtemp(join(tmpdir(), 'bitswap-want-race-'))
    const wsPort = 28592 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    try {
      const broker = relay.libp2p.services.orbitdbReplication.ipfs.blockBrokers.find(
        (candidate) => candidate.name === 'bitswap',
      )
      const wantList = broker.bitswap.wantList
      assert.notEqual(wantList.addEntry, WantList.prototype.addEntry)
      assert.equal(listenBeforeWantIsSent(wantList), true, 'replaced once, and only once')
      const { sendMessages, sendMessagesDebounced, peerConnected } = wantList
      assert.notEqual(sendMessages, WantList.prototype.sendMessages)
      assert.notEqual(sendMessagesDebounced, WantList.prototype.sendMessagesDebounced)
      assert.notEqual(peerConnected, WantList.prototype.peerConnected)
      assert.equal(sendToEachPeerByItself(wantList), true)
      assert.equal(sendLateWantsToNewPeer(wantList), true)
      assert.equal(wantList.sendMessages, sendMessages)
      assert.equal(wantList.peerConnected, peerConnected, 'replaced once, and only once')
    } finally {
      await closeRelayServiceNode(relay)
      await rm(tempRoot, { recursive: true, force: true })
    }
  })
})
