import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import * as Block from 'multiformats/block'
import * as dagCbor from '@ipld/dag-cbor'
import { sha256 } from 'multiformats/hashes/sha2'

import { closeRelayServiceNode, createRelayServiceNode } from './lib/relay-replication-harness.mjs'

/**
 * Bitswap's want for a block listened for the block only after the want was
 * sent, and a block that came back in between was dropped
 * (src/services/bitswap-want-race.ts). The relay makes its want list listen
 * first.
 *
 * The cases run against bitswap's own WantList, which @helia/bitswap does not
 * export; it is loaded from its file. The window is made by holding the sends
 * that are in flight, as a peer that connects meanwhile holds them in the
 * relay.
 */

const encode = (value) => Block.encode({ value, codec: dagCbor, hasher: sha256 })

let WantList
let listenBeforeWantIsSent

const quietLog = Object.assign(() => {}, { error: () => {}, trace: () => {} })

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
    ;({ listenBeforeWantIsSent } = await import('../dist/services/bitswap-want-race.js'))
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
    } finally {
      await closeRelayServiceNode(relay)
      await rm(tempRoot, { recursive: true, force: true })
    }
  })
})
