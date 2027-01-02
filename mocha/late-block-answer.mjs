import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import * as Block from 'multiformats/block'
import * as dagCbor from '@ipld/dag-cbor'
import { sha256 } from 'multiformats/hashes/sha2'

import {
  closeRelayServiceNode,
  createHeliaNode,
  createRelayServiceNode,
} from './lib/relay-replication-harness.mjs'

/**
 * An app asks the relay for a block the relay does not hold yet, and gets it
 * once the relay does.
 *
 * Seen in pad: somebody was let into a private project, the relay held the
 * key made for them, and their page never got it. They had opened the project
 * while its entries were still on their way to the relay. Bitswap 4.0.20
 * looks for a wanted block once, and again when Helia announces it; Helia
 * 7.1.0, which the relay was built with, announces a block before it stores
 * it. With a store on disk the second look mostly came late enough to find
 * the block, and about one time in twenty it did not. Then the relay answered
 * no later want of that app for the block either, until it connected anew:
 * the want stays at the relay, marked as looked for.
 *
 * Here storing takes 100 ms, so the look always comes first if the block is
 * announced before it is stored.
 */
describe('a block an app asked for before the relay had it', function () {
  this.timeout(60000)

  let tempRoot
  let relay
  let app

  before(async () => {
    tempRoot = await mkdtemp(join(tmpdir(), 'late-block-answer-'))
    const wsPort = 29592 + Math.floor(Math.random() * 1000)
    relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    app = await createHeliaNode()
    await app.libp2p.dial(relay.relayAddr)
  })

  after(async () => {
    await app?.ipfs.stop().catch(() => {})
    await app?.libp2p.stop().catch(() => {})
    if (relay) await closeRelayServiceNode(relay)
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('reaches the app once the relay has it', async () => {
    const { blockstore } = relay.storage
    const put = blockstore.put
    blockstore.put = async function slowPut(...args) {
      await new Promise((resolve) => setTimeout(resolve, 100))
      return put.apply(this, args)
    }
    const blocks = await Promise.all(
      Array.from({ length: 10 }, (_, n) =>
        Block.encode({ value: { late: n, at: Date.now() }, codec: dagCbor, hasher: sha256 }),
      ),
    )
    const fetched = async (cid) => {
      let length = 0
      for await (const part of app.ipfs.blockstore.get(cid, { signal: AbortSignal.timeout(5000) })) {
        length += part.length
      }
      return length
    }

    const arriving = blocks.map(({ cid }) => fetched(cid).catch(() => 0))
    // Long enough for the wants to have been answered with "don't have".
    await new Promise((resolve) => setTimeout(resolve, 500))
    const { ipfs } = relay.libp2p.services.orbitdbReplication
    for (const { cid, bytes } of blocks) await ipfs.blockstore.put(cid, bytes)

    assert.deepEqual(
      await Promise.all(arriving),
      blocks.map(({ bytes }) => bytes.length),
    )
  })
})
