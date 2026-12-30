import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import * as raw from 'multiformats/codecs/raw'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'

import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * OrbitDB emits `update` only for the head it was handed. The entries a join
 * pulls in behind that head, by walking `next`, are added to the log without
 * an event. A client that writes offline and connects later hands the relay
 * one head for the whole batch, so media in any entry but the newest was never
 * seen, never pinned, and never attributed to its database.
 */

async function putImage(client, text) {
  const bytes = uint8ArrayFromString(text)
  const cid = CID.createV1(raw.code, await sha256.digest(bytes))
  await client.ipfs.blockstore.put(cid, bytes)
  return cid.toString()
}

describe('media in entries a join brings in behind the head', function () {
  this.timeout(120000)

  let tempRoot
  const localOrbitDbDir = join(process.cwd(), 'orbitdb')

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'joined-media-'))
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('pins media from a non-head entry written before the client connected', async () => {
    const wsPort = 30400 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    let alice

    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService

      alice = await createClient(join(tempRoot, 'alice'))
      const db = await alice.orbitdb.open('joined-media-posts', { type: 'events' })
      const dbAddress = db.address
      const imageCid = await putImage(alice, 'image in a non-head entry')

      // Both written offline: y2 is the head, y1 only reachable through y2.next.
      await db.add({ postId: 'y1', imageCid })
      await db.add({ postId: 'y2', post: 'no media' })

      await alice.libp2p.dial(relay.relayAddr)

      // The relay has the database, i.e. it received and joined the head...
      await waitFor(() => service.inventory.getDatabase(dbAddress) != null, 60000)

      // ...and the media of the entry behind it is pinned and attributed.
      await waitFor(() => service.inventory.getMedia(imageCid)?.pinnedAt != null, 60000)
      const media = service.inventory.getMedia(imageCid)
      assert.equal(media.dbAddress, dbAddress)
      assert.ok(media.dbAddresses.includes(dbAddress), 'listed among its referrers')
      assert.ok(service.pinnedImageCids.has(imageCid), 'pinned by the relay itself')
    } finally {
      if (alice) await stopClient(alice)
      await closeRelayServiceNode(relay)
    }
  })
})
