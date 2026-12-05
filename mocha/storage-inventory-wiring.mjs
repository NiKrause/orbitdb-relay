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
 * The inventory is only worth anything if the relay actually fills it while
 * replicating, and if what it recorded is still there after a restart. The
 * unit tests cover the record keeping; this covers the wiring.
 */

async function putImage(client, text) {
  const bytes = uint8ArrayFromString(text)
  const cid = CID.createV1(raw.code, await sha256.digest(bytes))
  await client.ipfs.blockstore.put(cid, bytes)
  return cid.toString()
}

describe('storage inventory, wired into a running relay', function () {
  this.timeout(120000)

  let tempRoot
  const localOrbitDbDir = join(process.cwd(), 'orbitdb')

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'inventory-wiring-'))
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('records a replicated database and its media, and still knows them after a restart', async () => {
    const wsPort = 29400 + Math.floor(Math.random() * 1000)
    const storageDir = join(tempRoot, 'relay')
    let relay = await createRelayServiceNode({ storageDir, wsPort, tcpPort: wsPort - 1 })
    let alice
    let dbAddress
    let imageCid

    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      assert.ok(service.inventory, 'the relay attached an inventory')
      assert.equal(service.inventory.summary().databases, 0, 'starts empty')

      alice = await createClient(join(tempRoot, 'alice'))
      await alice.libp2p.dial(relay.relayAddr)

      const db = await alice.orbitdb.open('inventory-posts', { type: 'events' })
      dbAddress = db.address
      imageCid = await putImage(alice, 'inventory image')
      await db.add({ postId: 'post-1', imageCid })

      // Found over pubsub, so the origin should say so rather than guess.
      await waitFor(() => service.inventory.getDatabase(dbAddress) != null, 60000)
      const record = service.inventory.getDatabase(dbAddress)
      assert.equal(record.address, dbAddress)
      assert.equal(record.origin, 'pubsub')
      assert.ok(record.firstSeenAt, 'first-seen recorded')

      await waitFor(() => service.inventory.getMedia(imageCid)?.pinnedAt != null, 60000)
      assert.equal(service.inventory.getMedia(imageCid).dbAddress, dbAddress)

      await stopClient(alice)
      alice = null
    } finally {
      // Shutdown must flush what is pending; that is the whole durability claim.
      await closeRelayServiceNode(relay)
      relay = null
      if (alice) await stopClient(alice)
    }

    // Same storage directory, new process-equivalent: the blocks were pinned
    // on disk all along, and now the relay can still say what they are.
    const restarted = await createRelayServiceNode({
      storageDir,
      wsPort: wsPort + 2,
      tcpPort: wsPort + 1,
    })
    try {
      const inventory = restarted.libp2p.services.orbitdbReplication.databaseService.inventory
      const record = inventory.getDatabase(dbAddress)
      assert.ok(record, 'the database survived the restart')
      assert.equal(record.origin, 'pubsub', 'and so did where it came from')
      const media = inventory.getMedia(imageCid)
      assert.ok(media, 'the media CID survived the restart')
      assert.ok(media.pinnedAt, 'recorded as pinned, not merely known')
    } finally {
      await closeRelayServiceNode(restarted)
    }
  })

  /**
   * S3: the figures an operator and S4 read. The claim under test is not that
   * the numbers are large, it is that they are *measured* — directory sizes
   * from the relay's own files, pin classes kept apart, and no disk walk on
   * the request itself.
   */
  it('reports measured storage figures on /pinning/stats without scanning per request', async () => {
    const wsPort = 29600 + Math.floor(Math.random() * 1000)
    const storageDir = join(tempRoot, 'stats-relay')
    const relay = await createRelayServiceNode({ storageDir, wsPort, tcpPort: wsPort - 1 })

    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      assert.ok(service.storageUsage, 'the relay attached a usage tracker')

      // The first measurement runs at startup; wait for it rather than
      // triggering one, which is the whole point of the cache.
      await waitFor(() => service.storageUsage.snapshot() != null, 60000)

      const handlers = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()
      const stats = handlers.getStats()

      assert.ok(stats.storage, 'stats carry the storage snapshot')
      assert.equal(stats.storage.directories.blockstore.error, null)
      assert.ok(
        stats.storage.directories.blockstore.bytes > 0,
        'the blockstore has files on disk and they were measured',
      )
      assert.ok(stats.storage.directories.datastore.bytes > 0)
      assert.ok(stats.storage.totalBytes >= stats.storage.directories.blockstore.bytes)
      assert.equal(
        stats.storage.totalBytes,
        ['datastore', 'blockstore', 'orbitdb', 'other'].reduce(
          (sum, key) => sum + (stats.storage.directories[key]?.bytes ?? 0),
          0,
        ),
        'the total is the sum of the four, with nothing counted twice',
      )
      assert.ok(stats.storage.disk.availableBytes > 0, 'disk free was read')
      assert.equal(typeof stats.storage.durationMs, 'number')

      // Four different claims about one relay, reported as four numbers.
      assert.equal(typeof stats.pins.syncHistory, 'number')
      assert.equal(typeof stats.pins.heldOpen, 'number')
      assert.equal(typeof stats.pins.openDatabases, 'number')
      assert.equal(stats.pins.inventoryDatabases, service.inventory.summary().databases)
      assert.ok(stats.pins.heliaPinned >= 0, 'Helia answered its own pin count')
      assert.equal(stats.storage.pins.heliaError, null)
      assert.ok(stats.inventory, 'the inventory summary rides along')

      // A second call must not re-measure: same snapshot, same timestamp.
      const again = handlers.getStats()
      assert.equal(again.storage.measuredAt, stats.storage.measuredAt)

      // And the inventory listings are served from the same records.
      const page = handlers.getInventoryDatabases({ limit: 1 })
      assert.ok(page, 'an inventory is attached, so this is not null')
      assert.equal(typeof page.total, 'number')
      assert.ok(Array.isArray(page.records))
      const media = handlers.getInventoryMedia()
      assert.ok(Array.isArray(media.records))

      // The gauges read the provider the relay wired up, not a hand-built
      // snapshot: this is where relay_storage_inventory_total went missing.
      const { MetricsServer } = await import('../dist/services/metrics.js')
      const text = await new MetricsServer().getMetrics()
      assert.match(
        text,
        new RegExp(`relay_storage_inventory_total\\{kind="databases"\\} ${service.inventory.summary().databases}\\b`),
      )
      assert.match(text, /relay_storage_inventory_total\{kind="pendingWrites"\} \d+/)
      assert.match(text, /relay_storage_bytes\{directory="blockstore"\} [1-9]/)
    } finally {
      await closeRelayServiceNode(relay)
    }
  })
})
