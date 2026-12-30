import assert from 'node:assert/strict'
import { mkdtemp, rm, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { OrbitDBAccessController } from '@orbitdb/core'
import { CID } from 'multiformats/cid'
import { base58btc } from 'multiformats/bases/base58'
import { sha256 } from 'multiformats/hashes/sha2'
import * as raw from 'multiformats/codecs/raw'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'

import { normalizeDatabaseAddress } from '../dist/services/operator-jobs.js'
import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * S7, the operator part: unpin one database, then GC, each with a dry run, a
 * job id and an audit record. The claims under test are the ones that make
 * deleting safe: a dry run changes nothing, what another kept database uses
 * stays (the access-controller block, shared media), and a removed database
 * is not taken in again by the next app that subscribes.
 */

async function putImage(client, text) {
  const bytes = uint8ArrayFromString(text)
  const cid = CID.createV1(raw.code, await sha256.digest(bytes))
  await client.ipfs.blockstore.put(cid, bytes)
  return cid
}

async function entryHashes(db) {
  const hashes = []
  for await (const entry of db.log.iterator()) hashes.push(entry.hash)
  return hashes
}

const entryCid = (hash) => CID.parse(hash, base58btc)

async function finished(jobs, job) {
  await waitFor(() => ['done', 'failed'].includes(jobs.job(job.id)?.status), 60000)
  const result = jobs.job(job.id)
  assert.equal(result.status, 'done', `job ${result.kind} failed: ${result.error}`)
  return result.result
}

async function exists(path) {
  try {
    await stat(path)
    return true
  } catch {
    return false
  }
}

const caller = { via: 'loopback', remoteAddress: '127.0.0.1', forwardedFor: null }

describe('operator removal and GC (S7)', function () {
  this.timeout(180000)

  let tempRoot
  const localOrbitDbDir = join(process.cwd(), 'orbitdb')

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'operator-jobs-'))
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('reads an address in any of its spellings', () => {
    const hash = 'zdpuAqtridizEJnSHCu7MMHoY3FsnpuDWLB5734dVsZxLMSRm'
    assert.equal(normalizeDatabaseAddress(`/orbitdb/${hash}`), `/orbitdb/${hash}`)
    assert.equal(normalizeDatabaseAddress(`/orbitdb/${hash}/name`), `/orbitdb/${hash}`)
    assert.equal(normalizeDatabaseAddress(hash), `/orbitdb/${hash}`)
    assert.equal(normalizeDatabaseAddress('../../etc'), null)
    assert.equal(normalizeDatabaseAddress('/orbitdb/notacid'), null)
  })

  it('unpins one database and GC frees only what nothing else uses', async () => {
    const wsPort = 31400 + Math.floor(Math.random() * 1000)
    const storageDir = join(tempRoot, 'relay')
    const relay = await createRelayServiceNode({ storageDir, wsPort, tcpPort: wsPort - 1 })
    let alice
    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      const handlers = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()
      const jobs = handlers.operatorJobs()
      const pins = service.ipfs.pins
      const blocks = relay.storage.blockstore

      alice = await createClient(join(tempRoot, 'alice'))

      // Two databases by the same writer, so they share one `/ipfs/`
      // access-controller block. X refers to a shared image and its own one.
      // Y refers to the shared image in an entry that is not its head, and
      // both are written before the relay sees them: the relay learns media
      // from update events, OrbitDB emits one only for the head of what it
      // joins, so the relay's inventory may never learn that Y refers to the
      // shared image. Removing X must keep it all the same.
      const shared = await putImage(alice, 'shared image')
      const onlyX = await putImage(alice, 'image only in X')
      const dbX = await alice.orbitdb.open('operator-x', { type: 'events' })
      const dbY = await alice.orbitdb.open('operator-y', { type: 'events' })
      await dbX.add({ post: 'x1', mediaIds: [shared.toString(), onlyX.toString()] })
      await dbY.add({ post: 'y1', imageCid: shared.toString() })
      await dbY.add({ post: 'y2, no media' })

      await alice.libp2p.dial(relay.relayAddr)
      await waitFor(() => service.isHeldOpen(dbX.address) && service.isHeldOpen(dbY.address), 60000)
      await waitFor(async () => (await pins.isPinned(shared)) && (await pins.isPinned(onlyX)), 60000)
      const hashesX = await entryHashes(dbX)
      await waitFor(async () => {
        for (const hash of hashesX) if (!(await pins.isPinned(entryCid(hash)))) return false
        return true
      }, 60000)
      const acBlock = (await service.readLocalManifest(dbX.address)).accessController
      assert.equal((await service.readLocalManifest(dbY.address)).accessController, acBlock, 'Y shares X\u2019s access-controller block')
      if (!service.inventory.getMedia(shared.toString()).dbAddresses.includes(dbY.address)) {
        console.log('      (the inventory does not know that Y refers to the shared image: the case that matters)')
      }

      // --- Dry run: a report, and not one thing changed.
      const dry = await finished(jobs, jobs.unpinDatabase(dbX.address, { dryRun: true, caller }))
      assert.equal(dry.entries, 1)
      assert.equal(dry.media.unpin, 1, JSON.stringify(dry.media))
      assert.equal(dry.media.kept.otherReferrers, 1, 'Y\u2019s entries were read, not only the inventory')
      assert.equal(dry.media.databasesRead, 1)
      assert.equal(dry.accessControllerBlock.shared, true)
      assert.ok(dry.estimatedBytes > 0)
      assert.equal(service.removedDatabases.has(dbX.address), false)
      assert.equal(service.isHeldOpen(dbX.address), true)
      for (const hash of hashesX) assert.equal(await pins.isPinned(entryCid(hash)), true)
      assert.equal(await pins.isPinned(onlyX), true)

      // --- The unpin.
      const unpinned = await finished(jobs, jobs.unpinDatabase(dbX.address, { dryRun: false, caller }))
      assert.equal(unpinned.unpinned.entries, 1)
      assert.equal(unpinned.unpinned.manifests, 1)
      assert.equal(unpinned.unpinned.media, 1)
      assert.ok(unpinned.gcCandidates >= 3, JSON.stringify(unpinned))
      assert.equal(service.removedDatabases.has(dbX.address), true)
      assert.equal(service.isHeldOpen(dbX.address), false, 'closed although Alice still follows it')
      for (const hash of hashesX) assert.equal(await pins.isPinned(entryCid(hash)), false)
      assert.equal(await pins.isPinned(onlyX), false)
      assert.equal(await pins.isPinned(shared), true, 'Y still refers to the shared image')
      assert.equal(service.inventory.getDatabase(dbX.address), null)
      assert.equal(service.inventory.getMedia(onlyX.toString()), null)
      assert.ok(!(service.inventory.getMedia(shared.toString())?.dbAddresses ?? []).includes(dbX.address))
      // Unpinned is not deleted yet.
      assert.equal(await blocks.has(entryCid(hashesX[0])), true)

      // --- Not taken in again.
      const sync = await handlers.syncDatabase(dbX.address)
      assert.equal(sync.refused, 'database-removed')
      await dbX.add({ post: 'x2 after the removal' })
      await new Promise((r) => setTimeout(r, 3000))
      assert.equal(service.isHeldOpen(dbX.address), false)

      // --- GC dry run: the bytes, and nothing deleted.
      const gcDry = await finished(jobs, jobs.gc({ dryRun: true, caller }))
      assert.ok(gcDry.blocks.deleted >= 3, JSON.stringify(gcDry))
      assert.ok(gcDry.freedBytes > 0)
      assert.equal(gcDry.directories.deleted, 1)
      assert.equal(await blocks.has(entryCid(hashesX[0])), true)

      // --- GC.
      const gc = await finished(jobs, jobs.gc({ dryRun: false, caller }))
      assert.equal(gc.blocks.deleted, gcDry.blocks.deleted)
      for (const hash of hashesX) assert.equal(await blocks.has(entryCid(hash)), false)
      assert.equal(await blocks.has(entryCid(dbX.address.slice('/orbitdb/'.length))), false, 'manifest gone')
      assert.equal(await blocks.has(onlyX), false)
      assert.equal(await blocks.has(shared), true)
      assert.equal(
        await blocks.has(entryCid(acBlock.slice('/ipfs/'.length))),
        true,
        'the shared access-controller block stays',
      )
      assert.equal(await exists(join(storageDir, 'orbitdb', dbX.address)), false, 'OrbitDB directory gone')
      assert.equal(await exists(join(storageDir, 'orbitdb', dbY.address)), true)

      // Y is untouched and still replicates.
      const heldY = service.pinnedOpenDatabases.get(dbY.address)
      await dbY.add({ post: 'y3' })
      await waitFor(async () => (await heldY.all()).length === 3, 60000)

      // A second GC finds nothing left.
      const again = await finished(jobs, jobs.gc({ dryRun: false, caller }))
      assert.equal(again.freedBytes, 0)

      // --- Audit: every job, as asked and as finished.
      const audit = []
      for await (const { value } of relay.storage.datastore.query({ prefix: '/le-space/relay/operator/audit' })) {
        audit.push(JSON.parse(Buffer.from(value).toString('utf8')))
      }
      assert.equal(audit.length, 5)
      assert.ok(audit.every((record) => record.status === 'done' && record.caller.via === 'loopback'))

      // --- Readmitted, it may come back.
      await finished(jobs, jobs.readmitDatabase(dbX.address, { caller }))
      assert.equal(service.removedDatabases.has(dbX.address), false)
    } finally {
      if (alice) await stopClient(alice)
      await closeRelayServiceNode(relay)
    }
  })

  it('removes an access-controller database with the one database reading it, and not one another reads', async () => {
    const wsPort = 33400 + Math.floor(Math.random() * 1000)
    const storageDir = join(tempRoot, 'acl-relay')
    const relay = await createRelayServiceNode({ storageDir, wsPort, tcpPort: wsPort - 1 })
    let alice
    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      const jobs = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers().operatorJobs()
      const blocks = relay.storage.blockstore

      alice = await createClient(join(tempRoot, 'alice-acl'))
      await alice.libp2p.dial(relay.relayAddr)
      const write = [alice.orbitdb.identity.id]
      const dbP = await alice.orbitdb.open('operator-acl-p', {
        type: 'events',
        AccessController: OrbitDBAccessController({ write }),
      })
      const dbQ = await alice.orbitdb.open('operator-acl-q', {
        type: 'events',
        AccessController: OrbitDBAccessController({ write }),
      })
      await dbP.add({ n: 'p1' })
      await dbQ.add({ n: 'q1' })
      await waitFor(() => service.isHeldOpen(dbP.address) && service.isHeldOpen(dbQ.address), 60000)

      const controllerOf = async (address) =>
        service.orbitdbAccessAddress((await service.readLocalManifest(address)).accessController)
      const aclP = await controllerOf(dbP.address)
      const aclQ = await controllerOf(dbQ.address)
      assert.ok(aclP && aclQ && aclP !== aclQ, 'each database has its own access-controller database')
      await waitFor(() => service.isHeldOpen(aclP) && service.isHeldOpen(aclQ), 60000)
      // The first write list lives in the manifest; a grant is an entry.
      await dbP.access.grant('write', 'did:key:z6MkOperatorJobsTestGrantee')
      const heldAclP = service.pinnedOpenDatabases.get(aclP)
      await waitFor(async () => (await entryHashes(heldAclP)).length === 1, 60000)
      const aclEntry = (await entryHashes(heldAclP))[0]

      // Q reads aclQ, so aclQ may not go.
      const refused = jobs.unpinDatabase(aclQ, { dryRun: false, caller })
      await waitFor(() => ['done', 'failed'].includes(jobs.job(refused.id).status), 60000)
      assert.equal(jobs.job(refused.id).status, 'failed')
      assert.match(jobs.job(refused.id).error, /access controller of 1 kept database/)
      assert.equal(service.removedDatabases.has(aclQ), false)

      const dry = await finished(jobs, jobs.unpinDatabase(dbP.address, { dryRun: true, caller }))
      assert.equal(dry.accessController.database, aclP)
      assert.equal(dry.accessController.shared, false, 'held open beside P is not shared')
      assert.equal(dry.accessController.entries, 1)

      const unpinned = await finished(jobs, jobs.unpinDatabase(dbP.address, { dryRun: false, caller }))
      assert.ok(unpinned.unpinned.manifests >= 1)
      assert.equal(service.removedDatabases.has(aclP), true)
      assert.equal(service.isHeldOpen(aclP), false)
      assert.equal(service.isHeldOpen(dbQ.address), true)
      assert.equal(service.isHeldOpen(aclQ), true)

      await finished(jobs, jobs.gc({ dryRun: false, caller }))
      const manifestBlock = (address) => entryCid(address.slice('/orbitdb/'.length))
      assert.equal(await blocks.has(manifestBlock(dbP.address)), false)
      assert.equal(await blocks.has(manifestBlock(aclP)), false, 'P\u2019s access-controller database went with it')
      assert.equal(await blocks.has(manifestBlock(aclQ)), true)
      assert.equal(await blocks.has(entryCid(aclEntry)), false, 'and its grant entry')
      assert.equal(await exists(join(storageDir, 'orbitdb', aclP)), false)

      // Q keeps working.
      const heldQ = service.pinnedOpenDatabases.get(dbQ.address)
      await dbQ.add({ n: 'q2' })
      await waitFor(async () => (await heldQ.all()).length === 2, 60000)
    } finally {
      if (alice) await stopClient(alice)
      await closeRelayServiceNode(relay)
    }
  })

  it('keeps a removed database refused across a restart', async () => {
    const wsPort = 32400 + Math.floor(Math.random() * 1000)
    const storageDir = join(tempRoot, 'restart-relay')
    let relay = await createRelayServiceNode({ storageDir, wsPort, tcpPort: wsPort - 1 })
    let alice
    let address
    try {
      const service = relay.libp2p.services.orbitdbReplication.databaseService
      const jobs = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers().operatorJobs()
      alice = await createClient(join(tempRoot, 'alice-restart'))
      await alice.libp2p.dial(relay.relayAddr)
      const db = await alice.orbitdb.open('operator-restart', { type: 'events' })
      address = db.address
      await db.add({ n: 1 })
      await waitFor(() => service.isHeldOpen(address), 60000)
      await finished(jobs, jobs.unpinDatabase(address, { dryRun: false, caller }))
    } finally {
      if (alice) await stopClient(alice)
      await closeRelayServiceNode(relay)
    }

    relay = await createRelayServiceNode({ storageDir, wsPort: wsPort + 2, tcpPort: wsPort + 1 })
    try {
      const handlers = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()
      const sync = await handlers.syncDatabase(address)
      assert.equal(sync.refused, 'database-removed')
      assert.equal(handlers.getStats().removedDatabases, 1)
    } finally {
      await closeRelayServiceNode(relay)
    }
  })
})
