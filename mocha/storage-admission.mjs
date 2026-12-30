import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import * as raw from 'multiformats/codecs/raw'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'

import { StorageAdmission, gateBlockstore, usedPercentOf } from '../dist/services/storage-admission.js'
import { storageAdmissionLimitsFromEnv } from '../dist/config/storage-admission-env.js'
import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

const GB = 1024 ** 3

/** A disk of `totalGb` with `usedPercent` used, as `df` would show it. */
function disk(usedPercent, totalGb = 20) {
  const totalBytes = totalGb * GB
  const usedBytes = Math.round((totalBytes * usedPercent) / 100)
  return { path: '/fake', totalBytes, freeBytes: totalBytes - usedBytes, availableBytes: totalBytes - usedBytes, usedBytes }
}

const limits = (over = {}) => ({
  highWaterPercent: 90,
  resumeMarginPercent: 2,
  minFreeBytes: 0,
  intervalMs: 60_000,
  ...over,
})

async function blockOf(text) {
  const bytes = uint8ArrayFromString(text)
  return { cid: CID.createV1(raw.code, await sha256.digest(bytes)), bytes }
}

describe('storage admission (S5 high-water mark)', () => {
  describe('settings', () => {
    it('is on at 90 % by default and can be switched off', () => {
      const warnings = []
      const warn = (m) => warnings.push(m)
      assert.equal(storageAdmissionLimitsFromEnv({}, warn).highWaterPercent, 90)
      assert.equal(storageAdmissionLimitsFromEnv({ RELAY_STORAGE_HIGH_WATER_PERCENT: '0' }, warn).highWaterPercent, 0)
      assert.equal(storageAdmissionLimitsFromEnv({ RELAY_STORAGE_HIGH_WATER_PERCENT: '85.5' }, warn).highWaterPercent, 85.5)
      assert.equal(storageAdmissionLimitsFromEnv({ RELAY_STORAGE_MIN_FREE_BYTES: '2000000000' }, warn).minFreeBytes, 2e9)
      assert.deepEqual(warnings, [])
    })

    it('keeps the default and says so for a value it cannot read', () => {
      const warnings = []
      const parsed = storageAdmissionLimitsFromEnv({ RELAY_STORAGE_HIGH_WATER_PERCENT: '90%' }, (m) => warnings.push(m))
      assert.equal(parsed.highWaterPercent, 90)
      assert.equal(warnings.length, 1)
      assert.match(warnings[0], /RELAY_STORAGE_HIGH_WATER_PERCENT/)
    })
  })

  describe('the flag', () => {
    it('counts used space as df does', () => {
      assert.equal(usedPercentOf({ usedBytes: 90, availableBytes: 10 }), 90)
      // Root-reserved blocks are free but not available: they do not count.
      assert.equal(usedPercentOf({ usedBytes: 90, availableBytes: 5, freeBytes: 10 }).toFixed(2), '94.74')
    })

    it('freezes at the high-water mark and thaws only below the margin', async () => {
      let current = disk(50)
      const admission = new StorageAdmission({ path: '/fake', limits: limits(), measure: async () => current })
      await admission.refresh()
      assert.equal(admission.isFrozen(), false)

      current = disk(90)
      await admission.refresh()
      assert.equal(admission.isFrozen(), true, 'frozen at exactly 90 %')
      assert.ok(admission.state().frozenSince)

      current = disk(89)
      await admission.refresh()
      assert.equal(admission.isFrozen(), true, 'still frozen inside the 2-point margin')

      current = disk(87.9)
      await admission.refresh()
      assert.equal(admission.isFrozen(), false, 'thawed below 88 %')
      assert.equal(admission.state().frozenSince, null)
    })

    it('freezes below a free-bytes floor even when the percentage is fine', async () => {
      let current = disk(50, 4) // 2 GB available
      const admission = new StorageAdmission({
        path: '/fake',
        limits: limits({ minFreeBytes: 3 * GB }),
        measure: async () => current,
      })
      await admission.refresh()
      assert.equal(admission.isFrozen(), true)
      current = disk(10, 4)
      await admission.refresh()
      assert.equal(admission.isFrozen(), false)
    })

    it('keeps its state when a measurement fails', async () => {
      let current = disk(95)
      const admission = new StorageAdmission({ path: '/fake', limits: limits(), measure: async () => current })
      await admission.refresh()
      assert.equal(admission.isFrozen(), true)
      current = null
      await admission.refresh()
      assert.equal(admission.isFrozen(), true, 'not thawed by a failed statfs')
    })

    it('does nothing when switched off', async () => {
      let measured = 0
      const admission = new StorageAdmission({
        path: '/fake',
        limits: limits({ highWaterPercent: 0 }),
        measure: async () => {
          measured++
          return disk(99)
        },
      })
      await admission.start()
      assert.equal(admission.enabled, false)
      assert.equal(admission.isFrozen(), false)
      assert.equal(measured, 0)
      admission.stop()
    })
  })

  describe('the blockstore backstop', () => {
    it('refuses new blocks while frozen and lets known ones through', async () => {
      const stored = new Map()
      const blockstore = {
        has: async (cid) => stored.has(cid.toString()),
        put: async (cid, bytes) => {
          stored.set(cid.toString(), bytes)
          return cid
        },
        get: async (cid) => stored.get(cid.toString()),
      }
      let frozen = false
      let refused = 0
      const gated = gateBlockstore(blockstore, () => frozen, () => refused++)

      const known = await blockOf('known')
      await gated.put(known.cid, known.bytes)

      frozen = true
      const fresh = await blockOf('fresh')
      await assert.rejects(gated.put(fresh.cid, fresh.bytes), (error) => error.code === 'ERR_STORAGE_FULL')
      assert.equal(stored.has(fresh.cid.toString()), false)
      assert.equal(refused, 1)

      // Writing a block back that is there already (OrbitDB does that with a
      // manifest when it opens a database) is not new data.
      await gated.put(known.cid, known.bytes)
      assert.deepEqual(await gated.get(known.cid), known.bytes)

      frozen = false
      await gated.put(fresh.cid, fresh.bytes)
      assert.equal(stored.has(fresh.cid.toString()), true)
    })
  })

  describe('in a running relay', function () {
    this.timeout(180000)

    let tempRoot
    const localOrbitDbDir = join(process.cwd(), 'orbitdb')

    before(async () => {
      await rm(localOrbitDbDir, { recursive: true, force: true })
      tempRoot = await mkdtemp(join(tmpdir(), 'storage-admission-'))
    })

    after(async () => {
      await rm(localOrbitDbDir, { recursive: true, force: true })
      if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
    })

    it('takes in nothing new while frozen, serves what it has, and catches up after', async () => {
      const wsPort = 30400 + Math.floor(Math.random() * 1000)
      let current = disk(40)
      const relay = await createRelayServiceNode({
        storageDir: join(tempRoot, 'relay'),
        wsPort,
        tcpPort: wsPort - 1,
        storageAdmission: { limits: { highWaterPercent: 90, intervalMs: 60_000 }, measure: async () => current },
      })
      let alice
      try {
        const service = relay.libp2p.services.orbitdbReplication.databaseService
        const handlers = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()
        const admission = service.storageAdmission
        assert.ok(admission, 'the relay attached the storage limit')

        alice = await createClient(join(tempRoot, 'alice'))
        await alice.libp2p.dial(relay.relayAddr)
        const kept = await alice.orbitdb.open('admission-kept', { type: 'events' })
        await kept.add({ n: 1 })
        await waitFor(() => service.isHeldOpen(kept.address), 60000)
        const held = service.pinnedOpenDatabases.get(kept.address)
        await waitFor(async () => (await held.all()).length === 1, 60000)

        // Full.
        current = disk(95)
        await admission.refresh()
        assert.equal(admission.isFrozen(), true)
        assert.equal(handlers.getStats().storageAdmission.frozen, true)

        // No new entry in a database it holds.
        await kept.add({ n: 2 })
        await new Promise((r) => setTimeout(r, 4000))
        assert.equal((await held.all()).length, 1, 'the second entry was not joined')
        assert.ok(admission.state().refused.entry > 0, 'and the refusal was counted')

        // No new database.
        const fresh = await alice.orbitdb.open('admission-fresh', { type: 'events' })
        await fresh.add({ n: 1 })
        await new Promise((r) => setTimeout(r, 3000))
        assert.equal(service.isHeldOpen(fresh.address), false)
        assert.equal(service.inventory.getDatabase(fresh.address), null)
        const sync = await handlers.syncDatabase(fresh.address)
        assert.equal(sync.ok, false)
        assert.equal(sync.refused, 'storage-full')

        // No new block, whichever way it comes.
        const block = await blockOf('frozen block')
        await assert.rejects(service.ipfs.blockstore.put(block.cid, block.bytes))
        assert.equal(await relay.storage.blockstore.has(block.cid), false)

        // What it holds is still served.
        assert.equal(service.isHeldOpen(kept.address), true)

        // Space again: the next write brings the skipped entry with it.
        current = disk(50)
        await admission.refresh()
        assert.equal(admission.isFrozen(), false)
        await kept.add({ n: 3 })
        await waitFor(async () => (await held.all()).length === 3, 60000)
      } finally {
        if (alice) await stopClient(alice)
        await closeRelayServiceNode(relay)
      }
    })
  })
})
