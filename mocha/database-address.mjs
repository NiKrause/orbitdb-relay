import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'

import * as dagCbor from '@ipld/dag-cbor'
import { MemoryDatastore } from 'datastore-core'
import { base58btc } from 'multiformats/bases/base58'
import * as Block from 'multiformats/block'
import { sha256 } from 'multiformats/hashes/sha2'

import { DatabaseService } from '../dist/services/database.js'
import {
  MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH,
  MAX_CID_TEXT_LENGTH,
  MAX_DATABASE_ADDRESS_LENGTH,
  isCidText,
  isDatabaseAddress,
} from '../dist/services/database-address.js'
import { cidKey, normalizeDatabaseAddress } from '../dist/services/operator-jobs.js'
import { StorageInventory } from '../dist/services/storage-inventory.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * What the relay takes for a database's address.
 *
 * A topic, a request's `dbAddress` and the access controller in a manifest
 * are chosen by whoever is connected. OrbitDB opens a string that is no
 * address as the name of a new database, and parses an address of any length
 * before it says it is none. So the relay looks first, and acts on nothing
 * that is not an address of the usual form and length.
 */

/** Blocks the relay can read, and how often each was read. */
function blockstoreOf(blocks) {
  const reads = new Map()
  return {
    reads,
    blockstore: {
      get(cid, options = {}) {
        const key = cid.toString()
        reads.set(key, (reads.get(key) ?? 0) + 1)
        return (async function* () {
          if (!blocks.has(key)) {
            // Nobody has it: asked for until the caller gives up.
            await new Promise((_, reject) => {
              options.signal?.addEventListener('abort', () => reject(options.signal.reason), { once: true })
            })
          }
          yield blocks.get(key)
        })()
      },
    },
  }
}

async function putBlock(blocks, value) {
  const block = await Block.encode({ value, codec: dagCbor, hasher: sha256 })
  blocks.set(block.cid.toString(), block.bytes)
  return block.cid
}

const addressOf = (cid) => `/orbitdb/${cid.toString(base58btc)}`

/** A database whose manifest names `accessController`. */
async function databaseWith(blocks, name, accessController) {
  return addressOf(await putBlock(blocks, { name, type: 'keyvalue', accessController }))
}

/** The rules of an access controller that keeps them in a block. */
async function rulesBlock(blocks) {
  return `/ipfs/${(await putBlock(blocks, { type: 'ipfs', write: ['*'] })).toString(base58btc)}`
}

const fakeDatabase = (address) => ({
  address,
  name: address,
  events: new EventEmitter(),
  access: { address: '/ipfs/zdpuFakeAccessController' },
  log: { heads: async () => [] },
  all: async () => [],
})

/** A database service whose OrbitDB notes what it is asked to open. */
function serviceWith(blocks = new Map()) {
  const service = new DatabaseService()
  const store = blockstoreOf(blocks)
  const opened = []
  service.ipfs = store
  service.orbitdb = {
    open: async (address) => {
      opened.push(address)
      return fakeDatabase(address)
    },
  }
  return { service, opened, reads: store.reads }
}

describe('the address of a database', function () {
  this.timeout(20000)

  const address = fakeAddress('a book')

  it('is /orbitdb/ and the hash of a manifest, as OrbitDB writes it', () => {
    assert.equal(isDatabaseAddress(address), true)
    assert.equal(isDatabaseAddress('/orbitdb/zdpuAwHERKDrG4x1FZP2NXEHyQzD2KyUozhMTnAftGiZDgZeq'), true)
    assert.ok(address.length < MAX_DATABASE_ADDRESS_LENGTH)
  })

  it('is nothing else', () => {
    const others = {
      'a name': '/orbitdb/some-name',
      'the prefix alone': '/orbitdb/',
      'a hash that is no CID': '/orbitdb/zdpuNotTheHashOfAnyManifest',
      'a path below the address': `${address}/name`,
      'a space before it': ` ${address}`,
      'a line after it': `${address}\n`,
      'the hash alone': address.slice('/orbitdb/'.length),
      'another prefix': address.replace('/orbitdb/', '/ipfs/'),
      'no text': null,
      'a number': 42,
      'a list': [address],
    }
    for (const [label, value] of Object.entries(others)) {
      assert.equal(isDatabaseAddress(value), false, label)
    }
  })

  it('is not looked for in a long text', () => {
    // Parsing base58 takes time with the square of the length: seconds for
    // 40,000 characters, and a relay has one thread.
    const began = Date.now()
    assert.equal(isDatabaseAddress(`/orbitdb/z${'A'.repeat(400_000)}`), false)
    assert.ok(Date.now() - began < 2000, `took ${Date.now() - began} ms`)
  })

  it('bounds what is parsed as a CID', () => {
    assert.equal(isCidText('zdpuAwHERKDrG4x1FZP2NXEHyQzD2KyUozhMTnAftGiZDgZeq'), true)
    assert.equal(isCidText(''), false)
    assert.equal(isCidText(undefined), false)
    assert.equal(isCidText('b'.repeat(MAX_CID_TEXT_LENGTH)), true)
    assert.equal(isCidText('b'.repeat(MAX_CID_TEXT_LENGTH + 1)), false)
  })

  it('bounds what an operator names', () => {
    const began = Date.now()
    assert.equal(normalizeDatabaseAddress(address), address)
    assert.equal(normalizeDatabaseAddress(`/orbitdb/z${'A'.repeat(400_000)}`), null)
    assert.equal(cidKey(`z${'A'.repeat(400_000)}`), null)
    assert.ok(Date.now() - began < 2000, `took ${Date.now() - began} ms`)
  })
})

describe('a database the relay is to open', function () {
  this.timeout(20000)

  it('is not opened by a name', async () => {
    // OrbitDB creates a database for a string that is no address.
    const { service, opened } = serviceWith()
    for (const name of ['/orbitdb/some-name', 'some-name', `${fakeAddress('a book')}/name`]) {
      await assert.rejects(service.openDatabase(name), /opens no database by name/, name)
    }
    assert.deepEqual(opened, [])
  })

  it('is opened when its manifest is in order, and the manifest is read once', async () => {
    const blocks = new Map()
    const controller = await databaseWith(blocks, 'rules', await rulesBlock(blocks))
    const address = await databaseWith(blocks, 'book', controller)
    const { service, opened, reads } = serviceWith(blocks)

    await service.openDatabase(address)
    assert.deepEqual(opened, [address])
    await service.assertOpenable(address)
    assert.deepEqual([...reads.values()], [1, 1], 'the manifests of the database and of its controller')
  })

  it('is not opened when its access controller is named by something that is no database', async () => {
    // OrbitDB opens what the manifest names, inside `open()`.
    const blocks = new Map()
    const { service, opened } = serviceWith(blocks)
    const named = {
      'a name': '/orbitdb/some-name',
      'a name, for the deferred controller': '/orbitdb-deferred/some-name',
      'an address with a path below it': `${fakeAddress('rules')}/name`,
    }
    for (const [label, accessController] of Object.entries(named)) {
      const address = await databaseWith(blocks, label, accessController)
      await assert.rejects(service.openDatabase(address), /its access controller names no database/, label)
    }
    assert.deepEqual(opened, [])
  })

  it('is not opened when the address of its access controller is too long', async () => {
    const blocks = new Map()
    const { service, opened } = serviceWith(blocks)
    const address = await databaseWith(blocks, 'book', `/ipfs/z${'A'.repeat(MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH)}`)
    await assert.rejects(service.openDatabase(address), /access controller is too long/)
    assert.deepEqual(opened, [])
  })

  it('is not opened when the database of its access controller is not to be opened', async () => {
    const blocks = new Map()
    const { service, opened } = serviceWith(blocks)
    const controller = await databaseWith(blocks, 'rules', '/orbitdb/some-name')
    const address = await databaseWith(blocks, 'book', controller)
    await assert.rejects(service.openDatabase(address), /its access controller names no database/)
    assert.deepEqual(opened, [])
  })

  it('is not opened when access-controller databases read one another too deep', async () => {
    const blocks = new Map()
    const { service, opened } = serviceWith(blocks)
    let address = await databaseWith(blocks, 'rules', await rulesBlock(blocks))
    for (let depth = 0; depth < 4; depth++) address = await databaseWith(blocks, `reads ${depth}`, address)
    await assert.rejects(service.openDatabase(address), /too many access-controller databases/)
    assert.deepEqual(opened, [])
  })

  it('is not synced, remembered or asked for when it is named by something that is no address', async () => {
    const { service, opened, reads } = serviceWith()
    const result = await service.syncAllOrbitDBRecordsWithResult('/orbitdb/some-name')
    assert.deepEqual([result.success, result.snapshotSource], [false, 'refused: not a database address'])
    assert.equal(await service.syncAllOrbitDBRecords('/orbitdb/some-name'), false)
    service.rememberDatabasePeer('/orbitdb/some-name', '12D3KooWFakeApp')
    assert.equal(service.knownDatabasePeers.size, 0)
    assert.equal(await service.holdsOnDisk('/orbitdb/some-name'), false)
    assert.deepEqual(await service.fetchManifestChain('/orbitdb/some-name', { blockTimeoutMs: 100 }), {
      held: false,
      blocks: [],
      dbName: null,
      failure: { step: 'address', error: 'not the address of a database' },
    })
    assert.deepEqual([opened, reads.size, service.knownDatabasesByAddress.size], [[], 0, 0])
  })

  it('has its manifest chain left alone when the manifest is not in order', async () => {
    // The fast lane follows what a manifest names before any sync does.
    const blocks = new Map()
    const { service, reads } = serviceWith(blocks)
    const address = await databaseWith(blocks, 'book', `/ipfs/z${'A'.repeat(MAX_ACCESS_CONTROLLER_ADDRESS_LENGTH)}`)
    const result = await service.fetchManifestChain(address, { blockTimeoutMs: 500 })
    assert.equal(result.held, false)
    assert.match(result.failure.error, /too long/)
    assert.equal(reads.size, 1, 'only the manifest was asked for')
  })
})

describe('a sync somebody asks the relay for', function () {
  this.timeout(20000)

  const address = fakeAddress('a book')
  const inventoryOf = (service) => {
    service.inventory = new StorageInventory({ datastore: new MemoryDatastore(), flushIntervalMs: 0 })
    return service.inventory
  }
  const notSynced = {
    success: false,
    receivedUpdate: false,
    fallbackScanUsed: false,
    extractedMediaCids: [],
    entryCount: null,
    lastRecord: null,
    snapshotSource: 'not-synced',
  }

  it('is refused for something that is no address, before anything is done', async () => {
    const { service } = serviceWith()
    let synced = 0
    service.syncAllOrbitDBRecordsWithResult = async () => {
      synced += 1
      return notSynced
    }
    const result = await service.createPinningHttpHandlers().syncDatabase('/orbitdb/some-name')
    assert.deepEqual([result.ok, synced], [false, 0])
  })

  it('answers for no entry of something that is no address, and for no hash that is none', async () => {
    const { service } = serviceWith()
    let looked = 0
    service.hasLocalOrbitDBEntry = async () => {
      looked += 1
      return { ok: true, hasEntry: true }
    }
    const { hasEntry, streamPinnedCid } = service.createPinningHttpHandlers()
    assert.equal((await hasEntry('/orbitdb/some-name', 'zdpuKnown')).ok, false)
    assert.equal((await hasEntry(address, `z${'A'.repeat(400_000)}`)).ok, false)
    assert.equal(looked, 0)
    assert.equal((await hasEntry(address, 'zdpuKnown')).ok, true)

    service.ipfs = { pins: { isPinned: async () => false }, blockstore: { get: async () => new Uint8Array() } }
    const began = Date.now()
    assert.deepEqual(await streamPinnedCid(`z${'A'.repeat(400_000)}`), { ok: false, status: 400, error: 'Invalid CID' })
    assert.ok(Date.now() - began < 2000, `took ${Date.now() - began} ms`)
  })

  it('leaves no record of a database the relay did not get', async () => {
    // A record written before the sync said the relay had a database that
    // nobody might ever give it.
    const { service } = serviceWith()
    const inventory = inventoryOf(service)
    service.syncAllOrbitDBRecordsWithResult = async () => notSynced
    await service.createPinningHttpHandlers().syncDatabase(address)
    assert.equal(inventory.getDatabase(address), null)
    assert.equal(service.hasCopy(address), false)
  })

  it('is what the record of the database says it came by', async () => {
    const { service } = serviceWith()
    const inventory = inventoryOf(service)
    const other = fakeAddress('another book')
    service.syncAllOrbitDBRecordsWithResult = async (dbAddress) => {
      service.recordSyncProof(dbAddress, { entryCount: 2, lastRecord: null, source: 'test' })
      return { ...notSynced, success: true, entryCount: 2 }
    }
    await service.createPinningHttpHandlers().syncDatabase(address)
    assert.equal(inventory.getDatabase(address).origin, 'pinning-sync')
    // One the relay found by itself, with no request under way.
    service.recordSyncProof(other, { entryCount: 2, lastRecord: null, source: 'test' })
    assert.equal(inventory.getDatabase(other).origin, 'pubsub')
  })
})

describe('a copy of a database', function () {
  const address = fakeAddress('a book')
  const proof = (entryCount) => ({ entryCount, lastRecord: null, source: 'test' })

  it('is not a sync that found the database empty', () => {
    const { service } = serviceWith()
    service.recordSyncProof(address, proof(0))
    assert.equal(service.hasCopy(address), false)
    service.recordSyncProof(address, proof(3))
    assert.equal(service.hasCopy(address), true)
  })

  it('is a sync that got entries it did not count', () => {
    const { service } = serviceWith()
    service.recordSyncProof(address, proof(null))
    assert.equal(service.hasCopy(address), true)
  })

  it('is told from the record of the database after a restart', () => {
    const datastore = new MemoryDatastore()
    const inventory = new StorageInventory({ datastore, flushIntervalMs: 0 })
    const empty = fakeAddress('an empty book')
    const uncounted = fakeAddress('a book with entries nobody counted')
    inventory.recordDatabase(address, { origin: 'pubsub', entryCount: 3 })
    inventory.recordDatabase(empty, { origin: 'pubsub', entryCount: 0 })
    inventory.recordDatabase(uncounted, { origin: 'pubsub', entryCount: 0 })
    // Entries came later and were not counted: no longer known to be empty.
    inventory.recordDatabase(uncounted, { origin: 'pubsub', entryCount: null })

    const { service } = serviceWith()
    service.inventory = inventory
    assert.deepEqual(
      [address, empty, uncounted, fakeAddress('one never seen')].map((each) => service.hasCopy(each)),
      [true, false, true, false],
    )
    assert.equal(inventory.getDatabase(address).entryCount, 3)
  })
})

describe('a reference to media in a record', function () {
  it('is not taken when it is too long to be a CID', () => {
    // A record is written by whoever may write to the database, and the
    // reference is parsed when the media is pinned.
    const { service } = serviceWith()
    const cid = 'bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy'
    const extracted = service.extractImageCidsFromPayload({
      imageCid: cid,
      profilePicture: `b${'a'.repeat(400_000)}`,
    })
    assert.deepEqual(
      extracted.map((each) => each.cid),
      [cid],
    )
  })
})
