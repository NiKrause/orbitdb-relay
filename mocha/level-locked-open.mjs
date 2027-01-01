import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'

import { DatabaseService } from '../dist/services/database.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * An open of a database whose LevelDB another open of it holds.
 *
 * OrbitDB (4.0.4) remembers a database only once its open has finished, and
 * it opens an `orbitdb` controller's database by itself inside `open()` of
 * every database that reads it, where the relay cannot share it. Two opens of
 * one address that overlap both create its storage, and the later one fails:
 * `NotOpenError: Database failed to open`, caused by `LEVEL_LOCKED` (pad CI
 * run 50730027674; the shared access-controller tests). Every sync waiting on
 * that open failed with it. The relay now opens it again once the other open
 * has finished, which then hands out its database.
 */

/** The error `abstract-level` throws when another open holds the lock. */
const levelLocked = () => {
  const cause = new Error('IO error: lock /tmp/orbitdb/zdpuFake/log/_heads/LOCK: already held by process')
  cause.code = 'LEVEL_LOCKED'
  const error = new Error('Database failed to open')
  error.name = 'NotOpenError'
  error.code = 'LEVEL_DATABASE_NOT_OPEN'
  error.cause = cause
  return error
}

const fakeDatabase = (address) => ({
  address,
  name: address,
  events: new EventEmitter(),
  access: { address: '/ipfs/zdpuFakeAccessController' },
  log: { heads: async () => [] },
  all: async () => [],
})

describe('an open whose LevelDB another open holds', function () {
  this.timeout(20000)

  const address = fakeAddress('zdpuLevelLocked')

  it('opens it again once the other open has finished, and hands out its database', async () => {
    const service = new DatabaseService()
    const db = fakeDatabase(address)
    let calls = 0
    service.orbitdb = {
      open: async () => {
        calls += 1
        if (calls <= 2) throw levelLocked()
        return db
      },
    }
    assert.equal(await service.openDatabase(address), db)
    assert.equal(calls, 3)
  })

  it('lets every open waiting on it have the database', async () => {
    const service = new DatabaseService()
    const db = fakeDatabase(address)
    let calls = 0
    service.orbitdb = {
      open: async () => {
        calls += 1
        if (calls === 1) throw levelLocked()
        return db
      },
    }
    const [first, second] = await Promise.all([service.openDatabase(address), service.openDatabase(address)])
    assert.equal(first, db)
    assert.equal(second, db)
    assert.equal(calls, 2, 'the waiting open opened the database itself')
  })

  it('gives up when the lock is still held, within 5 s', async () => {
    const service = new DatabaseService()
    let calls = 0
    service.orbitdb = {
      open: async () => {
        calls += 1
        throw levelLocked()
      },
    }
    const startedAt = Date.now()
    await assert.rejects(service.openDatabase(address), (error) => error.cause?.code === 'LEVEL_LOCKED')
    const tookMs = Date.now() - startedAt
    assert.ok(tookMs <= 5500, `took ${tookMs} ms`)
    assert.ok(calls >= 5, `opened ${calls} times`)
  })

  it('does not open again for any other error', async () => {
    const service = new DatabaseService()
    let calls = 0
    service.orbitdb = {
      open: async () => {
        calls += 1
        throw new Error('manifest not found')
      },
    }
    await assert.rejects(service.openDatabase(address), /manifest not found/)
    assert.equal(calls, 1)
  })
})
