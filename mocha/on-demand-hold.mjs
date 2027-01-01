import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'

import { DatabaseService } from '../dist/services/database.js'
import { fakeAddress } from './lib/fake-address.mjs'

/**
 * What the on-demand heads handler holds open once its exchange brought a
 * database entries.
 *
 * It held only the database. A sync pass holds the database's
 * access-controller database with it, but when the handler got there before
 * the sync (whose open of the controller database had failed, or was still
 * running), the relay held the database without its controller database: until
 * the next sync pass, or for good, since a failed sync is not run again for a
 * database held open. `mocha/shared-access-controller-release.mjs` and
 * `mocha/shared-access-controller.mjs` failed now and then with "the relay
 * does not hold the controller database open". Without a network: the
 * databases only record what is done to them.
 */

const ACL = fakeAddress('zdpuOnDemandController')
const DB = fakeAddress('zdpuOnDemandList')

const fakeDatabase = (address, accessController) => ({
  address,
  name: address,
  events: new EventEmitter(),
  access: { address: accessController },
  log: { heads: async () => [] },
  all: async () => [],
  sync: { add: async () => {} },
})

describe('a database the on-demand heads handler holds open', function () {
  this.timeout(20000)

  let service
  let opened
  let held

  /** Run one on-demand exchange of `db`, in which an entry arrives. */
  const exchange = (db) =>
    service.handleOnDemandHeadsProtocol(`/orbitdb/heads${db.address}`, { stream: {}, connection: {} }, () => ({
      handler: async () => {
        db.events.emit('update', { payload: { value: { title: 'arrived' } } })
      },
    }))

  beforeEach(() => {
    service = new DatabaseService()
    service.ipfs = { libp2p: { getConnections: () => [] } }
    opened = []
    held = []
    const holdOpen = service.holdOpen.bind(service)
    service.holdOpen = (address, db) => {
      held.push(address)
      holdOpen(address, db)
    }
  })

  it('holds its access-controller database with it, and first', async () => {
    const acl = fakeDatabase(ACL, '/ipfs/zdpuControllerOfController')
    const db = fakeDatabase(DB, ACL)
    service.knownDatabasesByAddress.add(DB)
    service.orbitdb = {
      open: async (address) => {
        opened.push(address)
        return address === ACL ? acl : db
      },
    }
    await exchange(db)
    assert.equal(service.pinnedOpenDatabases.get(DB), db, 'the database is not held open')
    assert.equal(service.pinnedOpenDatabases.get(ACL), acl, 'the relay does not hold the controller database open')
    assert.deepEqual(held, [ACL, DB], 'the database was held open before its controller database')
  })

  it('keeps the controller database that is held open already', async () => {
    const acl = fakeDatabase(ACL, '/ipfs/zdpuControllerOfController')
    const db = fakeDatabase(DB, ACL)
    service.pinnedOpenDatabases.set(ACL, acl)
    service.knownDatabasesByAddress.add(DB)
    service.orbitdb = {
      open: async (address) => {
        opened.push(address)
        return address === ACL ? fakeDatabase(ACL, '/ipfs/other') : db
      },
    }
    await exchange(db)
    assert.equal(service.pinnedOpenDatabases.get(ACL), acl)
    assert.deepEqual(opened, [DB])
    assert.deepEqual(held, [DB])
  })

  it('opens nothing more for a database whose controller is an /ipfs/ block', async () => {
    const db = fakeDatabase(DB, '/ipfs/zdpuController')
    service.knownDatabasesByAddress.add(DB)
    service.orbitdb = {
      open: async (address) => {
        opened.push(address)
        return db
      },
    }
    await exchange(db)
    assert.equal(service.pinnedOpenDatabases.get(DB), db)
    assert.deepEqual(opened, [DB])
    assert.deepEqual(held, [DB])
  })

  it('holds the database even when its controller database cannot be opened', async () => {
    const db = fakeDatabase(DB, ACL)
    service.knownDatabasesByAddress.add(DB)
    service.orbitdb = {
      open: async (address) => {
        opened.push(address)
        if (address === ACL) throw new Error('manifest not found')
        return db
      },
    }
    await exchange(db)
    assert.equal(service.pinnedOpenDatabases.get(DB), db)
    assert.equal(service.pinnedOpenDatabases.has(ACL), false)
    assert.deepEqual(held, [DB])
  })
})
