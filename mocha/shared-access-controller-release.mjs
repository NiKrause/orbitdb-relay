import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { OrbitDBAccessController } from '@orbitdb/core'

import {
  closeRelayServiceNode,
  createClient,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * OrbitDB closes the database of an `orbitdb` access controller together with
 * the database that reads it (`Database.close()` calls `access.close()`), and
 * hands every reader of one controller database the same instance. Two
 * databases can share one. When the relay closed one of them at the end of a
 * sync that found nothing (`releaseOpenDatabase`), the controller database
 * closed under the other one, which the relay still held open: from then on
 * no entry passed its access controller, not even one from an allowed writer.
 */
describe('releasing a database whose access-controller database another open database reads', function () {
  this.timeout(300000)

  let tempRoot
  const localOrbitDbDir = join(process.cwd(), 'orbitdb')

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'shared-acl-release-'))
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('leaves the controller database open for the held-open one, which still accepts an allowed writer', async () => {
    const wsPort = 29492 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })
    const databaseService = relay.libp2p.services.orbitdbReplication.databaseService

    let alice
    let bob
    try {
      alice = await createClient(join(tempRoot, 'alice'))
      bob = await createClient(join(tempRoot, 'bob'))
      await alice.libp2p.dial(relay.relayAddr)
      await bob.libp2p.dial(relay.relayAddr)
      const bobId = bob.orbitdb.identity.id

      // Same name, same admin: OrbitDB names the controller database after
      // the database, so both read one. `meta` makes them two databases.
      const AccessController = OrbitDBAccessController({ write: [alice.orbitdb.identity.id] })
      const held = await alice.orbitdb.open('shared-acl', { type: 'events', meta: { n: 1 }, AccessController })
      const empty = await alice.orbitdb.open('shared-acl', { type: 'events', meta: { n: 2 }, AccessController })
      assert.notEqual(held.address, empty.address)
      assert.equal(held.access.address, empty.access.address, 'the two databases do not share a controller database')
      const aclAddress = held.access.address

      await held.add({ n: 1 })
      await waitFor(() => databaseService.pinnedOpenDatabases.has(held.address), 60000)
      const relayHeld = databaseService.pinnedOpenDatabases.get(held.address)
      assert.equal(relayHeld.access.address, aclAddress)
      const relayAcl = databaseService.pinnedOpenDatabases.get(aclAddress)
      assert.ok(relayAcl, 'the relay does not hold the controller database open')
      let relayAclClosed = false
      relayAcl.events.once('close', () => {
        relayAclClosed = true
      })

      // The empty database: synced, nothing found, released. A fresh pass,
      // not one coalesced into a sync the subscription already queued.
      const result = await databaseService.syncAllOrbitDBRecordsWithResult(empty.address, { requireFresh: true })
      assert.equal(result.receivedUpdate, false)
      assert.equal(databaseService.pinnedOpenDatabases.has(empty.address), false, 'the empty database was held open')
      assert.equal(
        databaseService.pinnedOpenDatabases.get(held.address),
        relayHeld,
        'the held-open database was replaced or closed',
      )

      // Now alice allows bob, by an entry of the controller database. (Alice
      // herself would not do: an `orbitdb` controller takes its admins from
      // memory, and OrbitDB still answers reads of a closed database from its
      // caches. What a closed controller database loses is what comes later.)
      await held.access.grant('write', bobId)
      // Bob reaches alice directly, so his copy of the grant does not depend
      // on the relay.
      await bob.libp2p.dial(alice.libp2p.getMultiaddrs()[0])
      const bobHeld = await bob.orbitdb.open(held.address)
      await waitFor(async () => (await bobHeld.access.get('write')).has(bobId), 60000)
      // Give the relay the time to receive the grant; not asserted here.
      await waitFor(async () => (await relayHeld.access.get('write')).has(bobId), 20000).catch(() => {})

      const hash = await bobHeld.add({ n: 2, by: 'bob' })
      await waitFor(async () => (await held.all()).some((entry) => entry.hash === hash), 30000)
      await assert.doesNotReject(
        waitFor(async () => (await relayHeld.all()).some((entry) => entry.hash === hash), 30000),
        'the relay refused an entry from an allowed writer',
      )
      assert.equal(relayAclClosed, false, 'the controller database closed under the held-open database')
    } finally {
      if (bob) await stopClient(bob)
      if (alice) await stopClient(alice)
      await closeRelayServiceNode(relay)
    }
  })
})
