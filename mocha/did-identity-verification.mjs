import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'

import { Identities, KeyStore, MemoryStorage } from '@orbitdb/core'
import OrbitDBIdentityProviderDID from '@orbitdb/identity-provider-did'
import { Ed25519Provider } from 'key-did-provider-ed25519'
import * as KeyDIDResolver from 'key-did-resolver'

import {
  closeRelayServiceNode,
  createClient,
  createHeliaNode,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * A `did` identity carries, in `signatures.publicKey`, a JWS by which its DID
 * vouches for the OrbitDB signing key. The relay accepts the identity only when
 * that JWS verifies and was made by the DID the identity names, and a proof it
 * cannot read is a refusal, never an error that escapes the verifier.
 *
 * Identities are created here the way an app creates them, with
 * `@orbitdb/identity-provider-did` and a `did:key` provider.
 */

const localOrbitDbDir = join(process.cwd(), 'orbitdb')

const seed = (byte) => new Uint8Array(32).fill(byte)

describe('did identities through the relay', function () {
  this.timeout(120000)

  let tempRoot
  let node
  let service
  let relayIdentities
  let verifyIdentityWithFallback
  let IPFSAccessController

  /** Identities of one device: a keystore of its own, identity documents in the shared blockstore. */
  const deviceIdentities = async () =>
    await Identities({ ipfs: node.ipfs, keystore: await KeyStore({ storage: await MemoryStorage() }) })

  const didProviderFor = (byte) => OrbitDBIdentityProviderDID({ didProvider: new Ed25519Provider(seed(byte)) })

  const createDidIdentity = async (byte) =>
    await (await deviceIdentities()).createIdentity({ provider: didProviderFor(byte) })

  /** The identity document with another proof, stored so a controller can load it by hash. */
  const withProof = async (identity, proof) => {
    const identities = await deviceIdentities()
    return await identities.createIdentity({
      provider: async () => ({
        type: 'did',
        getId: async () => identity.id,
        signIdentity: async () => proof,
      }),
    })
  }

  /** Runs `fn` and reports every promise rejection nobody handled while it ran. */
  const collectingUnhandledRejections = async (fn) => {
    const previous = process.listeners('unhandledRejection')
    const seen = []
    const collect = (reason) => seen.push(reason)
    process.removeAllListeners('unhandledRejection')
    process.on('unhandledRejection', collect)
    try {
      await fn()
      // an unhandled rejection is reported after the microtask queue drains
      await delay(250)
    } finally {
      process.off('unhandledRejection', collect)
      for (const listener of previous) process.on('unhandledRejection', listener)
    }
    return seen
  }

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'did-identity-verification-'))
    const [{ DatabaseService }, shared, ipfsController] = await Promise.all([
      import('../dist/services/database.js'),
      import('../dist/access/shared.js'),
      import('../dist/access/ipfs-access-controller.js'),
    ])
    verifyIdentityWithFallback = shared.verifyIdentityWithFallback
    IPFSAccessController = ipfsController.default

    node = await createHeliaNode()
    service = new DatabaseService()
    await service.initialize(node.ipfs, join(tempRoot, 'relay-orbitdb'))
    relayIdentities = service.orbitdb.identities

    // what an app does before it creates a did identity
    OrbitDBIdentityProviderDID.setDIDResolver(KeyDIDResolver.getResolver())
  })

  after(async () => {
    try {
      await service?.stop()
    } catch {}
    try {
      await node?.ipfs.stop()
    } catch {}
    try {
      await node?.libp2p.stop()
    } catch {}
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  describe("the relay's identities", () => {
    it('verify an identity as @orbitdb/identity-provider-did creates it', async () => {
      const identity = await createDidIdentity(1)
      assert.equal(identity.type, 'did')
      assert.match(identity.id, /^did:key:z6Mk/)

      assert.equal(await relayIdentities.verifyIdentity(identity), true)
      assert.equal(await verifyIdentityWithFallback(relayIdentities, identity), true)
    })

    it('refuse a proof made by another DID', async () => {
      const owner = await createDidIdentity(2)
      const other = await createDidIdentity(3)
      assert.notEqual(other.id, owner.id)

      // a valid JWS over this identity's key, by a DID other than the one it names
      const identities = await deviceIdentities()
      const claimed = await identities.createIdentity({
        provider: async () => ({
          ...(await didProviderFor(3)()),
          getId: async () => owner.id,
        }),
      })
      assert.equal(claimed.id, owner.id)

      assert.equal(await relayIdentities.verifyIdentity(claimed), false)
      assert.equal(await verifyIdentityWithFallback(relayIdentities, claimed), false)
    })

    it("refuse an owner's proof on another signing key", async () => {
      const owner = await createDidIdentity(4)
      const claimed = await withProof(owner, owner.signatures.publicKey)
      assert.equal(claimed.id, owner.id)
      assert.notEqual(claimed.publicKey, owner.publicKey)

      const unhandled = await collectingUnhandledRejections(async () => {
        assert.equal(await relayIdentities.verifyIdentity(claimed), false)
        assert.equal(await verifyIdentityWithFallback(relayIdentities, claimed), false)
      })
      assert.deepEqual(unhandled, [])
    })

    for (const [label, proof] of [
      ['a proof that is not a detached JWS', 'c2ln'],
      ['a proof without a signature', 'e30..'],
      ['a proof whose header is not JSON', 'not-a-header..c2ln'],
      ['a proof without a key id', `${Buffer.from('{"alg":"EdDSA"}').toString('base64url')}..c2ln`],
      ['a proof naming a DID that does not resolve', `${Buffer.from('{"alg":"EdDSA","kid":"did:key:zNotAKey#zNotAKey"}').toString('base64url')}..c2ln`],
      ['a proof with more parts than a detached JWS has', 'a..b..c'],
    ]) {
      it(`refuse ${label}, leaving no rejection unhandled`, async () => {
        const owner = await createDidIdentity(5)
        const claimed = await withProof(owner, proof)

        const unhandled = await collectingUnhandledRejections(async () => {
          assert.equal(await relayIdentities.verifyIdentity(claimed), false)
          assert.equal(await verifyIdentityWithFallback(relayIdentities, claimed), false)
        })
        assert.deepEqual(unhandled, [])
      })
    }
  })

  describe('the ipfs access controller', () => {
    it('accepts the listed writer and refuses an identity that only names it', async () => {
      const owner = await createDidIdentity(6)
      const claimed = await withProof(owner, (await createDidIdentity(7)).signatures.publicKey)

      const access = await IPFSAccessController({ write: [owner.id] })({
        orbitdb: service.orbitdb,
        identities: relayIdentities,
      })

      assert.equal(await access.canAppend({ identity: owner.hash }), true)
      assert.equal(await access.canAppend({ identity: claimed.hash }), false)
    })
  })
})

describe('replication of a did writer through a relay', function () {
  this.timeout(180000)

  let tempRoot

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'did-identity-replication-'))
  })

  after(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('holds the entries of a writer with a did identity', async () => {
    // Away from the ports other local suites use (4411-4451, 29300-29323, 31001-32000, 33001-34800).
    const wsPort = 35001 + Math.floor(Math.random() * 1000)
    const relay = await createRelayServiceNode({
      storageDir: join(tempRoot, 'relay'),
      wsPort,
      tcpPort: wsPort - 1,
    })

    let client
    try {
      OrbitDBIdentityProviderDID.setDIDResolver(KeyDIDResolver.getResolver())
      client = await createClient(join(tempRoot, 'writer'), {
        makeIdentity: async (ipfs) => {
          const identities = await Identities({ ipfs, keystore: await KeyStore({ storage: await MemoryStorage() }) })
          const identity = await identities.createIdentity({
            provider: OrbitDBIdentityProviderDID({ didProvider: new Ed25519Provider(seed(8)) }),
          })
          return { identities, identity }
        },
      })
      assert.equal(client.orbitdb.identity.type, 'did')

      await client.libp2p.dial(relay.relayAddr)
      const db = await client.orbitdb.open('did-writer', { type: 'events' })
      await db.add({ text: 'written under a did identity' })

      const pinning = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()
      let result
      await waitFor(async () => {
        result = await pinning.syncDatabase(db.address)
        return result.ok && (result.entryCount ?? 0) >= 1
      }, 60000, 1000).catch((error) => {
        throw new Error(`${error.message}; last sync result: ${JSON.stringify(result)}`)
      })
      assert.equal(result.ok, true, result.error)
      assert.ok(result.entryCount >= 1, 'the relay holds the entry written under a did identity')
    } finally {
      if (client) await stopClient(client)
      await closeRelayServiceNode(relay)
    }
  })
})
