import assert from 'node:assert/strict'
import { generateKeyPairSync, sign } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { Identities, KeyStore, MemoryStorage } from '@orbitdb/core'
import { base58btc } from 'multiformats/bases/base58'

import { createHeliaNode } from './lib/relay-replication-harness.mjs'

/**
 * An identity of type `did` (`@orbitdb/identity-provider-did`): a `did:key` signs, as a JWS with
 * a detached payload, the OrbitDB key the identity names. The relay verifies such writers to keep
 * their entries. It has to refuse one whose JWS does not hold, and one whose JWS was made by
 * another key than the id names: with `@orbitdb/identity-provider-did` 1.0.2 both passed, so a
 * writer could claim any id, a `did:nostr` or another `did:key` included.
 */

const localOrbitDbDir = join(process.cwd(), 'orbitdb')
const base64url = (bytes) => Buffer.from(bytes).toString('base64url')

/** An Ed25519 `did:key` that signs JWS the way the DID provider's `signIdentity` does. */
function createDidKey() {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519')
  const raw = Buffer.from(publicKey.export({ format: 'jwk' }).x, 'base64url')
  const did = `did:key:${base58btc.encode(Buffer.concat([Buffer.from([0xed, 0x01]), raw]))}`
  const kid = `${did}#${did.slice('did:key:'.length)}`
  return {
    did,
    /** `<header>..<signature>` over `data` (hex), as `signatures.publicKey` holds it. */
    detachedJws(data) {
      const header = base64url(JSON.stringify({ alg: 'EdDSA', kid }))
      const payload = base64url(Buffer.from(data, 'hex'))
      const signature = base64url(sign(null, Buffer.from(`${header}.${payload}`), privateKey))
      return `${header}..${signature}`
    },
  }
}

/** A provider that claims `id` and answers `signIdentity` with `signIdentity(data)`. */
const claiming = (id, signIdentity) => async () => ({
  type: 'did',
  getId: async () => id,
  signIdentity,
})

/** A `did` identity on a key store of its own, filed in `ipfs` so the relay can look it up. */
async function createDidIdentity({ ipfs, id, signIdentity }) {
  const keystore = await KeyStore({ storage: await MemoryStorage() })
  const identities = await Identities({ keystore, ipfs })
  return identities.createIdentity({ provider: claiming(id, signIdentity) })
}

describe('did identities through the relay', function () {
  this.timeout(120000)

  let tempRoot
  let node
  let service
  let relayIdentities
  let verifyIdentityWithFallback
  let fallback
  let IPFSAccessController
  let unhandled = 0
  const countUnhandled = () => {
    unhandled++
  }

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'did-identity-'))
    const [{ DatabaseService }, shared, ipfsAccess, routing] = await Promise.all([
      import('../dist/services/database.js'),
      import('../dist/access/shared.js'),
      import('../dist/access/ipfs-access-controller.js'),
      import('../dist/identity/relay-verify-fallback.js'),
    ])
    verifyIdentityWithFallback = shared.verifyIdentityWithFallback
    IPFSAccessController = ipfsAccess.default
    fallback = routing.createRelayVerifyIdentityFallback(routing.defaultRelayVerifyIdentityDeps())

    node = await createHeliaNode()
    service = new DatabaseService()
    await service.initialize(node.ipfs, join(tempRoot, 'relay-orbitdb'))
    relayIdentities = service.orbitdb.identities
    process.on('unhandledRejection', countUnhandled)
  })

  after(async () => {
    process.off('unhandledRejection', countUnhandled)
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

  it('verify a did:key that signed its own OrbitDB key', async () => {
    const alice = createDidKey()
    const identity = await createDidIdentity({ ipfs: node.ipfs, id: alice.did, signIdentity: (data) => alice.detachedJws(data) })
    assert.equal(identity.type, 'did')
    assert.equal(identity.id, alice.did)

    assert.equal(await relayIdentities.verifyIdentity(identity), true)
    assert.equal(await verifyIdentityWithFallback(relayIdentities, identity), true)
    assert.equal(await fallback(identity), true)
  })

  describe('refuse a did identity whose JWS does not hold', () => {
    const victimDid = createDidKey().did
    const victimNostr = `did:nostr:${'ab'.repeat(32)}`
    const mallory = createDidKey()

    const forgeries = [
      {
        label: 'a did:nostr id, under a JWS that is not one',
        id: victimNostr,
        signIdentity: async () => 'eyJhbGciOiJFZERTQSJ9..AAAA',
      },
      {
        label: "a did:nostr id, under a valid JWS of the forger's own did:key",
        id: victimNostr,
        signIdentity: async (data) => mallory.detachedJws(data),
      },
      {
        label: "another did:key, under a valid JWS of the forger's own did:key",
        id: victimDid,
        signIdentity: async (data) => mallory.detachedJws(data),
      },
      {
        label: "the forger's own did:key, under a JWS over another OrbitDB key",
        id: mallory.did,
        signIdentity: async (data) => mallory.detachedJws(`${data[0] === '0' ? '1' : '0'}${data.slice(1)}`),
      },
    ]

    for (const { label, id, signIdentity } of forgeries) {
      it(label, async () => {
        const identity = await createDidIdentity({ ipfs: node.ipfs, id, signIdentity })
        assert.equal(identity.id, id)

        assert.equal(await relayIdentities.verifyIdentity(identity), false)
        assert.equal(await verifyIdentityWithFallback(relayIdentities, identity), false)
        assert.equal(await fallback(identity), false)
      })
    }

    it('and leave no check running after the answer', async () => {
      // 1.0.2 answered before its JWS check ended; the check then failed as an unhandled rejection.
      await new Promise((resolve) => setTimeout(resolve, 200))
      assert.equal(unhandled, 0)
    })
  })

  describe("the relay's ipfs access controller", () => {
    it('lets a did:key writer append, and refuses a writer that claims its id', async () => {
      const alice = createDidKey()
      const writer = await createDidIdentity({ ipfs: node.ipfs, id: alice.did, signIdentity: (data) => alice.detachedJws(data) })
      const mallory = createDidKey()
      const forger = await createDidIdentity({ ipfs: node.ipfs, id: alice.did, signIdentity: (data) => mallory.detachedJws(data) })
      assert.equal(forger.id, writer.id)

      const access = await IPFSAccessController({ write: [writer.id] })({
        orbitdb: service.orbitdb,
        identities: relayIdentities,
      })
      assert.equal(await access.canAppend({ identity: writer.hash }), true)
      assert.equal(await access.canAppend({ identity: forger.hash }), false)
    })
  })
})
