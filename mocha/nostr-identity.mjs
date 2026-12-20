import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { Identities, KeyStore, MemoryStorage } from '@orbitdb/core'
import {
  OrbitDBNostrIdentityProviderFunction as NostrProvider,
  buildStatement,
  checkNostrIdentity,
  idFromPubkey,
} from '@le-space/orbitdb-identity-provider-nostr'
import { createSoftwareSigner } from '@le-space/orbitdb-identity-provider-nostr/testing'

import {
  closeRelayServiceNode,
  createClient,
  createHeliaNode,
  createRelayServiceNode,
  stopClient,
  waitFor,
} from './lib/relay-replication-harness.mjs'

/**
 * A Nostr identity (`@le-space/orbitdb-identity-provider-nostr`, type `nostr`): a key in a
 * NIP-07 browser extension signs one statement that lets the browser's OrbitDB key write on
 * behalf of the Nostr key. pad offers it beside the passkey. The relay has to verify such
 * writers to keep their entries, and refuse a statement that does not hold.
 *
 * The extension is replaced by the package's software signer, which signs what it is asked.
 */

const localOrbitDbDir = join(process.cwd(), 'orbitdb')
const APP = 'pad.le-space.de'

/** A Nostr identity on a key store of its own, as an app makes it (device key in memory). */
async function createNostrIdentity({ ipfs, signer = createSoftwareSigner(), app = APP, provider } = {}) {
  const keystore = await KeyStore({ storage: await MemoryStorage() })
  const identities = await Identities({ keystore, ...(ipfs ? { ipfs } : {}) })
  const identity = await identities.createIdentity({ provider: provider ?? NostrProvider({ signer, app }) })
  return { identities, identity }
}

/**
 * A provider that claims `id` and answers with whatever `signIdentity` returns, so the
 * identity document is well formed (its own hash, a valid `signatures.id`) and only the
 * statement is wrong.
 */
const claiming = (id, signIdentity) => async () => ({
  type: 'nostr',
  getId: async () => id,
  signIdentity,
})

/** The statement for `data` as `signer` signs it, in the provider's output format. */
async function statementBy(signer, data, app = APP) {
  const { id, pubkey, created_at, kind, tags, content, sig } = await signer.signEvent(buildStatement({ app, data }))
  return JSON.stringify({ id, pubkey, created_at, kind, tags, content, sig })
}

describe('Nostr identities through the relay', function () {
  this.timeout(120000)

  let tempRoot
  let node
  let service
  let relayIdentities
  let verifyIdentityWithFallback
  let IPFSAccessController

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'nostr-identity-'))
    const [{ DatabaseService }, shared, ipfsAccess] = await Promise.all([
      import('../dist/services/database.js'),
      import('../dist/access/shared.js'),
      import('../dist/access/ipfs-access-controller.js'),
    ])
    verifyIdentityWithFallback = shared.verifyIdentityWithFallback
    IPFSAccessController = ipfsAccess.default

    node = await createHeliaNode()
    service = new DatabaseService()
    await service.initialize(node.ipfs, join(tempRoot, 'relay-orbitdb'))
    relayIdentities = service.orbitdb.identities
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
    it('verify a Nostr identity', async () => {
      const { identity } = await createNostrIdentity({ ipfs: node.ipfs })
      assert.equal(identity.type, 'nostr')
      assert.match(identity.id, /^did:nostr:[0-9a-f]{64}$/)

      assert.equal(await relayIdentities.verifyIdentity(identity), true)
      assert.equal(await verifyIdentityWithFallback(relayIdentities, identity), true)
    })

    it("verify a statement for any app, which that app's own check would refuse elsewhere", async () => {
      // The relay keeps what any app writes; each app accepts only its own name.
      const { identity } = await createNostrIdentity({ ipfs: node.ipfs, app: 'example.org' })

      assert.equal(await relayIdentities.verifyIdentity(identity), true)
      const inPad = await checkNostrIdentity(identity, { apps: [APP] })
      assert.equal(inPad.valid, false)
    })

    describe('refuse a statement that does not hold', () => {
      let victimSigner
      let victimId

      before(async () => {
        victimSigner = createSoftwareSigner()
        victimId = idFromPubkey(await victimSigner.getPublicKey())
      })

      const forgeries = [
        {
          label: 'signed by another Nostr key than the id names',
          reason: /another key than the id names/,
          provider: () => {
            const mallory = createSoftwareSigner()
            return claiming(victimId, (data) => statementBy(mallory, data))
          },
        },
        {
          label: "the victim's own statement, made for another device key",
          reason: /another device key/,
          provider: async () => {
            const { identity: victim } = await createNostrIdentity({ signer: victimSigner })
            return claiming(victimId, async () => victim.signatures.publicKey)
          },
        },
        {
          label: 'a changed signature',
          reason: /signature/,
          provider: () =>
            claiming(victimId, async (data) => {
              const statement = JSON.parse(await statementBy(victimSigner, data))
              const last = statement.sig.at(-1)
              statement.sig = statement.sig.slice(0, -1) + (last === '0' ? '1' : '0')
              return JSON.stringify(statement)
            }),
        },
      ]

      for (const { label, reason, provider } of forgeries) {
        it(label, async () => {
          const { identity } = await createNostrIdentity({ ipfs: node.ipfs, provider: await provider() })
          assert.equal(identity.id, victimId)

          const check = await checkNostrIdentity(identity)
          assert.equal(check.valid, false)
          assert.match(check.reason, reason)

          assert.equal(await relayIdentities.verifyIdentity(identity), false)
          assert.equal(await verifyIdentityWithFallback(relayIdentities, identity), false)
        })
      }
    })
  })

  describe("the relay's ipfs access controller", () => {
    it('lets a Nostr writer append, and refuses a writer under a forged statement', async () => {
      const { identity: writer } = await createNostrIdentity({ ipfs: node.ipfs })
      const mallory = createSoftwareSigner()
      const { identity: forger } = await createNostrIdentity({
        ipfs: node.ipfs,
        provider: claiming(writer.id, (data) => statementBy(mallory, data)),
      })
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

describe('replication of Nostr writers through a relay', function () {
  this.timeout(180000)

  let tempRoot
  let relay
  let pinning
  /** Every writer identity the relay verified, and the answer. */
  const verified = []

  before(async () => {
    await rm(localOrbitDbDir, { recursive: true, force: true })
    tempRoot = await mkdtemp(join(tmpdir(), 'nostr-identity-replication-'))
    // Away from the ports other local suites use (4411-4451, 29300-29323, 31001-32000).
    const wsPort = 33001 + Math.floor(Math.random() * 1000)
    relay = await createRelayServiceNode({ storageDir: join(tempRoot, 'relay'), wsPort, tcpPort: wsPort - 1 })
    pinning = relay.libp2p.services.orbitdbReplication.createPinningHttpHandlers()

    // The relay's access controllers verify each writer through these identities.
    const identities = relay.libp2p.services.orbitdbReplication.orbitdb.identities
    const verifyIdentity = identities.verifyIdentity
    identities.verifyIdentity = async (identity) => {
      const ok = await verifyIdentity(identity)
      verified.push({ hash: identity?.hash, ok })
      return ok
    }
  })

  after(async () => {
    if (relay) await closeRelayServiceNode(relay)
    await rm(localOrbitDbDir, { recursive: true, force: true })
    if (tempRoot) await rm(tempRoot, { recursive: true, force: true })
  })

  it('keeps the entry of a Nostr writer', async () => {
    let client
    try {
      client = await createClient(join(tempRoot, 'alice'), {
        makeIdentity: (ipfs) => createNostrIdentity({ ipfs }),
      })
      assert.equal(client.orbitdb.identity.type, 'nostr')

      await client.libp2p.dial(relay.relayAddr)
      const db = await client.orbitdb.open('nostr-writer', { type: 'events' })
      const hash = await db.add({ text: 'written under a Nostr identity' })

      let result
      await waitFor(async () => {
        result = await pinning.syncDatabase(db.address)
        return result.ok && (result.entryCount ?? 0) >= 1
      }, 60000, 1000).catch((error) => {
        throw new Error(`${error.message}; last sync result: ${JSON.stringify(result)}`)
      })

      const held = await pinning.hasEntry(db.address, hash)
      assert.equal(held.hasEntry, true, JSON.stringify(held))
      assert.ok(
        verified.some((v) => v.hash === client.orbitdb.identity.hash && v.ok === true),
        'the relay verified the Nostr writer',
      )
    } finally {
      if (client) await stopClient(client)
    }
  })

  it('refuses the entry of a writer that claims a Nostr key under a statement signed by another', async () => {
    const victim = createSoftwareSigner()
    const victimId = idFromPubkey(await victim.getPublicKey())
    const mallory = createSoftwareSigner()

    let client
    try {
      client = await createClient(join(tempRoot, 'mallory'), {
        makeIdentity: async (ipfs) => {
          const { identities, identity } = await createNostrIdentity({
            ipfs,
            provider: claiming(victimId, (data) => statementBy(mallory, data)),
          })
          // Her own node does not check her; the relay has to.
          return { identities: { ...identities, verifyIdentity: async () => true }, identity }
        },
      })
      const forger = client.orbitdb.identity
      assert.equal(forger.id, victimId)

      await client.libp2p.dial(relay.relayAddr)
      const db = await client.orbitdb.open('nostr-forger', { type: 'events' })
      const hash = await db.add({ text: 'written as someone else' })

      // The entry has to reach the relay, or a refusal proves nothing.
      await waitFor(async () => {
        await pinning.syncDatabase(db.address)
        return verified.some((v) => v.hash === forger.hash)
      }, 60000, 1000).catch((error) => {
        throw new Error(`the relay never verified the forged writer: ${error.message}`)
      })

      const answers = verified.filter((v) => v.hash === forger.hash)
      assert.ok(answers.every((v) => v.ok === false), JSON.stringify(answers))
      const held = await pinning.hasEntry(db.address, hash)
      assert.notEqual(held.hasEntry, true, JSON.stringify(held))
    } finally {
      if (client) await stopClient(client)
    }
  })
})
