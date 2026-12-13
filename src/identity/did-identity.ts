/**
 * Verification of OrbitDB identities of type `did`.
 *
 * Such an identity is an OrbitDB signing key (`publicKey`) together with the
 * DID it speaks for (`id`). What ties the two is `signatures.publicKey`: a JWS
 * with detached payload, made by the DID, over `publicKey + signatures.id`
 * (`@orbitdb/identity-provider-did` creates it in `signIdentity`). OrbitDB
 * itself only checks that `publicKey` signed `id`, so this proof is the whole
 * of what makes the identity the DID's.
 *
 * The relay therefore accepts a `did` identity only when
 *
 * 1. the JWS verifies against the key of the DID named in its header, and
 * 2. that DID is the identity's `id`.
 *
 * Anything else is a refusal: a proof that cannot be parsed, a DID that does
 * not resolve, a signature over other data. Every failure ends in `false`; no
 * error and no rejected promise leaves this function.
 *
 * `@orbitdb/identity-provider-did` 1.0.2 is not used for verification because
 * its `verifyIdentity` does not wait for the JWS check and does not compare the
 * signer with the identity. Identities it creates verify here unchanged.
 */
import { DID } from 'dids'
import * as KeyDIDResolver from 'key-did-resolver'
import { fromString as uint8ArrayFromString } from 'uint8arrays/from-string'
import { toString as uint8ArrayToString } from 'uint8arrays/to-string'

export const DID_IDENTITY_TYPE = 'did'

/** Upper bound for a proof; a `did:key` JWS is under 300 characters. */
const MAX_PROOF_LENGTH = 8192

let verifier: DID | null = null

/** Resolves `did:key`, the method the relay's apps use. */
function didVerifier(): DID {
  verifier ??= new DID({ resolver: KeyDIDResolver.getResolver() })
  return verifier
}

/** The DID of a DID URL: `did:key:z6Mk…#z6Mk…` → `did:key:z6Mk…`. */
function didOf(didUrl: unknown): string | null {
  if (typeof didUrl !== 'string') return null
  const end = didUrl.search(/[#?/]/)
  return end === -1 ? didUrl : didUrl.slice(0, end)
}

/**
 * @returns true when `identity.signatures.publicKey` is a JWS by `identity.id`
 * over `identity.publicKey + identity.signatures.id`; false in every other case.
 */
export async function verifyDidIdentity(identity: any): Promise<boolean> {
  try {
    const id = identity?.id
    const publicKey = identity?.publicKey
    const idSignature = identity?.signatures?.id
    const proof = identity?.signatures?.publicKey
    if (
      typeof id !== 'string' || !id.startsWith('did:') ||
      typeof publicKey !== 'string' || publicKey === '' ||
      typeof idSignature !== 'string' || idSignature === '' ||
      typeof proof !== 'string' || proof.length > MAX_PROOF_LENGTH
    ) {
      return false
    }

    // `<protected header>..<signature>`: a compact JWS with the payload left out
    const parts = proof.split('.')
    if (parts.length !== 3 || parts[0] === '' || parts[1] !== '' || parts[2] === '') {
      return false
    }

    const payload = uint8ArrayToString(uint8ArrayFromString(publicKey + idSignature, 'base16'), 'base64url')
    const jws = `${parts[0]}.${payload}.${parts[2]}`

    // throws unless the signature is valid for the key the header names;
    // `issuer` makes it refuse a signer that is not (a controller of) `id`
    const { kid, didResolutionResult } = await didVerifier().verifyJWS(jws, { issuer: id })

    // and, independent of how the library reads `issuer`: the signer is `id`
    const signer = didResolutionResult?.didDocument?.id
    return signer === id && didOf(kid) === id
  } catch {
    return false
  }
}

/**
 * The provider the relay registers with OrbitDB for type `did`. The relay only
 * verifies identities; it never creates one of this type.
 */
export const RelayDidIdentityProvider = {
  type: DID_IDENTITY_TYPE,
  verifyIdentity: verifyDidIdentity,
}
