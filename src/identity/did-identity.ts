import OrbitDBIdentityProviderDID from '@orbitdb/identity-provider-did'

/**
 * Verify an identity of type `did`: a `did:key` that signed, as a JWS, the OrbitDB key the
 * identity names.
 *
 * `@orbitdb/identity-provider-did` 1.0.2 returned `true` before its JWS check had finished, and
 * never compared the key that signed with `identity.id`, so any id passed. From 1.0.3 it waits
 * for the check and requires the signer to be the id. The relay keeps two guards of its own, so
 * a change of that dependency cannot open it again:
 *
 * - the id has to be a `did:key`, the only DID method the relay resolves;
 * - an error is a refusal, and so is any answer but `true`.
 *
 * The resolver is set by {@link DatabaseService.initialize}.
 */
export async function verifyDidIdentity(identity: any): Promise<boolean> {
  if (typeof identity?.id !== 'string' || !identity.id.startsWith('did:key:')) return false
  try {
    return (await OrbitDBIdentityProviderDID.verifyIdentity(identity)) === true
  } catch {
    return false
  }
}
