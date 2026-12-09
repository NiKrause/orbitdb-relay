# Concept: Paid Pinning over Lightning

Status: **concept for review, not an implementation plan.** Nothing here is built.
Written 2026-12-07. It answers the seven questions of the request below, proposes
one design, names what was rejected and why, and ends with the decisions that are
the user's to make. No code moves until those are taken.

> Concept: Satoshi / Lightning-based pinning (DBs + IPFS files), a payment layer for orbitdb-relay
> 1. A passkey wallet via PRF, e.g. deContact, receives funds
> 2. OrbitDB relays announce their services via UCEP (region, location, reputation, price in sat/EUR/USD per MB/GB)
> 3. Choosing the number of copies on different OrbitDB relays
> 4. Unlocking the OrbitDB relays via a Lightning invoice or a libp2p stream?
> 5. Showing how long data is currently secured, how many MB, etc.
> 6. Which modules need to change? OrbitDB-Relay
> 7. A new module that works with OrbitDB in the browser on OrbitDB payment and the marketplace (which relays are available where, what they cost), and whether they have actually replicated the data. (This should be testable too!)
>
> *(Translated from the German original.)*

It builds on, and does not replace:

- `implementation-plan-storage-inventory-and-retention.md` — S1–S7. A **paid lease is
  the lease of S6**, with a price attached. Its owner model, the `retain:
  'history' | 'presence'` field and the three deletion operations of S7 are reused
  as they are.
- `s4-storage-measurement.md` — the only real figures we have; the price example
  below is built from them.
- Issue #53 (verifiable relay hosting) — registry counter-signature (Stage 1),
  prober attestations (Stage 2), "presence, not storage", and the honest limit of
  what a storage proof can show.
- Issue #61 (`/le-space/pin/1.0.0`) — the libp2p protocol for app-facing calls. This
  concept proposes to build it **as a UCEP extension** instead of a bespoke
  protocol, and to put the paid commands on the same stream.
- UCEP — the *Universal Connectivity Extension Protocol*
  (https://github.com/Le-Space/ucep-spec, `ucep.md` and `ucep-auth.md`, revision 2;
  reference library `@le-space/ucep`). Not UCAN: UCEP is pull-only discovery of
  libp2p "extensions" with a manifest, one request/one response per stream, and
  PeerId-bound grants created by pairing.

## The design in one picture

```mermaid
flowchart LR
  subgraph Browser["Browser (local-first app)"]
    App["OrbitDB app<br/>(deContact, orbit-blog, …)"]
    Market["@le-space/pinning-market<br/>(new module)"]
    Wallet["Wallet adapter<br/>PRF-Cashu · NWC · WebLN · QR"]
    App --> Market
    Market --> Wallet
  end

  Registry[("Aleph registry<br/>relay-bootstrap-v2<br/>addresses + 'pinning' hint")]
  Attest[("Attestation channel<br/>prober results, issue 53")]

  subgraph Relays["orbitdb-relays (N copies, different operators)"]
    R1["relay A<br/>/uc/extension/pinning/0.1.0"]
    R2["relay B"]
    R3["relay C"]
  end

  LN(("Lightning<br/>network"))
  Op["Operator wallet<br/>(NWC / LND / CLN)"]

  Market -- "1 discover: who exists, where" --> Registry
  Market -- "reputation hints" --> Attest
  Market -- "2 UCEP: offer · quote · lease-status · prove · has" --> R1
  Market -- "UCEP" --> R2
  Market -- "UCEP" --> R3
  Wallet -- "3 pays BOLT11 (hold invoice)" --> LN
  LN -- "HTLC" --> Op
  R1 -- "make / settle / cancel invoice" --> Op
  App -. "4 OrbitDB replication (gossipsub, heads, bitswap)" .- R1
  App -. "replication" .- R2
```

Four channels, each carrying one thing:

| Channel | Carries | Why this one |
| --- | --- | --- |
| Aleph registry (`relay-bootstrap-v2`) | that a relay exists, its addresses, its operator wallet, a `pinning` capability hint | already there; signed; public. **No prices** (see point 2) |
| UCEP stream `/uc/extension/pinning/<ver>` | offer, quote + invoice, lease status, replication challenges, owner-signed delete | Noise-authenticated by PeerId, works on every transport incl. AutoTLS and relayed connections, no CORS, no second origin (#61) |
| Lightning | the money, and nothing else: one BOLT11 **hold** invoice per copy and period | any wallet can pay a BOLT11; the hold lets the relay take the money only after it has the data |
| OrbitDB replication | the data itself | unchanged; the relay replicates as it does today |

## 1. A passkey wallet that receives funds

### What exists

Checked on 2026-12-07 against `orbitdb-identity-provider-webauthn-did` 0.14.1 and
deContact `origin/main` (c008ca4):

- **The provider already uses PRF**, with `eval.first` and a fixed per-RP input
  `SHA-256("orbitdb-identity-provider-webauthn-did:prf:v2:" + rpId)`
  (`src/webauthn/prf-input.js`). Everything else is HKDF-SHA256 over that output
  with domain-separating `info` strings (`src/keystore/prf-keys.js`,
  `deriveSubkey(prf, info)`): the derived OrbitDB signing key
  (`…:signing-key:v1`), the keystore encryption key (`orbitdb/keystore-prf`).
  A PRF-less authenticator is refused.
- **deContact does not use the raw PRF output as its identity.** It keeps one
  **vault root** (32 bytes; for a new vault, the first passkey's PRF output) sealed
  in one slot per passkey, plus a BIP39 recovery-words slot, device linking and a
  vault file (`src/lib/identity/vault.js`). Its identity is
  `createSecretSigner(root, { info: 'decontact/identity/v1' })`, an Ed25519
  `did:key`; sealing keys come from the same root under `decontact/seal/v1`.
- **No wallet, Lightning, Cashu or Nostr code** exists in either.
- **The libp2p PeerId is random per device** and unrelated to the passkey
  (deContact lets `@helia/libp2p` create and persist it). That is why point 4 binds
  a lease to the owner identity and the receipt, not to a PeerId.

Two facts from outside decide the design:

- **PRF output is not reliably identical across synced devices.** Apple says it
  should be; developers report iPhone-created passkeys giving a different PRF result
  on a Mac, and across iOS versions (Apple developer forum thread 822523, 2026). A
  wallet whose only copy of the seed is "PRF of this passkey" can lose its funds on
  a device change.
- **deContact's vault already solves that**: the passkey only *unlocks* the root;
  the root survives as recovery words and in the other passkeys' slots.

So the wallet seed must **not** be the PRF output. It is a subkey of the vault
root: `walletSeed = HKDF(root, info = 'decontact/wallet/v1')` (32 bytes, used as
BIP39 entropy where a library wants a mnemonic). It inherits every recovery path
deContact already has, and the PRF quirk above stops mattering. For apps without a
vault, the provider's `deriveSubkey` can produce the same from PRF — with the
warning that they then need a backup of their own.

### Options

| Option | Browser-only | Custody | Recovery when the passkey is lost | CI without real money | Verdict |
| --- | --- | --- | --- | --- | --- |
| **External wallet via QR / BOLT11** (any wallet, WebLN if present) | yes | user's own | not our problem | trivial (fake / regtest) | **always available**, the baseline; no auto-renewal |
| **Nostr Wallet Connect** (NIP-47) to the user's wallet (Alby Hub etc.) | yes, websockets only | user's own | the connection secret is encrypted under `HKDF(root, 'decontact/nwc/v1')`; lost → make a new connection, no funds lost | hosted faucet (`faucet.nwc.dev`) or a self-hosted wallet on regtest (unverified) | **recommended for auto-renewal**: budgets (`max_amount`, monthly renewal in Alby's implementation) match a monthly fee exactly |
| **Cashu ecash, NUT-13 seed = wallet seed** (`cashu-ts`) | yes, pure TS over HTTP | **the mint** holds the funds | NUT-09 restore from the seed, if the mint URL is known and the mint still supports restore | excellent: `cdk-mintd` / nutshell with a fake Lightning backend, no node | **recommended as the built-in "passkey wallet"** for small balances; funding = a mint quote's BOLT11 paid from anywhere |
| **Breez SDK – Spark**, mnemonic = wallet seed | yes (WASM, IndexedDB) | statechain: one honest operator, unilateral exit | from the seed | **weak**: no Lightning on Spark regtest; vendor docs say to test Lightning on mainnet | strongest self-custody; blocked on our "never real money in tests" rule until a local environment exists |
| Breez SDK – Liquid (Boltz swaps) | yes | Liquid federation + swap | from the seed | unverified | fixed swap fee (~50 sat) is too much on 100-sat payments |
| Lightning Labs Wavelength (Ark, WASM in a worker) | yes | Ark operator, unilateral exit | 16 bytes caller-supplied entropy | signet/testnet open | **alpha** (announced 2026-07-21); watch |
| LDK in WASM, Greenlight, Mutiny | no / no / dead | — | — | — | out: no supported browser target; Mutiny shut down in 2024 |

### Recommendation

- The module defines one `Wallet` interface (`payInvoice(bolt11) → { preimage? }`,
  optional `balance()`, `receive(amountSat) → bolt11`), and apps choose adapters.
- **v1 ships only non-custodial adapters**: QR/WebLN and NWC. Le Space holds no
  funds and no wallet keys, and point 4 works with any wallet in the world.
- **The "passkey wallet that receives funds" of point 1 is Cashu**, seeded from
  deContact's vault root, labelled as pocket money (a balance cap in the UI), on a
  **test mint first** (P3). Receiving funds = a mint quote: the wallet shows a
  BOLT11, anyone pays it, ecash appears. Paying a relay = melt against the relay's
  hold invoice. Which mint, and whether Le Space must never run one itself, is a
  legal and product decision (see open decisions) — running one makes us a
  custodian.
- **Spark stays the self-custodial alternative**, re-evaluated when its Lightning
  paths can run without mainnet.
- Not verified and needed before P3: whether a Cashu melt returns the preimage
  (the receipt does not depend on it, the "who paid" proof does).

## 2. How relays announce their service

UCEP decides half of this question by itself: **discovery in UCEP is pull, never
broadcast**, and "how peers find each other's addresses" is out of its scope. A
consumer learns that a peer offers an extension from identify's protocol list
(`/uc/extension/pinning/0.1.0`), then fetches the manifest and calls commands.
So the announcement has two layers, and the question is only which field goes
where.

```mermaid
flowchart TB
  A["Aleph registry post (relay-bootstrap-v2)<br/>peerId · multiaddrs · ownerAddress · publisherAddress<br/>+ services: ['ucep:pinning/0.1'] · + region (coarse, declared)"]
  B["UCEP manifest (public)<br/>commands, scopes, limits, pairing modes"]
  C["UCEP command offer (public, signed by the relay's libp2p key)<br/>prices in sat · fiat peg · region · retain modes · limits · payment methods · validUntil"]
  D["Attestations (separate channel, other wallets)<br/>uptime · reachability · challenge pass rate · measured region"]
  A -->|"dial addresses"| B --> C
  D -.->|"reputation, never from the relay itself"| C
```

**Recommendation: addresses in the registry, prices on the stream, reputation from
someone else.**

- **Registry (extend `relay-bootstrap-v2` minimally).** Add a `services` hint
  (`["ucep:pinning/0.1"]`) so a client can pick candidates before dialing, and a
  *declared* coarse `region` (ISO country + continent) for filtering. Nothing that
  changes often and nothing that money depends on. Reasons:
  - Aleph posts are never de-registered (`broadcast_forget` returns 422, see the
    trust-gate notes), so a price in a post is a price that never goes away.
  - The registry still passes unverified entries (`requireDualKeyAttestation:
    false`) and `*.2n6.me` is wildcard DNS. Before money follows a registration,
    #53 Stage 1 (the libp2p key counter-signs the wallet's claim) must be in place,
    and paid discovery must run with dual-key attestation **required**.
  - `publisherAddress`/`ownerAddress` remain what they are: who operates the relay.
    The *Lightning* payee is whoever issues the invoice on the authenticated stream,
    so no payout address has to be published at all.
- **Prices in a signed `offer`.** The relay answers a public UCEP command `offer`
  with a record signed by its libp2p key. The signature matters even though the
  stream is already authenticated: the client keeps the offer as evidence of what
  was promised, and can show it to a prober or another user.

  ```jsonc
  {
    "offerId": "01JF…",                       // ULID
    "relay": "12D3KooW…",
    "region": { "country": "DE", "continent": "EU", "source": "declared" },
    "price": {
      "unit": "sat",
      "baseSatPerDbMonth": 100,               // presence: the always-on peer (#53)
      "satPerMbMonth": 1,                     // storage: entries + attributed media
      "peg": { "currency": "EUR", "baseCentsPerDbMonth": 9 }  // optional, see below
    },
    "terms": { "minMonths": 1, "maxMonths": 12, "maxBytesPerLease": 1073741824,
               "retain": ["history", "presence"], "graceDays": 14 },
    "payment": ["bolt11-hold", "bolt11"],
    "validUntil": "2026-12-08T00:00:00Z",
    "sig": "…"                                 // Ed25519 over the canonical JSON
  }
  ```

- **Sat is the unit of account; EUR/USD are display.** The relay invoices in sat,
  so the offer states sat. Operators pay their own costs in fiat (Aleph credits are
  dollar-denominated), so an offer may declare a **peg**: the relay converts the peg
  to sat at quote time and the quote is fixed for the lease term. The browser shows
  EUR/USD from a rate source the user chooses, labelled as an estimate. Rejected:
  fiat as the unit of account — it makes every invoice depend on an exchange-rate
  oracle the client cannot verify.
- **Location** is declared, then checked: a prober measures round-trip time from
  known vantage points and attests "consistent with EU" or not. Exact location is
  neither needed nor wise to publish.
- **Reputation is never self-reported.** It is what #53 Stage 2 provides: probers
  with their own wallets publish signed results (reachability per transport,
  reservation granted, has-entry spot checks, uptime) into a separate channel, and
  the client weighs the attestors it chooses. Our own Prometheus/Grafana
  (`monitoring.le-space.de`) is the operator's view of its own relay; it is a good
  *input* for a prober we run, never the reputation a customer sees for us. A
  client also keeps its own history: every challenge it ran against a relay (see
  point 7) is a local reputation record that no one can fake.

Rejected: **prices in the Aleph record** (stale forever, manipulable by whoever
can post, one signed post per price change); **a gossipsub "market" topic**
(UCEP explicitly excludes broadcast discovery, and a topic anyone can publish to is
a spam channel); **UCAN-signed offers** (nothing in our stack uses UCAN, and the
offer needs no delegation — it is a signed statement by one key).

## 3. Choosing the number of copies

The user picks **N** (default 2, maximum the number of acceptable offers). The
module proposes a set; the user can change it.

Selection, in order:

1. Filter: offer valid, `pinning` extension answers, region filter met, price
   under the user's cap, reputation above the user's floor (or "unrated" allowed).
2. Diversity before price: no two copies with the same `ownerAddress`, prefer
   different countries and — when a prober has attested it — different ASNs. #53 is
   explicit that replication factor buys **failure independence**, not proof;
   three copies at one operator are one copy.
3. Then cheapest per unit.

What the user is told, plainly: N copies protect against N−1 relays disappearing
or cheating. They do not prove that N physical copies exist (see point 7, "what a
proof cannot show"). The browser itself stays a copy too — local-first.

A copy can be added or dropped at any time; leases are per relay, so "3 copies"
is three independent leases with one plan id that groups them in the UI.

## 4. Unlocking a relay: invoice, stream, or token?

The real question is three questions: where the price is negotiated, how the
money moves, and what the client holds afterwards to prove the lease is theirs.

### Recommendation

- **Negotiation on the UCEP stream**, `quote` command.
- **Money as a BOLT11 *hold* invoice** returned in the quote, paid by any wallet.
- **The relay activates the lease and settles the invoice only after its first
  successful sync** of the database; if the sync fails it cancels the invoice and
  the money never leaves the payer. With 42 % of syncs failing on the live relay
  (S4 finding 3), "pay, then find out" would be a refund machine.
- **Afterwards the client holds** the signed lease receipt and the payment
  preimage. Owner actions additionally need a signature by an identity the
  database's own access controller admits — S7's recommendation, unchanged.

```mermaid
sequenceDiagram
  autonumber
  participant B as Browser (pinning-market)
  participant W as Wallet
  participant R as Relay (UCEP pinning)
  participant L as Operator LN backend
  B->>R: quote { dbAddress, months, maxBytes, retain, owner? }
  R->>L: create hold invoice (amount, payment_hash = H(preimage))
  R-->>B: Quote { quoteId, priceSat, bolt11, expiresAt, terms }
  B->>W: pay bolt11
  W-->>L: HTLC accepted (funds locked, not yet taken)
  L-->>R: invoice ACCEPTED
  R->>R: open + sync db (≤ maxBytes), pin, record lease (S2 inventory + S6 owner)
  alt first sync succeeded
    R->>L: settle (reveal preimage)
    L-->>W: preimage → payment complete
    R-->>B: lease-status → active { leaseId, paidUntil, bytes, heads, receipt }
  else sync failed / over maxBytes
    R->>L: cancel → HTLC returns to payer
    R-->>B: lease-status → cancelled { reason }
  end
```

The quote is answered with a `requestId`-keyed handle; the browser polls
`lease-status` (UCEP's pattern for long commands — it limits a single answer to
60 s, and an HTLC can wait minutes).

**Timing limit worth knowing:** a hold invoice locks liquidity along the route.
Holding for minutes is normal; holding for hours makes routing nodes unhappy and
the CLTV expiry bounds it anyway. So the relay must cap the sync it attempts while
holding (e.g. 5 minutes); a database that needs longer is quoted as a plain
invoice with a stated "no sync guarantee" or refused.

### Who issues the access token, and how the relay checks it

The relay issues it, and it is the relay's own record, not a bearer secret floating
around:

- **Lease receipt**: `{ leaseId, relay, dbAddress, owner?, maxBytes, retain,
  paidUntil, payment_hash, offerId }` signed by the relay's libp2p key. Proves to a
  third party what the relay promised; the client stores it with the database.
- **Preimage**: only the payer learns it, and only on settlement. It proves *who
  paid*. Presenting `{leaseId, preimage}` is enough for read-only status of a lease
  and for renewal to a different wallet.
- **Owner signature**: delete, change `retain`, change `maxBytes` — signed by an
  OrbitDB identity the database's access controller admits as writer
  (`verifyDelegationWriterIdentity`, `src/access/shared.ts`). A payer who is not the
  owner (a sponsor) can pay and extend, never delete.

**Relation to UCEP's authorization model.** UCEP revision 2 authorizes scoped
commands by `connection.remotePeer` only, through grants created by pairing. A
browser's PeerId is ephemeral and unrelated to the OrbitDB identity (S7, "Who may
ask"), so binding a paid lease to it would lose the lease with a cleared tab. This
concept therefore declares the pinning commands **public at the UCEP level** and
authorizes inside the command (preimage, owner signature). That is allowed by
UCEP (public commands may validate their arguments), but it is a second
authorization model next to UCEP's. The clean fix is a UCEP revision-3 proposal —
a `PAYMENT` pairing mode whose grant carries a `did` binding to the owner identity
— listed under open decisions; it is not needed for a first version.

### What happens on non-payment and on expiry

```mermaid
stateDiagram-v2
  [*] --> quoted: quote
  quoted --> lapsed_quote: invoice expires unpaid
  quoted --> held: HTLC accepted
  held --> cancelled: sync failed / too large → HTLC returned
  held --> active: first sync ok → settle
  active --> active: renew (any payer)
  active --> grace: paidUntil reached
  grace --> active: renew within graceDays
  grace --> expired: graceDays over
  active --> deleted: owner delete (S7 op 1)
  expired --> deleted: lease expiry (S7 op 2: audited, dry-run)
  deleted --> [*]
  lapsed_quote --> [*]
  cancelled --> [*]
```

- **Never paid**: nothing happens. The quote lapses; the relay never synced.
- **Paid period over**: the lease enters **grace** (default 14 days, in the offer):
  data kept, the database still replicated, `lease-status` says `grace`, the client
  warns. Renewal within grace continues the same lease.
- **Grace over**: the lease is **expired** and the database falls back to whatever
  else covers it — another lease, a free tier, an operator allowlist (S5) — and if
  nothing does, it becomes input to **S7 operation 2** (lease expiry), with its audit
  trail and dry run. Deletion is never instant and never silent.
- **Owner deletes**: S7 operation 1. No refund by default (open decision).

### Rejected

- **A libp2p payment stream** (pay-per-interval, e.g. keysend every hour while
  connected). A browser tab is not always open; storage must outlive the tab. It
  also needs a wallet that pays unattended, which is the riskiest thing a browser
  wallet can be allowed to do.
- **L402 over HTTP** (HTTP 402 + macaroon + preimage, e.g. Aperture). The idea —
  "the preimage is the proof of payment, caveats restrict the token" — is adopted
  above. The transport is not: the app-facing HTTP surface is being retired (#61),
  and L402 assumes a server origin the browser calls. A macaroon adds attenuation
  we have no use for yet; the signed receipt is simpler.
- **Plain (non-hold) invoice first, pin afterwards.** Simpler, but with today's
  sync failure rate it makes refunds routine, and Lightning has no refund primitive.
  Kept as fallback for wallets/backends that cannot do hold invoices.
- **Pay out of band, then tell the relay a payment_hash.** Same as above without
  the binding of invoice to quote; nothing gained.
- **UCEP pairing as the unlock** (invitation secret or SAS). Pairing proves a human
  approved a peer; it does not move money, and in-band SAS needs the operator to be
  present.

## 5. Showing how long, how much, how many

The status a user sees is computed in the browser from three sources: the lease
receipts it holds, the relays' `lease-status` answers, and its own verification
history. Nothing is shown that a relay merely asserted without saying so.

```
  My data · Blog "Travel notes"
  ┌──────────────────────────────────────────────────────────────┐
  │ Secured until 7 June 2027  (3 of 3 copies paid)              │
  │ 0.11 MB · 412 entries · mode: full history                   │
  │ 3 copies verified at 14:02 (8 samples per relay)             │
  ├──────────────────────────────────────────────────────────────┤
  │ relay A · DE · until 2027-06-07 · ✔ 14:02 · 0.11 MB          │
  │ relay B · FI · until 2027-06-07 · ✔ 14:02 · 0.11 MB          │
  │ relay C · NL · until 2027-03-01 · ✔ 14:01 · 0.11 MB ⚠ earlier│
  └──────────────────────────────────────────────────────────────┘
  Cost: 300 sat/month (≈ $0.30 · estimated rate)  · balance lasts until Oct 2027
```

Definitions, so the numbers mean one thing:

- **Secured until** = the date until which at least the user's chosen number of
  copies is paid. With copies ending on different dates the line splits ("3 copies
  until 1 March, 2 until 7 June").
- **MB** = the relay's count for this lease (S2 inventory bytes: entries + attributed
  media), shown next to the browser's own count of the same blocks. A difference
  over a tolerance is flagged, never silently averaged.
- **Verified at** = time of the last challenge the *browser itself* ran and the
  relay passed (point 7). A relay's own "I have it" is shown as "reported", not as
  "verified".
- **Balance lasts until** = wallet balance ÷ monthly cost, if the wallet can tell
  its balance.

## 6 and 7. Modules: what changes, what is new

```mermaid
flowchart LR
  subgraph new["NEW"]
    PM["@le-space/pinning-market<br/>browser + Node"]
  end
  subgraph changed["CHANGED"]
    OR["orbitdb-relay"]
    AB["@le-space/aleph-bootstrap<br/>(NiKrause/relay-button)"]
    IP["orbitdb-identity-provider-webauthn-did"]
    DC["deContact / apps"]
    UJ["ucep-spec / @le-space/ucep"]
  end
  PM --> OR
  PM --> AB
  PM --> IP
  DC --> PM
  OR --> UJ
  PM --> UJ
```

### orbitdb-relay (by file)

| File | Change |
| --- | --- |
| `src/services/pinning-extension.ts` *(new)* | UCEP provider for `pinning`: `offer`, `quote`, `lease-status`, `lease-renew`, `lease-update`, `lease-delete`, `has`, `prove`. Replaces the planned `/le-space/pin/1.0.0` of #61, which exists on no branch yet (`has` and `hold` become `has` and `quote`). Built on `@le-space/ucep` `createProvider`; the relay does not depend on it today. |
| `src/services/lease-store.ts` *(new)* | Datastore-backed leases: state machine above, receipts, payment hashes. This is S6's `Grant` made concrete; one record per (relay, db, period). |
| `src/payments/backend.ts` *(new)* + `nwc.ts`, `lnd.ts`, `fake.ts` | `PaymentBackend` interface: `createHoldInvoice`, `onAccepted`, `settle`, `cancel`, `createInvoice`, `lookup`, `network()`. `fake` is the default in tests; nothing defaults to mainnet. |
| `src/config/pricing-env.ts` *(new)* | Prices, peg, region, grace days, payment backend and its secret (`RELAY_PAYMENT_*`), `RELAY_PAYMENT_NETWORK` (refuses `mainnet` unless set explicitly). |
| `src/config/libp2p.ts` | Register the UCEP service (one protocol id in identify, not one per database — no #51 impact). |
| `src/services/database.ts` | Admission goes through the lease (`ReplicationPolicy.authorize` of S5); lease activation triggers open + sync + pin with owner; `maxBytes` enforced after sync; expiry feeds S7. |
| `src/services/storage-inventory.ts` | Record gains `owner`, `leaseIds`, `bytes` per database and media CID — S2's "authorizing identity when known" filled in. |
| `src/services/storage-usage.ts` | Per-database byte count for metering (S3 has totals; leases need per-database). |
| `src/access/shared.ts` | Reused, not changed: `verifyDelegationWriterIdentity` checks owner-signed lease commands. |
| `src/http/pinning-http.ts` | `GET /pinning/leases` (`operator-read`); `Deprecation` header on app-facing `/pinning/sync` and `/pinning/has-entry` once the extension ships (#61). |
| `src/services/metrics.ts` | Gauges: leases by state, bytes under lease, sat settled/cancelled, challenge pass/fail per window. |
| `mocha/` | New suites on the replication harness (see testing). |

### Other existing packages

- **`@le-space/aleph-bootstrap`** (source in NiKrause/relay-button): `services` and
  `region` fields in `relay-bootstrap-v2`; discovery filter `service: 'pinning'`;
  dual-key attestation required when that filter is set; #53 Stage 1
  counter-signature. The relay VM image gets the pricing and payment env.
- **`orbitdb-identity-provider-webauthn-did`**: nothing mandatory. `deriveSubkey`
  already exists; document it as the supported way for an app *without* a vault to
  get a wallet seed or an NWC-encryption key, with a reserved `info` namespace and
  the cross-device PRF warning. The owner signature for lease commands is an
  ordinary OrbitDB identity signature the relay already verifies.
- **deContact (and other apps)**: a "Speicher" view (point 5) and the wallet UI
  (point 1); apps call the new module, never a relay directly.
- **`ucep-spec` / `@le-space/ucep`**: nothing required for v1. Optional revision-3
  proposal: `PAYMENT` pairing mode (grant created by a settled invoice, with `did`
  binding).

### The new module: `@le-space/pinning-market`

One package, runs in the browser and in Node (Node is what makes it testable in
CI). It owns: discovery, offers, planning N copies, paying through a wallet
adapter, lease bookkeeping, verification, renewal reminders. It does not own a
wallet's keys and does not render UI (a small optional web component can come
later).

```ts
import { createPinningMarket } from '@le-space/pinning-market'
import { alephDiscovery } from '@le-space/aleph-bootstrap'

const market = createPinningMarket({
  libp2p,                                   // the app's own node
  discovery: alephDiscovery({ profile: 'orbitdb-relay', service: 'pinning' }),
  wallet,                                   // see point 1: cashu(prf) | nwc | webln | qr | fake
  store,                                    // where receipts live (IndexedDB / an OrbitDB keyvalue)
  attestors: ['0x…prober1'],                // whose reputation to believe
})

const offers = await market.offers({ continent: 'EU', maxSatPerDbMonth: 200 })
const plan   = market.plan(db, { copies: 3, months: 6, maxBytes: 10e6, retain: 'history' })
//   plan.relays, plan.total = { sat, eur, usd, rate: { source, at } }
const lease  = await market.buy(plan)       // quotes, pays each hold invoice, waits for 'active'
const status = await market.status(db.address)
//   { securedUntil, copiesPaid, bytes: { relay, local }, copies: [{ relay, state, paidUntil, verifiedAt }] }
const proof  = await market.verify(db, { samples: 8, deadlineMs: 2000 })
await market.renew(db.address, { months: 6 })
await market.release(db.address)            // owner delete (S7 op 1), signed by the db identity
market.addEventListener('expiring', e => …)
```

### Did they actually replicate it? (point 7)

Three checks, cheapest first; the module runs the first two after every purchase
and on a schedule while the app is open:

1. **Heads.** `lease-status` returns the relay's heads for the database. The
   browser checks each is one of its own heads or an ancestor of one: the relay is
   in sync *as of* its own report.
2. **Challenge.** The browser picks `k` random entry hashes from its own log
   (older ones preferred) and a fresh nonce, and calls `prove { dbAddress, nonce,
   cids }`. The relay must answer `sha256(nonce ‖ block bytes)` for each within a
   deadline (e.g. 2 s). The browser computes the same from its local blocks. This
   works on encrypted databases too, because it is about block bytes, not values —
   the relay needs the replication key only (#53). Media files are challenged the
   same way on their UnixFS blocks.
3. **Cold replay** (on demand, and in tests): a fresh libp2p node connected **only**
   to that relay opens the database and replicates it completely. The strongest
   check and the most expensive.

The existing `POST /pinning/has-entry` (three-valued) and `/pinning/sync` stay as
operator tools; the extension's `has` answers the same question on the stream.

**What none of this can prove** — written into the UI and the docs, not hidden: a
relay that holds nothing can fetch a challenged block from an honest relay within
the deadline and answer correctly (#53). Tight deadlines, older blocks, and copies
at different operators make that harder and visible, not impossible. Defeating it
needs a proof-of-replication scheme whose cost is out of all proportion to
megabyte-sized databases. **The sellable claim is availability from the network,
checked by spot tests — not "provably stored on N machines".**

## The lease lifecycle end to end

```mermaid
sequenceDiagram
  autonumber
  participant U as User
  participant M as pinning-market
  participant G as Registry + attestations
  participant R as Relays (N)
  participant LN as Lightning
  U->>M: secure "Travel notes", 3 copies, 6 months
  M->>G: candidates (service=pinning, attested)
  M->>R: offer (each)
  M-->>U: plan: 3 relays, 1 802 sat, about 1.66 EUR at an assumed rate
  U->>M: confirm
  M->>R: quote → hold invoice (each)
  M->>LN: pay 3 invoices
  R->>R: sync, pin, record lease, then settle
  M->>R: lease-status → active, then prove (k samples)
  M-->>U: secured until 7 June · 3 copies verified
  Note over M,R: while the app is open, periodic prove and reminders before paidUntil
  M->>R: renew → invoice → pay (any payer)
  Note over R: paidUntil passed → grace → expired
  R->>R: S7 op 2: audited deletion (dry-run first)
  U->>M: or: delete my database
  M->>R: lease-delete (owner-signed) → S7 op 1
```

## Pricing: a worked example from real figures

All numbers below are **illustrative**. The cost side is measured; the
exchange rates are assumptions, stated once here and used throughout:
**1 Aleph credit ≈ 0.000001 USD** (1vcpu-2gb at 14 250 credits/h ≈ 0.014 USD/h),
**1 BTC = 100 000 USD → 1 sat = 0.001 USD**, **1 USD = 0.92 EUR**.

| Figure | Value | Source |
| --- | --- | --- |
| One relay VM (1 vCPU, 2 GB, 20.9 GB disk) | 360 885 credits/day ≈ **0.36 USD/day ≈ 11 USD/month ≈ 11 000 sat/month** | measured 2026-12-05 |
| Relay data held | 17–18 MB for 164 databases (≈ 0.11 MB each) | S4 row 2 |
| Growth | ≈ 8.5 MB/day ≈ 0.26 GB/month | S4 |
| Cost per database if all 164 paid | ≈ **67 sat/month** | 11 000 / 164 |
| Cost per GB-month if the disk were full (~18 GB usable) | ≈ 610 sat ≈ **0.6 sat/MB-month** | 11 000 / 18 000 MB |
| Cost per GB-month at today's 18 MB | ≈ 610 000 sat — meaningless | the disk is 0.1 % used |

The last two rows are the argument of #53 in numbers: **a per-MB price alone
cannot cover a relay**, because the bytes are trivial and the VM is not. So the
offer has two parts, as requested (per MB/GB) plus the base the request did not
name:

- **Base: 100 sat per database per month** (≈ 0.09 €) — the always-on peer.
  ~110 paying databases cover one VM.
- **Storage: 1 sat per MB per month** (≈ 1 USD per GB-month) — entries and
  attributed media; leaves headroom over the 0.6 sat cost at full disk.

| Example | Size | Copies | Months | Price |
| --- | --- | --- | --- | --- |
| Blog / contact list | 0.11 MB | 3 | 6 | (100 + 0.11) × 3 × 6 ≈ **1 802 sat ≈ 1.80 USD ≈ 1.66 €** |
| Photo album (media pinned) | 200 MB | 3 | 12 | (100 + 200) × 3 × 12 = **10 800 sat ≈ 10.80 USD ≈ 9.94 €** |
| Archive with media | 2 GB | 2 | 12 | (100 + 2 048) × 2 × 12 ≈ **51 552 sat ≈ 51.55 USD** |

Lightning routing fees on a few hundred sat are a few sat; prepaying several months
keeps them small. These prices are a starting point for the S4 series (rows 3 and
4 due 12-12 and 12-19), not a decision.

## Testability

The request insists on this, and so does the rule that **no test, CI job or demo
ever touches real money or real keys**: only `fake`, regtest, signet/Mutinynet or
testnet backends; a backend refuses `mainnet` unless explicitly configured, and the
test suites assert the invoice prefix (`lnbcrt…` regtest, `lntbs…` signet).

```mermaid
flowchart TB
  subgraph L1["Level 1 — unit (every push, ms)"]
    U1["pricing, plan selection, diversity rules"]
    U2["lease state machine"]
    U3["challenge hashing"]
  end
  subgraph L2["Level 2 — integration, no Lightning (every push, mocha)"]
    H["relay-replication-harness.mjs: 3 relays"]
    F["FakePaymentBackend: invoices settle on a test call"]
    C["Node client: @le-space/pinning-market + OrbitDB"]
    H --- F
    C --> H
  end
  subgraph L3["Level 3 — regtest Lightning (nightly / label, Docker)"]
    BTC["bitcoind regtest"] --- LND1["LND (payer)"] --- LND2["LND (relay operator)"]
    MINT["Cashu mint (nutshell / cdk) on regtest"]
  end
  subgraph L4["Level 4 — browser (Playwright)"]
    P["test page: OrbitDB + module + wallet"]
    VA["CDP virtual authenticator with PRF"]
  end
  L1 --> L2 --> L3 --> L4
```

- **Level 2 is the one that must always run.** It reuses
  `mocha/lib/relay-replication-harness.mjs` with three relays and a fake backend.
  Scenarios: buy 2 of 3 → both active, third untouched; sync fails while held →
  invoice cancelled, no lease; renew by a second payer; expiry with a fake clock →
  grace → expired → S7 dry run lists the database; owner delete with a valid and an
  invalid signature; **a cheating relay** (answers `has: true`, dropped the blocks)
  is caught by `prove`; `maxBytes` exceeded → lease refuses further growth.
- **Level 3** replaces the fake with LND (or CLN) on regtest in Docker Compose
  (bitcoind + two Lightning nodes, a script that mines, funds and opens one channel),
  so hold invoice accept/settle/cancel runs against real node software. Same suites,
  different backend switch. Ready-made stacks exist (`nigiri start --ln`,
  `BoltzExchange/regtest`); the setup script mines 101 blocks, funds, opens a channel,
  mines 6. The Cashu wallet needs no Lightning at all in CI: `cdk-mintd` (or
  nutshell) with its fake Lightning backend fills quotes automatically. Breez Spark
  cannot be covered here — one more reason it is not the v1 wallet.
- **Level 4** drives a minimal test page with Playwright: the market UI flow, the
  status line of point 5, and the PRF wallet derivation through Chrome's CDP virtual
  authenticator (PRF support in it is to be confirmed on the Chrome version CI
  uses; otherwise inject the PRF output through a test hook).

## Security and abuse

| Threat | Answer |
| --- | --- |
| **Paying for someone else's database** | Allowed and harmless: a sponsor can pay and extend, never delete or change terms (owner signature required). The relay pins content for whoever pays; abuse handling is the operator's (S7 op 2, takedown), and the offer says so. |
| **Spam databases** | Payment is the spam filter. `quote` costs the relay nothing (no sync before an HTLC is held); `quote` is rate-limited per PeerId (UCEP `RATE_LIMITED`); `maxBytes` caps what a lease can grow to; unpaid databases stay on the short default lease (S5). |
| **Relay takes payment and does not pin** | Hold invoice: no settlement without a successful first sync. Afterwards: challenges detect it, the client stops renewing and (optionally) publishes a negative attestation; short periods limit the loss; N copies limit the damage. No enforceable refund — stated, not hidden. |
| **Price manipulation in the registry** | Prices are not in the registry. Offers are signed by the relay key and fetched live; the quote locks the price. Sybil relays from one operator are visible as one `ownerAddress` once #53 Stage 1 binds peer to wallet both ways; different wallets for one operator are only caught by probers (ASN/IP). |
| **Privacy: who pays for what** | The relay learns which databases a payment covers and, for owner commands, the owner identity. Lightning's onion routing hides the payer's node from the relay; with the Cashu wallet the mint sees which invoice is melted, but blind signatures keep it from linking that to the user's deposits. Leases and receipts are kept locally (or in an encrypted OrbitDB), never published. Registry and attestations hold no customer data. |
| **Refunds** | Lightning has none. Policy proposal: on operator takedown, pro-rata credit (a new lease elsewhere, or a refund to an invoice the client supplies). Open decision. |
| **Compromised relay VM** | The payment backend secret on the VM may create and look up invoices only, never pay (NWC permissions, LND invoice macaroon). A stolen VM cannot drain the operator's wallet. |
| **Lost or stolen passkey** | See point 1: what the wallet holds is meant to be small change. |
| **Replay** | A preimage is bound to `quoteId` and `dbAddress`; the receipt is signed; owner commands carry a nonce and a timestamp. |

**Legal and regulatory — open questions, not advice:**

- If Le Space runs a Cashu mint or any custodial balance, does that make it a
  custodian of customer funds (e-money / payment services / MiCA questions)?
- Selling storage to EU consumers: VAT place-of-supply rules (OSS), invoices and
  receipts (GoBD — and #53's "invoices cannot be local-first").
- A protocol fee on third-party relays (#53 Stage 4): money transmission, KYC.
- Hosting liability for content paid by anyone (DSA notice-and-action), even when
  the relay only holds encrypted blocks.

## Staged rollout

Each stage stands on its own; stages 0–2 involve no money at all.

| Stage | Ships | Depends on | Slots into |
| --- | --- | --- | --- |
| **P0** | UCEP `pinning` extension with `offer` (prices shown as "beta, free"), `has`, `prove`; module read-only: offers, plan, verify | S2/S3 (done) | replaces #61 |
| **P1** | Free leases with expiry, owner, `retain`; the whole lifecycle incl. grace and S7 deletion — without payment; status view (point 5) | S6, S7 | S6/S7 |
| **P2** | Payments on `fake` + regtest; hold-invoice flow; wallet adapters QR/WebLN/NWC; public demo on signet/Mutinynet | P1, Level 3 CI | S5 quotas = `maxBytes` |
| **P3** | Passkey PRF wallet in deContact on a test mint | P2, point 1 decision | — |
| **P4** | Mainnet on **our relay only**, small caps per lease, after the legal questions | P3, legal | #53 Stage 3 |
| **P5** | Third-party relays; attestation-based reputation; counter-signature required | #53 Stage 1/2 | #53 Stage 3/4 |

What can ship first, today, without any decision below: **P0**. It is #61 done in a
form that later carries payment, and the verification part answers "have they actually
replicated the data" for free relays as well.

## Open decisions

1. **Wallet** (point 1): v1 with QR/WebLN + NWC only (recommended), and the built-in
   passkey wallet as Cashu on a test mint in P3 — or Spark instead, accepting that
   its Lightning paths cannot be tested without mainnet? And: may Le Space ever run
   a mint?
2. **Payment backend for operators**: hold invoices are native in LND
   (`AddHoldInvoice`/`SettleInvoice`/`CancelInvoice`), a plugin in CLN, and not part
   of core NIP-47. Recommendation: LND (invoice-only macaroon) for our relay; NWC as
   a plain-invoice backend for operators who want no node; the interface for all.
3. **Tariff**: base per database + per MB (recommended) or per MB only; values from
   the S4 series; sat-denominated with optional EUR peg?
4. **Grace period** and what an expired lease falls back to (free tier size).
5. **Refund policy** on takedown or relay failure.
6. **UCEP**: v1 with public commands and in-command authorization (recommended), or
   first write the revision-3 `PAYMENT` pairing mode?
7. **Registry**: is a `services` + `region` extension of `relay-bootstrap-v2`
   acceptable, and when do unverified registrations stop being accepted for paid
   discovery (#53 Stage 1)?
8. **Who runs probers** for reputation, and whose attestations the module trusts by
   default.
9. **Module name**: `@le-space/pinning-market` (proposed) — or `relay-lease`,
   `orbitdb-pinning-client`.
10. **Legal**: the questions above, before P4.
