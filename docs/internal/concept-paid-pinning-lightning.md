# Concept: Paid Pinning over Lightning

Status: **concept for review, not an implementation plan.** Nothing here is built.
Written 2026-12-07. It answers the seven questions of the request below, proposes
one design, names what was rejected and why, and ends with the decisions that are
the user's to make. No code moves until those are taken.

> Concept: Satoshi / Lightning-based pinning (DBs + IPFS files), a payment layer for orbitdb-relay
> 1. ~~A passkey wallet via PRF, e.g. deContact, receives funds~~ → **changed 2026-12-09:** the user pays with any Lightning wallet; the relay operator's Lightning node receives (section 1)
> 2. OrbitDB relays announce their services via UCEP (region, location, reputation, price in sat/EUR/USD per MB/GB)
> 3. Choosing the number of copies on different OrbitDB relays
> 4. Unlocking the OrbitDB relays via a Lightning invoice or a libp2p stream?
> 5. Showing how long data is currently secured, how many MB, etc.
> 6. Which modules need to change? OrbitDB-Relay
> 7. A new module that works with OrbitDB in the browser on OrbitDB payment and the marketplace (which relays are available where, what they cost), and whether they have actually replicated the data. (This should be testable too!)
>
> *(Translated from the German original.)*

It builds on, and does not replace:

- `implementation-plan-storage-inventory-and-retention.md` — S1–S7. A **paid database is
  the lease of S6**, funded from the owner DID's credit account. Its owner model, the `retain:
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
    Wallet["Wallet adapter<br/>any Lightning wallet: QR · WebLN · NWC"]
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
  Market -- "2 UCEP: offer · attach · db-status · account-status · prove" --> R1
  Market -- "UCEP" --> R2
  Market -- "UCEP" --> R3
  Wallet -- "3 tops up the DID's credit (BOLT11, any payer)" --> LN
  LN -- "HTLC" --> Op
  R1 -- "make / look up invoice" --> Op
  App -. "4 OrbitDB replication (gossipsub, heads, bitswap)" .- R1
  App -. "replication" .- R2
```

Four channels, each carrying one thing:

| Channel | Carries | Why this one |
| --- | --- | --- |
| Aleph registry (`relay-bootstrap-v2`) | that a relay exists, its addresses, its operator wallet, a `pinning` capability hint | already there; signed; public. **No prices** (see point 2) |
| UCEP stream `/uc/extension/pinning/<ver>` | offer, top-up invoice, account and database status, replication challenges, DID-signed owner commands | Noise-authenticated by PeerId, works on every transport incl. AutoTLS and relayed connections, no CORS, no second origin (#61) |
| Lightning | the money, and nothing else: plain BOLT11 invoices that top up a credit account per owner DID | any wallet can pay a BOLT11, for any DID; the relay draws on the credit only for databases it actually holds |
| OrbitDB replication | the data itself | unchanged; the relay replicates as it does today |

## 1. Wallets: any Lightning wallet pays, the relay operator's node receives

**Changed 2026-12-09.** Point 1 of the request asked for a passkey wallet (via PRF,
e.g. in deContact) that receives funds. That requirement is dropped. Payment is plain
Lightning on both sides, and nobody needs a passkey-bound wallet.

- **Payee = the relay operator's Lightning node.** The relay creates plain BOLT11
  invoices through its payment backend (NWC, LND or CLN; open decision 2). Each
  paid invoice tops up the credit account of one owner DID (point 4). The payee side
  has nothing to do with passkeys, deContact or the browser.
- **Payer = any Lightning wallet the user already has.** It only has to pay a BOLT11
  invoice. The module defines one `Wallet` interface (`payInvoice(bolt11) →
  { preimage? }`, optional `balance()`) and ships non-custodial adapters only:

| Adapter | How | Auto-renewal | CI without real money |
| --- | --- | --- | --- |
| **QR / BOLT11** | the app shows the invoice; any wallet scans or copies it | no: each renewal is paid by hand | trivial (fake / regtest) |
| **WebLN** | a browser extension (Alby etc.) pays, if present | no: one prompt per payment | fake provider |
| **Nostr Wallet Connect** (NIP-47) | the user connects their own wallet (Alby Hub etc.) with a budget | **yes**: budgets (`max_amount`, monthly renewal in Alby's implementation) match a monthly fee | hosted faucet (`faucet.nwc.dev`) or a self-hosted wallet on regtest (unverified) |
| **fake** | test backend, invoices settle on a test call | — | this is the CI wallet |

- Le Space holds no funds and no wallet keys, and point 4 works with any wallet in
  the world.
- An NWC connection secret is stored by the app. deContact can encrypt it under
  `HKDF(root, 'decontact/nwc/v1')` from its vault root. If the secret is lost, the
  user makes a new connection, and no funds are lost.
- Passkeys keep one job: the owner identity. Its DID holds the credit account and
  signs the owner commands with an ordinary OrbitDB identity signature (point 4). That
  is identity, not money. Any wallet can top up any DID.
- **The libp2p PeerId is random per device** and unrelated to the passkey
  (deContact lets `@helia/libp2p` create and persist it). That is why point 4 binds
  an account to the owner DID, not to a PeerId.

### One credential for identity and money?

The question: can one thing serve as both the owner identity (the DID that owns
the databases) and the Lightning wallet, so a user does not use a passkey one time
and a Lightning wallet the next?

**First: the credit account removes most of the need.** Day to day the app only
needs the DID: it attaches databases, reads the account and verifies copies, all
signed by the passkey. A Lightning wallet is needed only for occasional top-ups,
and that wallet can belong to anyone. Where one credential is still wanted, there
are two directions.

**(a) The passkey derives the wallet (passkey → wallet).**

- **Breez SDK Spark, "passkey login"** (launched March 2026; spec
  `breez/passkey-login` v0.9.1). Its derivation:
  - `account_master = PRF(passkey, "NYOASTRTSAOYN")` gives a Nostr key (NIP-06 path
    `m/44'/1237'/55'/0/0`). That key publishes the wallet labels to Nostr relays,
    so one passkey can hold several wallets.
  - Per label, `root_key = PRF(passkey, label)` becomes a BIP39 mnemonic, and that
    mnemonic is the Spark wallet. The user can export it as a backup.
  - The seed depends on the RP ID. A passkey registered for deContact's domain
    yields both the OrbitDB identity and the wallet.
- **The SDK takes a custom `PrfProvider`**: `deriveSeeds(salts) → { seeds:
  Uint8Array[] }`, 32 bytes per salt. deContact can answer it from its vault root,
  as `HKDF(root, 'decontact/wallet/v1/' + salt)`, instead of from raw PRF. The
  wallet then gets deContact's recovery: recovery words plus one slot per passkey.
  It is also safe from PRF output that differs between synced devices (Apple
  developer forum thread 822523, 2026). The cost: another Breez app (Glow) cannot
  open that wallet with the passkey alone, only through the exported mnemonic.
- **Caveats:**
  - Spark's trust model is a statechain: one honest operator, with unilateral exit.
  - The SDK needs a Breez API key.
  - Its Lightning paths cannot be tested without mainnet (no Lightning on Spark
    regtest), which breaks our "no real money in tests" rule.
  - So it would be an optional wallet adapter after P2, never a requirement.
- **Rejected for this direction:**
  - Cashu with a passkey-derived seed. The mint holds the funds, so whoever runs
    the mint is a custodian.
  - Breez Liquid. Its ~50 sat swap fee is too much on 100-sat payments.
  - Lightning Labs Wavelength. It is still alpha.
  - LDK in WASM, Greenlight and Mutiny. None of them runs in a browser.

**(b) The wallet signs the identity (wallet → identity).** An OrbitDB identity
provider signs only once per device: the identity signs the keystore's key, and
that key signs the entries. So a wallet would have to sign only once. Candidates:

- **A Nostr signer**: a NIP-07 extension such as Alby, or a NIP-46 remote signer. A
  `nostr` identity provider would use the npub as the identity. Alby puts NIP-07 and
  WebLN in one extension, and NWC is Nostr-based too. They are still two secrets in
  one account, not one key.
- **LNURL-auth** (LUD-04/05). The wallet derives a secp256k1 linking key per domain
  from its seed and signs a 32-byte challenge, which could be the hash of the
  OrbitDB public key. It needs an HTTPS callback (the relay could serve one), the
  identity is per domain, and wallet support is uneven (not verified).

Both make the wallet the owner of the data. That contradicts the decision above:
any wallet pays, and the passkey owns. A lost or changed wallet would then mean a
lost identity.

**Recommendation:**

- The passkey DID stays the identity, and any wallet tops up (v1).
- If deContact later wants a built-in wallet, the candidate is Breez Spark through
  a custom `PrfProvider` fed from the vault root. That gives one passkey for both,
  with no extra secret to back up.
- Whether to do that is open decision 1b.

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
    "terms": { "maxBytesPerDb": 1073741824,
               "retain": ["history", "presence"], "graceDays": 14 },
    "payment": ["bolt11"],
    "account": { "maxCreditDays": 90 },      // cap on prepaid credit, see point 4
    "validUntil": "2026-12-08T00:00:00Z",
    "sig": "…"                                 // Ed25519 over the canonical JSON
  }
  ```

- **Sat is the unit of account; EUR/USD are display.** The relay invoices in sat,
  so the offer states sat. Operators pay their own costs in fiat (Aleph credits are
  dollar-denominated), so an offer may declare a **peg**: the relay converts the peg
  to sat once a day, when the debit is computed. The browser shows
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

A copy can be added or dropped at any time. Accounts are per relay, so "3 copies"
means the DID has an account at three relays, and its databases are attached to
each of them; one plan id groups them in the UI.

## 4. Unlocking a relay: a credit account per owner DID

**Changed 2026-12-09.** The first version of this concept charged per database:
one hold invoice per copy and period. Now money goes into a **credit account per
owner identity**, and every database that identity owns draws on it. The identity
is the passkey DID in deContact, or whatever OrbitDB identity owns the database in
other apps (`identity.id`, e.g. a `did:key`).

### Recommendation

- **One account per (relay, owner DID).** The relay keeps a balance in sat for each
  DID that has topped up. With N copies there are N accounts, one per relay, and
  the module splits a top-up across them.
- **Anyone can top up any DID with any Lightning wallet.** `topup { did, amountSat,
  note? }` returns a plain BOLT11 invoice. The relay credits the DID when the
  invoice settles. It does not ask who pays: the owner, another of the owner's
  devices, or a sponsor who only knows the DID. The relay signs a top-up receipt
  `{ did, amountSat, payment_hash, at }`, and the payer keeps the preimage.
- **The owner attaches databases to the account.** `attach { did, dbAddress,
  retain, maxBytes, nonce, ts, sig }` must be signed by the DID, and the relay
  checks that the database's access controller admits that identity as a writer
  (`verifyDelegationWriterIdentity`, `src/access/shared.ts`, S7's rule, unchanged).
  So a DID can only put databases it really owns onto its account. A sponsor cannot
  attach anything; a sponsor only adds credit.
- **Credit is drawn only for what the relay actually holds.** After `attach`, the
  relay opens and syncs the database. The daily debit starts only after the first
  successful sync, and it is computed from the S2 inventory:
  `base per database + MB × rate`, per day (section "Pricing"). A database that
  never syncs costs nothing. This replaces what the hold invoice did in the first
  version: nobody pays for a sync that failed.
- **Balance zero → grace → expired**, per account (see below). All databases of the
  DID at that relay share the account's fate. The owner can `detach` a database
  to stop paying for it, or delete it (S7 op 1).
- **A small cap on prepaid credit.** A relay that vanishes takes the unused credit
  with it. The offer therefore states `maxCreditDays` (default 90: the account may
  not hold more than 90 days of its current daily cost), and the module never tops
  up beyond that.

```mermaid
sequenceDiagram
  autonumber
  participant P as Payer (any wallet)
  participant B as Owner's browser (pinning-market)
  participant R as Relay (UCEP pinning)
  participant L as Operator LN backend
  P->>R: topup { did, amountSat }
  R->>L: create invoice
  R-->>P: bolt11
  P->>L: pay
  L-->>R: settled
  R->>R: credit[did] += amountSat, signed top-up receipt
  B->>R: attach { did, dbAddress, retain, maxBytes } signed by the DID
  R->>R: access controller admits did? open + sync db (≤ maxBytes), pin
  alt first sync succeeded
    R-->>B: db-status → active { bytes, heads, dailyCostSat }
    Note over R: every day: credit[did] -= Σ cost of its active databases
  else sync failed / over maxBytes
    R-->>B: db-status → failed { reason } (nothing debited)
  end
```

`attach` can take minutes (a first sync), so it is answered with a
`requestId`-keyed handle and the browser polls `db-status` (UCEP's pattern for long
commands; it limits a single answer to 60 s).

### What the client holds, and who may read what

- **Top-up receipt**: signed by the relay's libp2p key; the payer stores it. With
  the preimage it proves who paid what, and when.
- **Account statement**: `account-status { did, nonce, ts, sig }`, signed by the
  DID, returns the balance, the attached databases with their daily cost, the
  top-ups (amount, time, optional payer note) and the daily debits, all signed by
  the relay. Any device that holds the DID's key can read it; nobody else can.
- **Database status is public**: `db-status { dbAddress }` needs no signature and
  returns `{ state, coveredUntil, bytes, heads }`. Anyone who knows the address
  can already replicate the database, so this reveals little. It is what lets the
  owner's app show coverage that someone else paid for, and lets a sponsor check
  the effect of a top-up.
- **Owner commands** (attach, detach, delete, change `retain` or `maxBytes`): signed
  by the DID and checked against the database's access controller, as above.
- **Sponsor note** (optional): a top-up may carry `note: { from, sig }`, a label
  signed by the payer's own identity ("from did:key:… / Anna"). The owner's app
  shows it as "topped up by Anna". Without a note the payer stays anonymous;
  Lightning does not reveal them.

`coveredUntil` is an estimate: balance ÷ current daily cost. It moves when the
data grows. The UI says "at the current size".

**Relation to UCEP's authorization model.** UCEP revision 2 authorizes scoped
commands by `connection.remotePeer` only, through grants created by pairing. A
browser's PeerId is ephemeral and unrelated to the OrbitDB identity (S7, "Who may
ask"), so binding an account to it would lose the account with a cleared tab. This
concept therefore declares the pinning commands **public at the UCEP level** and
authorizes inside the command (DID signature, access controller). That is allowed
by UCEP (public commands may validate their arguments), but it is a second
authorization model next to UCEP's. The clean fix is a UCEP revision-3 proposal,
a grant that carries a `did` binding, listed under open decisions; it is not needed
for a first version.

### What happens when the credit runs out

```mermaid
stateDiagram-v2
  [*] --> pending: attach (signed by the DID)
  pending --> failed: first sync failed / too large
  pending --> active: first sync ok → daily debit starts
  active --> active: top-up (any payer)
  active --> grace: balance reaches 0
  grace --> active: top-up within graceDays
  grace --> expired: graceDays over
  active --> detached: owner detach
  active --> deleted: owner delete (S7 op 1)
  expired --> deleted: lease expiry (S7 op 2: audited, dry-run)
  detached --> [*]
  failed --> [*]
  deleted --> [*]
```

- **Never topped up**: an `attach` to an empty account is refused. Nothing is synced.
- **Balance reaches 0**: every active database of that DID at that relay enters
  **grace** (default 14 days, in the offer). The data is kept and still
  replicated, nothing is debited, `db-status` says `grace`, and the client warns.
  A top-up within grace resumes everything.
- **Grace over**: the databases are **expired** and fall back to whatever else
  covers them: another account, a free tier, an operator allowlist (S5). If nothing
  does, they become input to **S7 operation 2** (lease expiry), with its audit
  trail and dry run. Deletion is never instant and never silent.
- **Owner detaches or deletes**: debits stop the same day. Unused credit stays on
  the account for the DID's other databases. Paying it back is an open decision.

### Rejected

- **One hold invoice per database, copy and period** (the first version of this
  concept). It binds money to one database instead of to its owner. A user with
  many databases pays many invoices, and a sponsor must pay each database
  separately. Hold invoices also lock liquidity along the route while the relay
  syncs, and not every backend has them (NIP-47 does not). The credit model gets
  the same protection (no payment for a failed sync) by debiting only after the
  first sync.
- **A libp2p payment stream** (pay-per-interval, e.g. keysend every hour while
  connected). A browser tab is not always open; storage must outlive the tab. It
  also needs a wallet that pays unattended, which is the riskiest thing a browser
  wallet can be allowed to do.
- **L402 over HTTP** (HTTP 402 + macaroon + preimage, e.g. Aperture). The idea,
  "the preimage is the proof of payment", is adopted above. The transport is not:
  the app-facing HTTP surface is being retired (#61), and L402 assumes a server
  origin the browser calls.
- **An account keyed by the wallet** (e.g. its node key or an LNURL-auth key). It
  would tie the data to one wallet and make sponsoring impossible. The DID already
  owns the databases.
- **UCEP pairing as the unlock** (invitation secret or SAS). Pairing proves a human
  approved a peer; it does not move money, and in-band SAS needs the operator to be
  present.

## 5. Showing how long, how much, how many

The status a user sees is computed in the browser from four sources: the DID's
account statements, the public `db-status` answers, the receipts it holds, and its
own verification history. Nothing is shown that a relay merely asserted without
saying so.

```
  My data · did:key:z6Mk…3xQ (passkey)
  ┌──────────────────────────────────────────────────────────────┐
  │ Credit: 1 650 sat at 3 relays · 3 copies until ~14 Feb 2027  │
  │ (at the current size: 0.22 MB in 2 databases, 20 sat/day)    │
  │ Top-ups: 2 by you, 1 by Anna (sponsor)                       │
  ├──────────────────────────────────────────────────────────────┤
  │ Blog "Travel notes"  · 3 of 3 copies · verified 14:02        │
  │ Contacts             · 3 of 3 copies · verified 14:01        │
  ├──────────────────────────────────────────────────────────────┤
  │ relay A · DE · 600 sat · ~2027-03-09 · ✔ 14:02 · 0.22 MB     │
  │ relay B · FI · 600 sat · ~2027-03-09 · ✔ 14:02 · 0.22 MB     │
  │ relay C · NL · 450 sat · ~2027-02-14 · ✔ 14:01 · 0.22 MB ⚠   │
  └──────────────────────────────────────────────────────────────┘
  [ Top up ]  [ Share DID for sponsoring ]
```

Definitions, so the numbers mean one thing:

- **Credit** = the sum of the DID's balances at its relays, from the signed account
  statements.
- **Lasts until** = for each relay, balance ÷ current daily cost; the overall line
  is the date until which at least the chosen number of copies is covered. With
  relays ending on different dates the line splits ("3 copies until 1 March, 2 until
  7 June"). It is an estimate and moves with the data size.
- **Top-ups** = from the account statement. A top-up with a sponsor note shows the
  sponsor's label; one without shows "anonymous".
- **MB** = the relay's count for the DID's databases (S2 inventory bytes: entries +
  attributed media), shown next to the browser's own count of the same blocks. A
  difference over a tolerance is flagged, never silently averaged.
- **Verified** = time of the last challenge the *browser itself* ran and the relay
  passed (point 7). A relay's own "I have it" is shown as "reported", not as
  "verified".
- **Share DID for sponsoring** = a link or QR code with the DID and the chosen
  relays. A sponsor's app (or a plain web page with the module) calls `topup` on
  each relay and shows the invoices; the sponsor pays with any wallet.

A database the user does not own (for example one shared with them) shows only the
public `db-status`: covered or not, until when, how many copies.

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
| `src/services/pinning-extension.ts` *(new)* | UCEP provider for `pinning`: `offer`, `topup`, `account-status`, `attach`, `detach`, `db-status`, `db-update`, `db-delete`, `has`, `prove`. Replaces the planned `/le-space/pin/1.0.0` of #61, which exists on no branch yet (`has` and `hold` become `has` and `attach`). Built on `@le-space/ucep` `createProvider`; the relay does not depend on it today. |
| `src/services/credit-accounts.ts` *(new)* | Datastore-backed accounts per owner DID: balance, attached databases with their state (machine above), top-up receipts, daily debits with a signed statement. The daily debit job reads per-database bytes from the S2 inventory. This is S6's `Grant` made concrete: one record per (relay, DID), one entry per attached database. |
| `src/payments/backend.ts` *(new)* + `nwc.ts`, `lnd.ts`, `fake.ts` | `PaymentBackend` interface: `createInvoice`, `onSettled`, `lookup`, `network()`. Plain invoices only, so NWC `make_invoice` is enough and an operator needs no own node. `fake` is the default in tests; nothing defaults to mainnet. |
| `src/config/pricing-env.ts` *(new)* | Prices, peg, region, grace days, credit cap, payment backend and its secret (`RELAY_PAYMENT_*`), `RELAY_PAYMENT_NETWORK` (refuses `mainnet` unless set explicitly). |
| `src/config/libp2p.ts` | Register the UCEP service (one protocol id in identify, not one per database — no #51 impact). |
| `src/services/database.ts` | Admission goes through the account (`ReplicationPolicy.authorize` of S5); `attach` triggers open + sync + pin with owner; `maxBytes` enforced after sync; expiry feeds S7. |
| `src/services/storage-inventory.ts` | Record gains `owner` (the DID), `bytes` per database and media CID — S2's "authorizing identity when known" filled in. |
| `src/services/storage-usage.ts` | Per-database byte count for the daily debit (S3 has totals; accounts need per-database). |
| `src/access/shared.ts` | Reused, not changed: `verifyDelegationWriterIdentity` checks that the DID behind an `attach` or owner command is a writer of the database. |
| `src/http/pinning-http.ts` | `GET /pinning/accounts` (`operator-read`); `Deprecation` header on app-facing `/pinning/sync` and `/pinning/has-entry` once the extension ships (#61). |
| `src/services/metrics.ts` | Gauges: accounts, databases by state, bytes under account, sat topped up and debited, challenge pass/fail per window. |
| `mocha/` | New suites on the replication harness (see testing). |

### Other existing packages

- **`@le-space/aleph-bootstrap`** (source in NiKrause/relay-button): `services` and
  `region` fields in `relay-bootstrap-v2`; discovery filter `service: 'pinning'`;
  dual-key attestation required when that filter is set; #53 Stage 1
  counter-signature. The relay VM image gets the pricing and payment env.
- **`orbitdb-identity-provider-webauthn-did`**: no changes. Its DID is the account
  key. The owner signature on `attach`, `account-status` and owner commands is an
  ordinary OrbitDB identity signature that the relay already verifies.
- **deContact (and other apps)**: a storage view (point 5), a "top up" step (QR,
  WebLN or an NWC connection, point 1) and "share DID for sponsoring". Apps call the new module, never a
  relay directly.
- **`ucep-spec` / `@le-space/ucep`**: nothing required for v1. Optional revision-3
  proposal: a grant with a `did` binding, so DID-signed commands become part of
  UCEP's own authorization model.

### The new module: `@le-space/pinning-market`

One package, runs in the browser and in Node (Node is what makes it testable in
CI). It owns: discovery, offers, planning N copies, paying through a wallet
adapter, account bookkeeping per DID, verification, low-credit reminders. It does not own a
wallet's keys and does not render UI (a small optional web component can come
later).

```ts
import { createPinningMarket } from '@le-space/pinning-market'
import { alephDiscovery } from '@le-space/aleph-bootstrap'

const market = createPinningMarket({
  libp2p,                                   // the app's own node
  discovery: alephDiscovery({ profile: 'orbitdb-relay', service: 'pinning' }),
  wallet,                                   // any Lightning wallet (point 1): qr | webln | nwc | fake
  identity,                                 // the owner DID (OrbitDB identity) that signs
  store,                                    // where receipts live (IndexedDB / an OrbitDB keyvalue)
  attestors: ['0x…prober1'],                // whose reputation to believe
})

const offers = await market.offers({ continent: 'EU', maxSatPerDbMonth: 200 })
const plan   = market.plan(db, { copies: 3, maxBytes: 10e6, retain: 'history' })
//   plan.relays, plan.dailyCost = { sat, eur, usd, rate: { source, at } }
await market.topup(identity.id, { relays: plan.relays, days: 90 })   // at most maxCreditDays
//   one invoice per relay, paid through the wallet adapter; works for any DID (sponsoring)
await market.attach(db, plan)                // signed by the db's identity, waits for 'active'
const account = await market.account(identity) // signed account-status at each relay
//   { did, credit: { sat, perRelay }, coveredUntil, topups: [{ sat, at, from? }], databases: [...] }
const status = await market.status(db.address) // public db-status, works for databases you don't own
//   { coveredUntil, copies: [{ relay, state, bytes, verifiedAt }] }
const proof  = await market.verify(db, { samples: 8, deadlineMs: 2000 })
await market.detach(db.address)              // stop paying for it, signed by the db identity
await market.release(db.address)             // owner delete (S7 op 1), signed by the db identity
market.addEventListener('low-credit', e => …)
```

### Did they actually replicate it? (point 7)

Three checks, cheapest first; the module runs the first two after every purchase
and on a schedule while the app is open:

1. **Heads.** `db-status` returns the relay's heads for the database. The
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

## The lifecycle end to end

```mermaid
sequenceDiagram
  autonumber
  participant U as User
  participant M as pinning-market
  participant G as Registry + attestations
  participant R as Relays (N)
  participant LN as Lightning
  U->>M: secure "Travel notes", 3 copies
  M->>G: candidates (service=pinning, attested)
  M->>R: offer (each)
  M-->>U: plan: 3 relays, 10 sat/day, top-up 901 sat for 90 days, about 0.83 EUR at an assumed rate
  U->>M: confirm
  M->>R: topup { did } → invoice (each)
  M->>LN: pay 3 invoices (or: a sponsor pays them)
  M->>R: attach { dbAddress } signed by the DID (each)
  R->>R: AC check, sync, pin → active, daily debit starts
  M->>R: db-status → active, then prove (k samples)
  M-->>U: covered until ~7 June · 3 copies verified
  Note over M,R: while the app is open: periodic prove, account-status, low-credit warnings
  M->>R: topup again (any payer, any wallet)
  Note over R: balance 0 → grace → expired
  R->>R: S7 op 2: audited deletion (dry-run first)
  U->>M: or: delete my database
  M->>R: db-delete (DID-signed) → S7 op 1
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

The relay draws these amounts **daily** from the DID's credit (monthly price ÷ 30),
so the table shows the cost over the whole period. It is paid in top-ups of at
most `maxCreditDays` each (90 days by default), automatically through NWC or by
hand. Lightning routing fees on a few hundred sat are a few sat. These prices are a starting point for the S4 series (rows 3 and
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
    U2["account and database state machine, daily debit"]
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
  end
  subgraph L4["Level 4 — browser (Playwright)"]
    P["test page: OrbitDB + module + wallet"]
  end
  L1 --> L2 --> L3 --> L4
```

- **Level 2 is the one that must always run.** It reuses
  `mocha/lib/relay-replication-harness.mjs` with three relays and a fake backend.
  Scenarios: top up and attach at 2 of 3 relays → both active, third untouched;
  first sync fails → database `failed`, nothing debited; `attach` to an empty
  account refused; `attach` signed by a DID the access controller does not admit →
  refused; a **sponsor** tops up the DID from a second wallet → same account,
  `db-status` shows the new `coveredUntil`; debits with a fake clock → balance 0 →
  grace → expired → S7 dry run lists the database; top-up above `maxCreditDays`
  refused; owner detach and delete with a valid and an invalid signature; **a
  cheating relay** (answers `has: true`, dropped the blocks) is caught by `prove`;
  `maxBytes` exceeded → no further growth.
- **Level 3** replaces the fake with LND (or CLN) on regtest in Docker Compose
  (bitcoind + two Lightning nodes, a script that mines, funds and opens one channel),
  so invoice creation and settlement run against real node software, and a second
  payer node tops up a DID it does not own. Same suites,
  different backend switch. Ready-made stacks exist (`nigiri start --ln`,
  `BoltzExchange/regtest`); the setup script mines 101 blocks, funds, opens a channel,
  mines 6.
- **Level 4** drives a minimal test page with Playwright: the market UI flow, the
  status view of point 5 (including a sponsored top-up shown to the owner), the DID
  signature through Chrome's CDP virtual authenticator, and payment through a stubbed
  WebLN provider and the fake wallet.

## Security and abuse

| Threat | Answer |
| --- | --- |
| **Paying for someone else's data** | Allowed and harmless: anyone can top up any DID. A sponsor adds credit and nothing else: only the DID can attach, detach or delete databases. The relay pins content for whoever pays; abuse handling is the operator's (S7 op 2, takedown), and the offer says so. |
| **Spam databases** | Payment is the spam filter. `topup` costs the relay one invoice and is rate-limited per PeerId (UCEP `RATE_LIMITED`); `attach` needs credit and a DID signature; `maxBytes` caps what a database can grow to; unpaid databases stay on the short default lease (S5). |
| **Relay takes payment and does not pin** | Nothing is debited before the first successful sync, and debits are per day. Afterwards, challenges detect a relay that drops data; the client stops topping up and (optionally) publishes a negative attestation. The `maxCreditDays` cap limits what a vanishing relay can take, and N copies limit the damage. No enforceable refund: stated, not hidden. |
| **Price manipulation in the registry** | Prices are not in the registry. Offers are signed by the relay key and fetched live; a price change applies to future days only and must be announced in the offer (`validUntil`). Sybil relays from one operator are visible as one `ownerAddress` once #53 Stage 1 binds peer to wallet both ways; different wallets for one operator are only caught by probers (ASN/IP). |
| **Privacy: who pays for what** | The account links all databases of one DID at that relay, which their access controllers mostly reveal already. An app that wants them unlinkable uses separate identities. Lightning's onion routing hides the payer's node from the relay; a sponsor is named only through an optional signed note. Account statements are readable only with the DID's signature; receipts are kept locally (or in an encrypted OrbitDB), never published. Registry and attestations hold no customer data. |
| **Refunds** | Lightning has none. Unused credit stays on the account. Policy proposal: on operator takedown or shutdown, pay the balance out to an invoice the owner supplies (DID-signed). Open decision. |
| **Compromised relay VM** | The payment backend secret on the VM may create and look up invoices only, never pay (NWC permissions, LND invoice macaroon). A stolen VM cannot drain the operator's wallet. |
| **Lost wallet or leaked NWC secret** | The module never holds funds or keys. The wallet is the user's own. A leaked NWC secret is capped by its budget and revoked in the wallet. |
| **Replay** | A top-up receipt is bound to the DID and the `payment_hash`; DID-signed commands carry the relay's PeerId, a nonce and a timestamp. |

**Legal and regulatory — open questions, not advice:**

- Each relay holds prepaid credit for its own service only: not transferable
  between relays, not paid out except on shutdown. Is that outside e-money and
  payment-services rules (e.g. a limited-network exclusion), and does the
  `maxCreditDays` cap matter for that? Le Space holds no wallet funds and no keys.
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
| **P1** | Accounts per DID with free credit: `attach`, `db-status`, `account-status`, expiry, `retain`; the whole lifecycle incl. grace and S7 deletion, without payment; status view (point 5) | S6, S7 | S6/S7 |
| **P2** | Payments on `fake` + regtest; top-up invoices, daily debit, sponsoring; wallet adapters QR/WebLN/NWC; public demo on signet/Mutinynet | P1, Level 3 CI | S5 quotas = `maxBytes` |
| **P3** | Mainnet on **our relay only**, a small `maxCreditDays`, after the legal questions | P2, legal | #53 Stage 3 |
| **P4** | Third-party relays; attestation-based reputation; counter-signature required | #53 Stage 1/2 | #53 Stage 3/4 |

What can ship first, today, without any decision below: **P0**. It is #61 done in a
form that later carries payment, and the verification part answers "have they actually
replicated the data" for free relays as well.

## Open decisions

1. **Wallet** (point 1): **decided 2026-12-09**. Users pay with any Lightning wallet
   (QR, WebLN, NWC), and there is no required passkey wallet.
   - 1b. **Optional built-in wallet in deContact**: Breez Spark through a custom
     `PrfProvider` fed from the vault root (one passkey for identity and wallet), or
     none? See "One credential for identity and money?".
2. **Payment backend for operators**: with plain invoices only, NWC `make_invoice`
   is enough (no own node); LND (invoice-only macaroon) or CLN for operators who run
   one. Recommendation: NWC for our relay first, the interface for all.
2b. **Credit model** (point 4, changed 2026-12-09): account per owner DID
   (recommended), with `maxCreditDays` (proposed 90). What happens to unused credit on
   detach, takedown or shutdown?
3. **Tariff**: base per database + per MB (recommended) or per MB only; values from
   the S4 series; sat-denominated with optional EUR peg?
4. **Grace period** and what an expired database falls back to (free tier size).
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
10. **Legal**: the questions above, before P3.
