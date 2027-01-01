import { randomUUID } from 'node:crypto'
import { rm } from 'node:fs/promises'
import { join, resolve, sep } from 'node:path'

import { logger } from '@libp2p/logger'
import { Key } from 'interface-datastore'
import type { Datastore } from 'interface-datastore'
import { CID } from 'multiformats/cid'
import { base58btc } from 'multiformats/bases/base58'
import PQueue from 'p-queue'

import { isCidText } from './database-address.js'

import type { DatabaseService } from './database.js'
import { measureDirectory } from './storage-usage.js'

const log = logger('le-space:relay:operator-jobs')

const ORBITDB_PREFIX = '/orbitdb/'
const IPFS_PREFIX = '/ipfs/'

const PREFIX = '/le-space/relay/operator'
const REMOVED_PREFIX = `${PREFIX}/removed`
const CANDIDATE_PREFIX = `${PREFIX}/gc-candidate`
const DIRECTORY_PREFIX = `${PREFIX}/gc-directory`
const AUDIT_PREFIX = `${PREFIX}/audit`

/** How many finished jobs are kept in memory; the audit trail keeps them all. */
const MAX_JOBS_IN_MEMORY = 200

/** Who asked, as the operator gate saw it. Never the token itself. */
export type OperatorCaller = {
  via: 'token' | 'loopback'
  remoteAddress: string | null
  forwardedFor: string | null
}

export type OperatorJobKind = 'unpin-database' | 'gc' | 'readmit-database'
export type OperatorJobStatus = 'queued' | 'running' | 'done' | 'failed'

export type OperatorJob = {
  id: string
  kind: OperatorJobKind
  /** The database address, or null for GC. */
  target: string | null
  dryRun: boolean
  status: OperatorJobStatus
  createdAt: string
  startedAt: string | null
  finishedAt: string | null
  caller: OperatorCaller
  result: Record<string, unknown> | null
  error: string | null
}

/** What a GC candidate was, kept for the report. */
type CandidateKind = 'entry' | 'manifest' | 'access-controller' | 'media'

type Candidate = { cid: string; dbAddress: string; kind: CandidateKind; jobId: string }
type DirectoryCandidate = { path: string; dbAddress: string; jobId: string }

export type OperatorJobsInit = {
  datastore: Datastore
  databaseService: DatabaseService
  /** OrbitDB's directory, under which each database keeps its heads and index. */
  orbitdbDirectory?: string
  now?: () => Date
}

export class OperatorJobError extends Error {
  constructor(
    readonly code: 'invalid_address' | 'job_not_found',
    message: string,
  ) {
    super(message)
  }
}

function encodeSegment(value: string): string {
  return Buffer.from(value, 'utf8').toString('base64url')
}

function encode(value: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value))
}

function decode<T>(bytes: Uint8Array): T {
  return JSON.parse(Buffer.from(bytes).toString('utf8')) as T
}

/**
 * Accepts `/orbitdb/<hash>`, `/orbitdb/<hash>/<name>` or the bare `<hash>`,
 * and returns `/orbitdb/<hash>`, the form the relay keys databases by.
 */
export function normalizeDatabaseAddress(raw: string): string | null {
  const text = raw.trim()
  const hash = text.startsWith(ORBITDB_PREFIX) ? text.slice(ORBITDB_PREFIX.length).split('/')[0] : text
  // Bounded: a longer text is no hash of a manifest, and parsing one takes long.
  if (!/^[1-9A-HJ-NP-Za-km-z]{40,119}$/.test(hash)) return null
  try {
    CID.parse(hash, base58btc)
  } catch {
    return null
  }
  return `${ORBITDB_PREFIX}${hash}`
}

/**
 * Operator removal and garbage collection (S7, the operator part).
 *
 * Two steps, kept apart as the plan asks:
 *
 * 1. **Unpin a database** (`POST /admin/databases/:address/unpin`). The
 *    database is refused from then on (no sync, no heads exchange, no join),
 *    closed, its pins are removed and every block that lost its pin becomes a
 *    GC candidate. Its inventory record is dropped. A dry run reports what
 *    would go and what stays, and why, and changes nothing.
 * 2. **GC** (`POST /admin/gc`). Deletes the candidates that are still unpinned
 *    and not used by a database the relay keeps, and the removed databases'
 *    OrbitDB directories. A dry run reports the bytes it would free.
 *
 * What is shared is kept: an access-controller database or `/ipfs/` block
 * another kept database uses, media another database refers to, media whose
 * referrers are not known completely (recorded before referrers were), and
 * every writer identity block (tiny, and not attributable to one database).
 * Helia's own `gc()` is not used: it deletes every unpinned block, and the
 * relay keeps access-controller blocks and identity blocks unpinned.
 *
 * Jobs run one at a time, in order. Every job is written to an audit trail in
 * the datastore when it is asked for and when it ends.
 */
export class OperatorJobs {
  private readonly datastore: Datastore
  private readonly db: DatabaseService
  private readonly orbitdbDirectory: string | null
  private readonly now: () => Date
  private readonly queue = new PQueue({ concurrency: 1 })
  private readonly jobs = new Map<string, OperatorJob>()

  constructor(init: OperatorJobsInit) {
    this.datastore = init.datastore
    this.db = init.databaseService
    this.orbitdbDirectory = init.orbitdbDirectory ? resolve(init.orbitdbDirectory) : null
    this.now = init.now ?? (() => new Date())
  }

  /** Load the removed databases into the database service. */
  async load(): Promise<void> {
    try {
      for await (const { value } of this.datastore.query({ prefix: REMOVED_PREFIX })) {
        try {
          const { address } = decode<{ address: string }>(value)
          if (typeof address === 'string') this.db.removedDatabases.add(address)
        } catch {
          // an unreadable record is skipped, not deleted
        }
      }
    } catch (error) {
      log('could not load removed databases: %s', errorMessage(error))
    }
    if (this.db.removedDatabases.size > 0) {
      log('%d databases removed by the operator are refused', this.db.removedDatabases.size)
    }
  }

  /** Ask for an unpin of one database. Runs in the background; poll {@link OperatorJobs.job}. */
  unpinDatabase(rawAddress: string, opts: { dryRun: boolean; caller: OperatorCaller }): OperatorJob {
    const address = normalizeDatabaseAddress(rawAddress)
    if (address == null) throw new OperatorJobError('invalid_address', `Not an OrbitDB address: ${rawAddress}`)
    return this.submit('unpin-database', address, opts, (job) => this.runUnpin(job, address))
  }

  /** Ask for a GC run. Runs in the background. */
  gc(opts: { dryRun: boolean; caller: OperatorCaller }): OperatorJob {
    return this.submit('gc', null, opts, (job) => this.runGc(job))
  }

  /**
   * Accept a removed database again. Its GC candidates that are still on disk
   * are dropped at the next GC instead of deleted; its pins are not restored,
   * so the next sync starts from what is left.
   */
  readmitDatabase(rawAddress: string, opts: { caller: OperatorCaller }): OperatorJob {
    const address = normalizeDatabaseAddress(rawAddress)
    if (address == null) throw new OperatorJobError('invalid_address', `Not an OrbitDB address: ${rawAddress}`)
    return this.submit('readmit-database', address, { dryRun: false, caller: opts.caller }, async () => {
      const wasRemoved = this.db.removedDatabases.delete(address)
      await Promise.resolve(this.datastore.delete(new Key(`${REMOVED_PREFIX}/${encodeSegment(address)}`))).catch(() => {})
      return { wasRemoved }
    })
  }

  job(id: string): OperatorJob | null {
    return this.jobs.get(id) ?? null
  }

  /** The jobs in memory, newest first. */
  recentJobs(limit = 50): OperatorJob[] {
    return Array.from(this.jobs.values()).reverse().slice(0, limit)
  }

  async stop(): Promise<void> {
    this.queue.pause()
    this.queue.clear()
    await this.queue.onIdle()
  }

  private submit(
    kind: OperatorJobKind,
    target: string | null,
    opts: { dryRun: boolean; caller: OperatorCaller },
    work: (job: OperatorJob) => Promise<Record<string, unknown>>,
  ): OperatorJob {
    const job: OperatorJob = {
      id: randomUUID(),
      kind,
      target,
      dryRun: opts.dryRun,
      status: 'queued',
      createdAt: this.now().toISOString(),
      startedAt: null,
      finishedAt: null,
      caller: opts.caller,
      result: null,
      error: null,
    }
    this.jobs.set(job.id, job)
    while (this.jobs.size > MAX_JOBS_IN_MEMORY) {
      const oldest = this.jobs.keys().next().value
      if (oldest === undefined) break
      this.jobs.delete(oldest)
    }
    void this.audit(job)
    console.log(
      `Operator job ${job.id}: ${kind}${target ? ` ${target}` : ''}${job.dryRun ? ' (dry run)' : ''} asked for via ${opts.caller.via}`,
    )
    void this.queue.add(async () => {
      job.status = 'running'
      job.startedAt = this.now().toISOString()
      try {
        job.result = await work(job)
        job.status = 'done'
      } catch (error) {
        job.status = 'failed'
        job.error = errorMessage(error)
      }
      job.finishedAt = this.now().toISOString()
      await this.audit(job)
      console.log(
        `Operator job ${job.id}: ${kind}${job.dryRun ? ' (dry run)' : ''} ${job.status}` +
          (job.error ? `: ${job.error}` : ''),
      )
    })
    return job
  }

  private async audit(job: OperatorJob): Promise<void> {
    try {
      await this.datastore.put(
        new Key(`${AUDIT_PREFIX}/${job.createdAt.replace(/[:.]/g, '-')}-${job.id}`),
        encode(job),
      )
    } catch (error) {
      log('could not write the audit record of job %s: %s', job.id, errorMessage(error))
    }
  }

  /**
   * Where each kept database's access control lives: the access-controller
   * databases they read and the `/ipfs/` blocks they or those databases name.
   * Read from local manifests only.
   */
  private async accessInUse(kept: Set<string>): Promise<{
    controllerDatabases: Map<string, string[]>
    ipfsBlocks: Set<string>
  }> {
    const controllerDatabases = new Map<string, string[]>()
    const ipfsBlocks = new Set<string>()
    const noteIpfs = (accessController: unknown) => {
      if (typeof accessController === 'string' && accessController.startsWith(IPFS_PREFIX)) {
        const key = cidKey(accessController.slice(IPFS_PREFIX.length))
        if (key != null) ipfsBlocks.add(key)
      }
    }
    for (const address of kept) {
      const manifest = await this.db.readLocalManifest(address)
      if (manifest == null) continue
      const controller = this.db.orbitdbAccessAddress(manifest.accessController)
      if (controller == null) {
        noteIpfs(manifest.accessController)
        continue
      }
      controllerDatabases.set(controller, [...(controllerDatabases.get(controller) ?? []), address])
      const controllerManifest = await this.db.readLocalManifest(controller)
      noteIpfs(controllerManifest?.accessController)
    }
    return { controllerDatabases, ipfsBlocks }
  }

  /**
   * The entry hashes and media CIDs of a database, read from every entry of
   * the open database (not from the relay's update events, which see only the
   * newest entry of a batch).
   */
  private async readDatabase(
    address: string,
    opts: { entries?: boolean } = {},
  ): Promise<{ entries: string[]; media: Set<string> }> {
    const { db, release } = await this.db.openForOperator(address)
    try {
      const entries: string[] = []
      const media = new Set<string>()
      let batch: any[] = []
      const flush = () => {
        for (const cid of this.db.mediaCidsOfEntries(batch)) {
          const key = cidKey(cid) ?? cid
          media.add(key)
        }
        batch = []
      }
      for await (const entry of db.log.iterator()) {
        if (opts.entries !== false && typeof entry?.hash === 'string') entries.push(entry.hash)
        batch.push(entry)
        if (batch.length >= 500) flush()
      }
      flush()
      return { entries, media }
    } finally {
      await release()
    }
  }

  /**
   * Which of `candidates` the entries of another kept database refer to.
   * Every kept database is read, open or not: the inventory's referrers are
   * not enough, because the relay learns media from update events, and
   * OrbitDB emits one only for the newest entry of a batch it joins.
   *
   * @returns The CIDs still referred to, how many databases were read, and
   * how many could not be (then nothing may be unpinned).
   */
  private async referencedElsewhere(
    candidates: Set<string>,
    kept: Set<string>,
  ): Promise<{ referenced: Set<string>; read: number; unreadable: string[] }> {
    const referenced = new Set<string>()
    const unreadable: string[] = []
    let read = 0
    if (candidates.size === 0) return { referenced, read, unreadable }
    for (const address of kept) {
      if (!(await this.db.hasLocalManifest(address))) continue
      try {
        const { media } = await this.readDatabase(address, { entries: false })
        read++
        for (const cid of media) if (candidates.has(cid)) referenced.add(cid)
      } catch (error) {
        unreadable.push(address)
        log('could not read %s for shared media: %s', address, errorMessage(error))
      }
    }
    return { referenced, read, unreadable }
  }

  private async runUnpin(job: OperatorJob, address: string): Promise<Record<string, unknown>> {
    const alreadyRemoved = this.db.removedDatabases.has(address)
    if (!(await this.db.hasLocalManifest(address))) {
      throw new Error(
        alreadyRemoved
          ? `${address} was removed already and its manifest is gone`
          : `${address} is not held by this relay`,
      )
    }

    const kept = this.db.keptDatabaseAddresses()
    kept.delete(address)
    let inUse = await this.accessInUse(kept)

    // A database other databases use as their access controller is not
    // removed: they could not be opened any more.
    const readers = inUse.controllerDatabases.get(address)
    if (readers != null && readers.length > 0) {
      throw new Error(
        `${address} is the access controller of ${readers.length} kept database(s), e.g. ${readers.slice(0, 3).join(', ')}`,
      )
    }

    const manifest = await this.db.readLocalManifest(address)
    const controller = this.db.orbitdbAccessAddress(manifest?.accessController)
    // The relay holds an access-controller database open beside the database
    // that reads it, so being kept says nothing; another reader does.
    const controllerShared = controller != null && (inUse.controllerDatabases.get(controller)?.length ?? 0) > 0
    if (controller != null && !controllerShared && kept.delete(controller)) {
      inUse = await this.accessInUse(kept)
    }
    let ipfsBlock: string | null = null
    const ipfsBlockOf = (ac: unknown) =>
      typeof ac === 'string' && ac.startsWith(IPFS_PREFIX) ? cidKey(ac.slice(IPFS_PREFIX.length)) : null
    if (controller == null) {
      ipfsBlock = ipfsBlockOf(manifest?.accessController)
    } else if (!controllerShared) {
      ipfsBlock = ipfsBlockOf((await this.db.readLocalManifest(controller))?.accessController)
    }
    const ipfsBlockShared = ipfsBlock != null && inUse.ipfsBlocks.has(ipfsBlock)

    // From here on the database takes nothing in, so what is read below is
    // all there is. A dry run does not get this far before reading.
    if (!job.dryRun) {
      await this.markRemoved(address, job.id)
      if (controller != null && !controllerShared) await this.markRemoved(controller, job.id)
    }

    const own = await this.readDatabase(address)
    const controllerData =
      controller != null && !controllerShared && (await this.db.hasLocalManifest(controller))
        ? await this.readDatabase(controller)
        : null

    // Media: what this database's entries refer to, and what the inventory
    // attributes to it. Unpinned only when no other kept database's entries
    // refer to it; if one of them cannot be read, none is unpinned.
    const inventory = this.db.inventory
    const mediaCandidates = new Set<string>(own.media)
    for (const record of inventory?.allMedia() ?? []) {
      if (record.dbAddresses?.includes(address) || record.dbAddress === address) {
        mediaCandidates.add(cidKey(record.cid) ?? record.cid)
      }
    }
    const elsewhere = await this.referencedElsewhere(mediaCandidates, kept)
    const mediaToUnpin: string[] = []
    const mediaKept = {
      otherReferrers: elsewhere.referenced.size,
      unreadableDatabases: elsewhere.unreadable.length > 0 ? mediaCandidates.size - elsewhere.referenced.size : 0,
    }
    if (elsewhere.unreadable.length === 0) {
      for (const cid of mediaCandidates) if (!elsewhere.referenced.has(cid)) mediaToUnpin.push(cid)
    }

    const plan = {
      address,
      entries: own.entries.length,
      accessController: controller
        ? { database: controller, shared: controllerShared, entries: controllerData?.entries.length ?? 0 }
        : null,
      accessControllerBlock: ipfsBlock ? { cid: ipfsBlock, shared: ipfsBlockShared } : null,
      media: {
        unpin: mediaToUnpin.length,
        kept: mediaKept,
        databasesRead: elsewhere.read,
        ...(elsewhere.unreadable.length > 0 ? { unreadable: elsewhere.unreadable.slice(0, 10) } : {}),
      },
      identities: 'kept (shared between databases, not attributable)',
    }
    if (job.dryRun) {
      return { ...plan, estimatedBytes: await this.estimateBytes([...own.entries, ...mediaToUnpin]) }
    }

    for (const target of [address, ...(controller != null && !controllerShared ? [controller] : [])]) {
      if (!(await this.db.closeForRemoval(target))) {
        throw new Error(`${target} is still in use after 60 s; it stays refused, run the unpin again`)
      }
    }

    const candidates: Candidate[] = []
    const unpinned = { entries: 0, manifests: 0, media: 0, blocks: 0 }
    const unpin = async (cid: string, kind: CandidateKind, dbAddress: string) => {
      const visited = await this.unpinOne(cid)
      if (visited.pinned) {
        if (kind === 'entry') unpinned.entries++
        else if (kind === 'manifest') unpinned.manifests++
        else if (kind === 'media') unpinned.media++
      }
      for (const block of visited.blocks) candidates.push({ cid: block, dbAddress, kind, jobId: job.id })
    }

    for (const hash of own.entries) await unpin(hash, 'entry', address)
    await unpin(address.slice(ORBITDB_PREFIX.length), 'manifest', address)
    if (controller != null && !controllerShared) {
      for (const hash of controllerData?.entries ?? []) await unpin(hash, 'access-controller', controller)
      await unpin(controller.slice(ORBITDB_PREFIX.length), 'access-controller', controller)
    }
    if (ipfsBlock != null && !ipfsBlockShared) {
      candidates.push({ cid: ipfsBlock, dbAddress: address, kind: 'access-controller', jobId: job.id })
    }
    // The inventory and the relay's in-memory sets spell media CIDs as the
    // entries did; forget each spelling that names an unpinned one.
    const unpinnedMedia = new Set(mediaToUnpin)
    for (const cid of mediaToUnpin) await unpin(cid, 'media', address)
    for (const record of inventory?.allMedia() ?? []) {
      if (unpinnedMedia.has(cidKey(record.cid) ?? record.cid)) this.db.forgetUnpinnedMedia(record.cid)
    }
    for (const cid of own.media) if (unpinnedMedia.has(cid)) this.db.forgetUnpinnedMedia(cid)
    unpinned.blocks = new Set(candidates.map((c) => c.cid)).size

    await this.saveCandidates(candidates)
    const directories: DirectoryCandidate[] = []
    for (const target of [address, ...(controller != null && !controllerShared ? [controller] : [])]) {
      const path = this.directoryOf(target)
      if (path != null) directories.push({ path, dbAddress: target, jobId: job.id })
    }
    await this.saveDirectories(directories)

    for (const record of inventory?.allMedia() ?? []) {
      if (record.dbAddresses?.includes(address) || record.dbAddress === address) {
        inventory?.dropMediaReferrer(record.cid, address)
      }
    }
    this.db.forgetRemovedDatabase(address)
    if (controller != null && !controllerShared) this.db.forgetRemovedDatabase(controller)
    await inventory?.flush().catch(() => {})

    return {
      ...plan,
      unpinned,
      gcCandidates: unpinned.blocks,
      gcDirectories: directories.length,
      next: 'POST /admin/gc frees the space; run it with "dryRun": true first',
    }
  }

  /**
   * Remove one pin, if there is one, and return every block that lost it (a
   * media DAG has many). A CID that was not pinned is still returned, as a
   * candidate GC checks again.
   */
  private async unpinOne(cidText: string): Promise<{ pinned: boolean; blocks: string[] }> {
    const cid = parseCid(cidText)
    if (cid == null) return { pinned: false, blocks: [] }
    const pins = this.db.ipfs?.pins
    const blocks = new Set<string>([cid.toString()])
    try {
      for await (const visited of pins.rm(cid)) blocks.add(visited.toString())
      return { pinned: true, blocks: Array.from(blocks) }
    } catch {
      return { pinned: false, blocks: Array.from(blocks) }
    }
  }

  private async markRemoved(address: string, jobId: string): Promise<void> {
    this.db.removedDatabases.add(address)
    await this.datastore.put(
      new Key(`${REMOVED_PREFIX}/${encodeSegment(address)}`),
      encode({ address, removedAt: this.now().toISOString(), jobId }),
    )
  }

  private async saveCandidates(candidates: Candidate[]): Promise<void> {
    const unique = new Map(candidates.map((c) => [c.cid, c]))
    const batch = (this.datastore as any).batch?.()
    for (const candidate of unique.values()) {
      const key = new Key(`${CANDIDATE_PREFIX}/${candidate.cid}`)
      if (batch != null) batch.put(key, encode(candidate))
      else await this.datastore.put(key, encode(candidate))
    }
    if (batch != null) await batch.commit()
  }

  private async saveDirectories(directories: DirectoryCandidate[]): Promise<void> {
    for (const directory of directories) {
      await this.datastore.put(
        new Key(`${DIRECTORY_PREFIX}/${encodeSegment(directory.path)}`),
        encode(directory),
      )
    }
  }

  /**
   * The OrbitDB directory of a database (`<orbitdbDirectory>/orbitdb/<hash>`),
   * or null when it would not lie strictly inside OrbitDB's directory.
   */
  private directoryOf(address: string): string | null {
    if (this.orbitdbDirectory == null) return null
    const path = resolve(join(this.orbitdbDirectory, address))
    const root = resolve(this.orbitdbDirectory, 'orbitdb') + sep
    return path.startsWith(root) && path.length > root.length ? path : null
  }

  private async estimateBytes(cids: string[]): Promise<number> {
    let bytes = 0
    for (const text of cids) {
      const cid = parseCid(text)
      if (cid == null) continue
      bytes += (await this.db.readLocalBlock(cid))?.length ?? 0
    }
    return bytes
  }

  private async runGc(job: OperatorJob): Promise<Record<string, unknown>> {
    const kept = this.db.keptDatabaseAddresses()
    const inUse = await this.accessInUse(kept)
    const keptManifests = new Set<string>()
    for (const address of kept) {
      const key = cidKey(address.slice(ORBITDB_PREFIX.length))
      if (key != null) keptManifests.add(key)
    }
    const helia = this.db.ipfs
    const lock = helia?.blockstore?.lock
    const local = this.db.localBlockstore

    const blocks = { deleted: 0, bytes: 0 }
    const skipped = { pinnedAgain: 0, inUse: 0, readmitted: 0, missing: 0 }
    const forget: Key[] = []

    for await (const { key, value } of this.datastore.query({ prefix: CANDIDATE_PREFIX })) {
      let candidate: Candidate
      try {
        candidate = decode<Candidate>(value)
      } catch {
        continue
      }
      // Readmitted since the unpin: its blocks are its data again.
      if (!this.db.removedDatabases.has(candidate.dbAddress)) {
        skipped.readmitted++
        forget.push(key)
        continue
      }
      const cid = parseCid(candidate.cid)
      if (cid == null) {
        forget.push(key)
        continue
      }
      if (inUse.ipfsBlocks.has(cid.toString()) || keptManifests.has(cid.toString())) {
        skipped.inUse++
        forget.push(key)
        continue
      }
      // Checked and deleted under the blockstore's write lock, as Helia's own
      // gc does, so a pin cannot land between the check and the delete.
      const release = lock != null ? await lock.writeLock() : null
      try {
        if (await helia?.pins?.isPinned(cid)) {
          skipped.pinnedAgain++
          forget.push(key)
          continue
        }
        const block = await this.db.readLocalBlock(cid)
        if (block == null) {
          skipped.missing++
          forget.push(key)
          continue
        }
        blocks.deleted++
        blocks.bytes += block.length
        if (!job.dryRun) {
          await local?.delete?.(cid)
          forget.push(key)
        }
      } finally {
        release?.()
      }
    }

    const directories = { deleted: 0, bytes: 0, inUse: 0 }
    for await (const { key, value } of this.datastore.query({ prefix: DIRECTORY_PREFIX })) {
      let candidate: DirectoryCandidate
      try {
        candidate = decode<DirectoryCandidate>(value)
      } catch {
        continue
      }
      if (!this.db.removedDatabases.has(candidate.dbAddress)) {
        forget.push(key)
        continue
      }
      if (this.db.isOpenNow(candidate.dbAddress) || this.directoryOf(candidate.dbAddress) !== candidate.path) {
        directories.inUse++
        continue
      }
      const usage = await measureDirectory(candidate.path)
      directories.deleted++
      directories.bytes += usage.bytes ?? 0
      if (!job.dryRun) {
        await rm(candidate.path, { recursive: true, force: true })
        forget.push(key)
      }
    }

    // A dry run changes nothing, not even the bookkeeping.
    if (!job.dryRun) {
      for (const key of forget) await Promise.resolve(this.datastore.delete(key)).catch(() => {})
    }

    return {
      blocks,
      directories,
      skipped,
      freedBytes: blocks.bytes + directories.bytes,
      ...(job.dryRun ? { note: 'dry run: nothing was deleted' } : {}),
    }
  }
}

/**
 * One spelling per block: OrbitDB writes base58btc (`zdpu…`), Helia yields
 * CID objects whose `toString()` is base32. Null for text that is not a CID.
 */
export function cidKey(text: string): string | null {
  return parseCid(text)?.toString() ?? null
}

function parseCid(text: string): CID | null {
  // A longer text is no CID, and parsing one takes long.
  if (!isCidText(text)) return null
  try {
    return text.startsWith('z') ? CID.parse(text, base58btc) : CID.parse(text)
  } catch {
    return null
  }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}
