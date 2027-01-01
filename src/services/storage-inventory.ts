import { Key } from 'interface-datastore'
import type { Datastore } from 'interface-datastore'

import { logger } from '@libp2p/logger'

const log = logger('le-space:relay:inventory')

/**
 * What the relay holds, in a form that survives a restart.
 *
 * `DatabaseService` already tracks the databases it has synced
 * (`pinnedDatabasesByAddress`) and the media it has pinned
 * (`pinnedImageCids`), but both are a plain `Map`/`Set` in memory: they are a
 * sync history of the current process, not an inventory. After a restart the
 * relay still holds every block on disk, pinned, and can no longer say what
 * any of it is or where it came from.
 *
 * That gap is why this exists before any retention rule does. A quota or a
 * deletion policy chosen without knowing the current numbers either never
 * fires or takes production with it, so the measurement comes first (#11
 * Phase 2's last bullet, and the row #53 needs to meter anything).
 *
 * This deliberately does **not** delete, unpin or enforce anything. It records.
 * An operator removal (S7, `operator-jobs.ts`) is what unpins; it only asks
 * the inventory to forget the records of what it removed.
 *
 * It also records only databases the relay actually works for, never every
 * `/orbitdb/` topic it merely observes. Pubsub sightings are untrusted input,
 * and a record per sighting would be exactly the unbounded growth #11 is
 * about — the inventory would become the thing that needs a quota.
 */

/** Where the relay learned about a database. */
export type InventoryOrigin =
  /** Seen on a pubsub `message` or `subscription-change` for its topic. */
  | 'pubsub'
  /** Asked for explicitly over `POST /pinning/sync`. */
  | 'pinning-sync'
  /**
   * A peer opened `/orbitdb/heads/<address>` against the relay.
   *
   * Not produced yet: that handler refuses an address the relay does not
   * already know, so such a database is always recorded by an earlier sync.
   */
  | 'heads-protocol'
  /** Named by configuration. Not produced until the allowlist of #11 Phase 2 exists. */
  | 'configured'
  /** Recorded before this field existed, or by a caller that did not say. */
  | 'unknown'

export type DatabaseInventoryRecord = {
  address: string
  /** First time this relay saw the database at all. */
  firstSeenAt: string
  /** Last time it synced, replicated or answered for it. */
  lastAccessAt: string
  /** How it first arrived. Kept as first-seen, not overwritten by later traffic. */
  origin: InventoryOrigin
  /** Entries in the relay's own snapshot at the last access, when it could count them. */
  entryCount: number | null
  /** Media CIDs attributed to this database so far. */
  mediaCount: number
}

export type MediaInventoryRecord = {
  cid: string
  firstSeenAt: string
  /** When the pin completed, or null while it is only known about. */
  pinnedAt: string | null
  /** The database whose entry referenced it, when that was known. */
  dbAddress: string | null
  /**
   * Every database whose entries were seen referring to it. Absent on records
   * written before this field existed: for those the list is not known to be
   * complete, and an operator removal does not unpin them.
   */
  dbAddresses?: string[]
}

export type InventorySummary = {
  databases: number
  mediaCids: number
  pinnedMediaCids: number
  /** Oldest `firstSeenAt` across databases, or null when there are none. */
  oldestDatabaseSeenAt: string | null
  newestDatabaseSeenAt: string | null
  /** Records waiting to be written to disk. */
  pendingWrites: number
}

export type InventoryPage<T> = {
  records: T[]
  total: number
  /** Pass as `cursor` for the next page, or null at the end. */
  nextCursor: string | null
}

const PREFIX = '/le-space/relay/inventory'
const DB_PREFIX = `${PREFIX}/db`
const MEDIA_PREFIX = `${PREFIX}/media`

const DEFAULT_FLUSH_MS = 5_000
const DEFAULT_PAGE_SIZE = 100
const MAX_PAGE_SIZE = 1_000

/**
 * An OrbitDB address contains `/`, which a datastore `Key` reads as a path
 * separator. Encoding keeps one record one key, and keeps a database whose
 * name happens to look like a path from colliding with another.
 */
function encodeSegment(value: string): string {
  return Buffer.from(value, 'utf8').toString('base64url')
}

function decodeSegment(segment: string): string {
  return Buffer.from(segment, 'base64url').toString('utf8')
}

function dbKey(address: string): Key {
  return new Key(`${DB_PREFIX}/${encodeSegment(address)}`)
}

function mediaKey(cid: string): Key {
  return new Key(`${MEDIA_PREFIX}/${encodeSegment(cid)}`)
}

export type StorageInventoryInit = {
  datastore: Datastore
  /** How often dirty records are written. 0 writes synchronously on every change (tests). */
  flushIntervalMs?: number
  /** Injected in tests so timestamps are predictable. */
  now?: () => Date
}

/**
 * Records what the relay holds, cached in memory and written back in batches.
 *
 * Reads are served from the cache, so a hot path like "has this media already
 * been seen" costs nothing. Writes are coalesced: `lastAccessAt` changes on
 * every sync of every database, and writing that through would turn the
 * inventory into the relay's busiest disk user. Dirty records are flushed on
 * an interval and on {@link StorageInventory.stop}.
 */
export class StorageInventory {
  private readonly datastore: Datastore
  private readonly flushIntervalMs: number
  private readonly now: () => Date

  private readonly databases = new Map<string, DatabaseInventoryRecord>()
  private readonly media = new Map<string, MediaInventoryRecord>()

  private readonly dirtyDatabases = new Set<string>()
  private readonly dirtyMedia = new Set<string>()

  private timer: ReturnType<typeof setInterval> | null = null
  private loaded = false
  private stopped = false
  private flushing: Promise<void> | null = null

  constructor(init: StorageInventoryInit) {
    this.datastore = init.datastore
    this.flushIntervalMs = init.flushIntervalMs ?? DEFAULT_FLUSH_MS
    this.now = init.now ?? (() => new Date())
  }

  /**
   * Read what is already on disk into the cache.
   *
   * A record that cannot be parsed is dropped from the cache and left on disk:
   * losing one row of bookkeeping must not stop the relay from starting, and
   * deleting data because it looked wrong is exactly what this module is not
   * for.
   */
  async load(): Promise<void> {
    if (this.loaded) return
    let databases = 0
    let media = 0
    let unreadable = 0

    for (const prefix of [DB_PREFIX, MEDIA_PREFIX]) {
      try {
        for await (const entry of this.datastore.query({ prefix })) {
          try {
            const parsed = JSON.parse(Buffer.from(entry.value).toString('utf8'))
            if (prefix === DB_PREFIX) {
              const record = normalizeDatabaseRecord(parsed)
              if (record == null) throw new Error('shape')
              this.databases.set(record.address, record)
              databases++
            } else {
              const record = normalizeMediaRecord(parsed)
              if (record == null) throw new Error('shape')
              this.media.set(record.cid, record)
              media++
            }
          } catch {
            unreadable++
          }
        }
      } catch (error) {
        // An empty or absent prefix is not an error; a broken datastore is,
        // but the relay can still run without its bookkeeping.
        log('inventory load failed for %s: %s', prefix, error instanceof Error ? error.message : String(error))
      }
    }

    this.loaded = true
    log(
      'inventory loaded: %d databases, %d media CIDs%s',
      databases,
      media,
      unreadable > 0 ? `, ${unreadable} unreadable records skipped` : '',
    )
    this.startTimer()
  }

  private startTimer(): void {
    if (this.timer != null || this.flushIntervalMs <= 0 || this.stopped) return
    this.timer = setInterval(() => {
      void this.flush().catch((error) => {
        log('inventory flush failed: %s', error instanceof Error ? error.message : String(error))
      })
    }, this.flushIntervalMs)
    this.timer.unref?.()
  }

  /**
   * Note that a database was seen, synced or answered for.
   *
   * @param address the OrbitDB address
   * @param opts `origin` is kept only the first time; `entryCount` replaces the
   * stored count only when it is a positive number, so an empty scan does not
   * erase a positive one (the same rule `recordSyncProof` applies to its
   * proof). A stored count of 0 becomes "not known" (null) when entries came
   * and were not counted: the database is no longer known to be empty.
   */
  recordDatabase(
    address: string,
    opts: { origin?: InventoryOrigin; entryCount?: number | null } = {},
  ): DatabaseInventoryRecord {
    const at = this.now().toISOString()
    const existing = this.databases.get(address)
    const record: DatabaseInventoryRecord = existing
      ? {
          ...existing,
          lastAccessAt: at,
          entryCount:
            typeof opts.entryCount === 'number' && opts.entryCount > 0
              ? opts.entryCount
              : existing.entryCount === 0 && opts.entryCount === null
                ? null
                : existing.entryCount,
        }
      : {
          address,
          firstSeenAt: at,
          lastAccessAt: at,
          origin: opts.origin ?? 'unknown',
          entryCount: typeof opts.entryCount === 'number' ? opts.entryCount : null,
          mediaCount: 0,
        }
    this.databases.set(address, record)
    this.dirtyDatabases.add(address)
    return record
  }

  /**
   * Note a media CID the relay knows about, and whether it is pinned yet.
   *
   * @param cid the media CID as the entry spelled it
   * @param opts `dbAddress` attributes it to a database (counted once);
   * `pinned` records that the pin completed
   */
  recordMedia(cid: string, opts: { dbAddress?: string | null; pinned?: boolean } = {}): MediaInventoryRecord {
    const at = this.now().toISOString()
    const existing = this.media.get(cid)
    const dbAddress = opts.dbAddress ?? existing?.dbAddress ?? null
    const record: MediaInventoryRecord = existing
      ? {
          ...existing,
          dbAddress,
          pinnedAt: opts.pinned ? (existing.pinnedAt ?? at) : existing.pinnedAt,
          ...(existing.dbAddresses != null
            ? { dbAddresses: withAddress(existing.dbAddresses, opts.dbAddress ?? null) }
            : {}),
        }
      : {
          cid,
          firstSeenAt: at,
          pinnedAt: opts.pinned ? at : null,
          dbAddress,
          dbAddresses: dbAddress != null ? [dbAddress] : [],
        }
    this.media.set(cid, record)
    this.dirtyMedia.add(cid)

    // Attribute it to its database once, the first time both are known.
    if (dbAddress != null && existing?.dbAddress == null) {
      const db = this.databases.get(dbAddress)
      if (db != null) {
        this.databases.set(dbAddress, { ...db, mediaCount: db.mediaCount + 1 })
        this.dirtyDatabases.add(dbAddress)
      }
    }
    return record
  }

  /**
   * Note that a database's entries refer to a media CID. Writes only when the
   * database is new to the record, so calling it on every scan costs nothing.
   * A record the relay has not created yet is created by `recordMedia`, and a
   * record from before `dbAddresses` existed is left as it is.
   */
  noteMediaReferrer(cid: string, dbAddress: string): void {
    const existing = this.media.get(cid)
    if (existing?.dbAddresses == null || existing.dbAddresses.includes(dbAddress)) return
    this.media.set(cid, { ...existing, dbAddresses: [...existing.dbAddresses, dbAddress] })
    this.dirtyMedia.add(cid)
  }

  /**
   * Drop a database's record (an operator removed it). Its media records are
   * not touched here; the caller forgets each one it unpinned and takes the
   * database out of the referrers of the others.
   */
  forgetDatabase(address: string): void {
    if (!this.databases.delete(address)) return
    this.dirtyDatabases.add(address)
  }

  /** Drop a media record (it was unpinned). */
  forgetMedia(cid: string): void {
    if (!this.media.delete(cid)) return
    this.dirtyMedia.add(cid)
  }

  /** Take a removed database out of a media record's referrers. */
  dropMediaReferrer(cid: string, dbAddress: string): void {
    const existing = this.media.get(cid)
    if (existing == null) return
    const dbAddresses = existing.dbAddresses?.filter((address) => address !== dbAddress)
    this.media.set(cid, {
      ...existing,
      dbAddress: existing.dbAddress === dbAddress ? (dbAddresses?.[0] ?? null) : existing.dbAddress,
      ...(dbAddresses != null ? { dbAddresses } : {}),
    })
    this.dirtyMedia.add(cid)
  }

  /** Every database address on record. */
  databaseAddresses(): string[] {
    return Array.from(this.databases.keys())
  }

  /** Every media record. */
  allMedia(): MediaInventoryRecord[] {
    return Array.from(this.media.values())
  }

  getDatabase(address: string): DatabaseInventoryRecord | null {
    return this.databases.get(address) ?? null
  }

  getMedia(cid: string): MediaInventoryRecord | null {
    return this.media.get(cid) ?? null
  }

  /** Databases, newest access first, paginated. */
  listDatabases(opts: { cursor?: string; limit?: number } = {}): InventoryPage<DatabaseInventoryRecord> {
    const sorted = Array.from(this.databases.values()).sort((a, b) =>
      a.lastAccessAt === b.lastAccessAt ? a.address.localeCompare(b.address) : b.lastAccessAt.localeCompare(a.lastAccessAt),
    )
    return paginate(sorted, opts, (record) => record.address)
  }

  /** Media CIDs, newest first, paginated. */
  listMedia(opts: { cursor?: string; limit?: number } = {}): InventoryPage<MediaInventoryRecord> {
    const sorted = Array.from(this.media.values()).sort((a, b) =>
      a.firstSeenAt === b.firstSeenAt ? a.cid.localeCompare(b.cid) : b.firstSeenAt.localeCompare(a.firstSeenAt),
    )
    return paginate(sorted, opts, (record) => record.cid)
  }

  summary(): InventorySummary {
    let oldest: string | null = null
    let newest: string | null = null
    for (const record of this.databases.values()) {
      if (oldest == null || record.firstSeenAt < oldest) oldest = record.firstSeenAt
      if (newest == null || record.firstSeenAt > newest) newest = record.firstSeenAt
    }
    let pinned = 0
    for (const record of this.media.values()) if (record.pinnedAt != null) pinned++
    return {
      databases: this.databases.size,
      mediaCids: this.media.size,
      pinnedMediaCids: pinned,
      oldestDatabaseSeenAt: oldest,
      newestDatabaseSeenAt: newest,
      pendingWrites: this.dirtyDatabases.size + this.dirtyMedia.size,
    }
  }

  /**
   * Write every dirty record.
   *
   * Concurrent calls share one pass: the interval and an explicit flush on
   * shutdown must not write the same records twice over each other.
   */
  async flush(): Promise<void> {
    if (this.flushing != null) return this.flushing
    if (this.dirtyDatabases.size === 0 && this.dirtyMedia.size === 0) return
    this.flushing = this.flushOnce().finally(() => {
      this.flushing = null
    })
    return this.flushing
  }

  private async flushOnce(): Promise<void> {
    const dbs = Array.from(this.dirtyDatabases)
    const cids = Array.from(this.dirtyMedia)
    this.dirtyDatabases.clear()
    this.dirtyMedia.clear()

    // A dirty key without a record was forgotten: it is deleted.
    const writes: Array<[Key, Uint8Array | null]> = []
    for (const address of dbs) {
      const record = this.databases.get(address)
      writes.push([dbKey(address), record != null ? encodeRecord(record) : null])
    }
    for (const cid of cids) {
      const record = this.media.get(cid)
      writes.push([mediaKey(cid), record != null ? encodeRecord(record) : null])
    }
    if (writes.length === 0) return

    try {
      const batch = (this.datastore as any).batch?.()
      if (batch != null) {
        for (const [key, value] of writes) {
          if (value != null) batch.put(key, value)
          else batch.delete(key)
        }
        await batch.commit()
      } else {
        for (const [key, value] of writes) {
          if (value != null) await this.datastore.put(key, value)
          else await this.datastore.delete(key)
        }
      }
    } catch (error) {
      // Put them back so the next pass retries rather than losing them.
      for (const address of dbs) this.dirtyDatabases.add(address)
      for (const cid of cids) this.dirtyMedia.add(cid)
      throw error
    }
  }

  /** Stop the interval and write what is pending. */
  async stop(): Promise<void> {
    this.stopped = true
    if (this.timer != null) {
      clearInterval(this.timer)
      this.timer = null
    }
    try {
      await this.flush()
    } catch (error) {
      log('inventory final flush failed: %s', error instanceof Error ? error.message : String(error))
    }
  }
}

function encodeRecord(record: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(record))
}

function paginate<T>(
  sorted: T[],
  opts: { cursor?: string; limit?: number },
  idOf: (record: T) => string,
): InventoryPage<T> {
  const limit = Math.min(
    MAX_PAGE_SIZE,
    Math.max(1, Number.isFinite(opts.limit) ? Math.trunc(opts.limit as number) : DEFAULT_PAGE_SIZE),
  )
  let start = 0
  if (opts.cursor != null && opts.cursor !== '') {
    // Resume after the cursor's record. A record removed between pages would
    // otherwise restart the listing; not finding it means starting over, which
    // is the safe direction for a read-only listing.
    const index = sorted.findIndex((record) => idOf(record) === decodeCursor(opts.cursor as string))
    start = index >= 0 ? index + 1 : 0
  }
  const page = sorted.slice(start, start + limit)
  const last = page.at(-1)
  const more = start + page.length < sorted.length
  return {
    records: page,
    total: sorted.length,
    nextCursor: more && last != null ? encodeCursor(idOf(last)) : null,
  }
}

function encodeCursor(id: string): string {
  return Buffer.from(id, 'utf8').toString('base64url')
}

function decodeCursor(cursor: string): string {
  try {
    return Buffer.from(cursor, 'base64url').toString('utf8')
  } catch {
    return ''
  }
}

const ORIGINS = new Set<InventoryOrigin>(['pubsub', 'pinning-sync', 'heads-protocol', 'configured', 'unknown'])

function normalizeDatabaseRecord(value: unknown): DatabaseInventoryRecord | null {
  if (value == null || typeof value !== 'object') return null
  const v = value as Record<string, unknown>
  if (typeof v.address !== 'string' || v.address === '') return null
  if (typeof v.firstSeenAt !== 'string') return null
  return {
    address: v.address,
    firstSeenAt: v.firstSeenAt,
    lastAccessAt: typeof v.lastAccessAt === 'string' ? v.lastAccessAt : v.firstSeenAt,
    origin: ORIGINS.has(v.origin as InventoryOrigin) ? (v.origin as InventoryOrigin) : 'unknown',
    entryCount: typeof v.entryCount === 'number' ? v.entryCount : null,
    mediaCount: typeof v.mediaCount === 'number' && v.mediaCount >= 0 ? v.mediaCount : 0,
  }
}

function normalizeMediaRecord(value: unknown): MediaInventoryRecord | null {
  if (value == null || typeof value !== 'object') return null
  const v = value as Record<string, unknown>
  if (typeof v.cid !== 'string' || v.cid === '') return null
  if (typeof v.firstSeenAt !== 'string') return null
  return {
    cid: v.cid,
    firstSeenAt: v.firstSeenAt,
    pinnedAt: typeof v.pinnedAt === 'string' ? v.pinnedAt : null,
    dbAddress: typeof v.dbAddress === 'string' ? v.dbAddress : null,
    ...(Array.isArray(v.dbAddresses)
      ? { dbAddresses: v.dbAddresses.filter((a): a is string => typeof a === 'string') }
      : {}),
  }
}

function withAddress(list: string[], address: string | null): string[] {
  return address == null || list.includes(address) ? list : [...list, address]
}

/** Exported for tests: the key layout is part of the on-disk format. */
export const inventoryKeys = { DB_PREFIX, MEDIA_PREFIX, dbKey, mediaKey, encodeSegment, decodeSegment }
