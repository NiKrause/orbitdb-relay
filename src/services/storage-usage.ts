import { lstat, opendir, statfs } from 'node:fs/promises'
import { join } from 'node:path'

import { logger } from '@libp2p/logger'

const log = logger('le-space:relay:storage-usage')

/**
 * How much disk the relay is actually using, measured on an interval.
 *
 * S2 answers *what* the relay holds; this answers *how big it is*, which is
 * the other half of the figures S4 needs before any quota can be chosen.
 *
 * Everything here is cached on purpose. A directory walk over a LevelDB
 * blockstore is thousands of `lstat` calls, and `pins.ls()` iterates every pin
 * in Helia. Doing either per request would make `/pinning/stats` the most
 * expensive route on the relay and give an operator a way to load it by
 * polling. So a refresh runs on a timer, {@link StorageUsageTracker.snapshot}
 * is a synchronous read of the last result, and the snapshot carries
 * `measuredAt` and `durationMs` so the reader can see both how old it is and
 * what taking it cost. That cost is itself one of the numbers S4 reports: a
 * 2 GB Aleph VM is the machine this has to be affordable on.
 *
 * This deliberately does not delete, unpin or enforce anything (same rule as
 * the inventory). It measures.
 */

/** One directory's measured size, or why it could not be measured. */
export type DirectoryUsage = {
  path: string
  bytes: number | null
  files: number | null
  /** True when the walk hit its entry budget, so `bytes` is a lower bound. */
  truncated: boolean
  error: string | null
}

export type DiskUsage = {
  path: string
  totalBytes: number
  freeBytes: number
  /** Free to an unprivileged writer, which is what actually runs out. */
  availableBytes: number
  usedBytes: number
}

/** Pin counts, kept apart by where the number comes from. */
export type PinClassCounts = {
  /** Databases this process has synced (`pinnedDatabasesByAddress`). */
  syncHistory: number | null
  /** Databases held open right now. */
  heldOpen: number | null
  /** Database records in the persistent inventory. */
  inventoryDatabases: number | null
  /** Media CIDs in the persistent inventory. */
  inventoryMedia: number | null
  /** Of those, the ones the inventory has seen pinned. */
  inventoryMediaPinned: number | null
  /** Pins Helia itself reports, the only number that is on disk. */
  heliaPinned: number | null
  /** Why `heliaPinned` is null, when it is. */
  heliaError: string | null
}

export type StorageUsageSnapshot = {
  measuredAt: string
  /** What the measurement itself cost, in ms. */
  durationMs: number
  directories: {
    datastore: DirectoryUsage | null
    blockstore: DirectoryUsage | null
    orbitdb: DirectoryUsage | null
    /** Everything else under the storage root, with the three above excluded. */
    other: DirectoryUsage | null
  }
  /** Sum of the measured directories, or null when none could be measured. */
  totalBytes: number | null
  disk: DiskUsage | null
  pins: PinClassCounts
}

export type StorageUsageDirectories = {
  root?: string | null
  datastore?: string | null
  blockstore?: string | null
  orbitdb?: string | null
}

export type StorageUsageTrackerInit = {
  directories: StorageUsageDirectories
  /** How long a snapshot stays fresh. Default 5 minutes. */
  ttlMs?: number
  /** Upper bound on directory entries per walk, so a pathological tree cannot hold the loop. */
  maxEntriesPerDirectory?: number
  /** Counts that come from the relay's own in-memory state. Cheap, read on every refresh. */
  readPinCounts?: () => Partial<PinClassCounts>
  /** Iterates Helia's pins. Expensive, which is why it lives behind this cache. */
  countHeliaPins?: () => Promise<number>
  /** Injected in tests. */
  now?: () => Date
}

const DEFAULT_TTL_MS = 300_000
const DEFAULT_MAX_ENTRIES = 250_000

function envNumber(name: string): number | null {
  const raw = process.env[name]?.trim()
  if (!raw) return null
  const value = Number(raw)
  return Number.isFinite(value) && value >= 0 ? value : null
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

/**
 * Add up the file sizes under `path`.
 *
 * Symlinks are counted as the link, never followed: a link out of the
 * blockstore would attribute someone else's bytes to us, and a link back into
 * it would count the same bytes twice. `exclude` skips subtrees measured
 * separately, so the caller can walk a parent without paying for its children
 * twice. The entry budget is shared across the
 * whole walk, not per directory, and a budget hit sets `truncated` rather than
 * throwing, because a lower bound is still a usable figure.
 */
export async function measureDirectory(
  path: string,
  opts: { maxEntries?: number; exclude?: string[] } = {},
): Promise<DirectoryUsage> {
  const maxEntries = opts.maxEntries ?? DEFAULT_MAX_ENTRIES
  const exclude = new Set(opts.exclude ?? [])
  let bytes = 0
  let files = 0
  let seen = 0
  let truncated = false

  const walk = async (dir: string): Promise<void> => {
    if (truncated) return
    let handle
    try {
      handle = await opendir(dir)
    } catch (error) {
      // A subdirectory that vanished mid-walk (LevelDB compaction does this)
      // is not a failed measurement, just a smaller one.
      if ((error as { code?: string })?.code === 'ENOENT' && dir !== path) return
      throw error
    }
    for await (const entry of handle) {
      if (++seen > maxEntries) {
        truncated = true
        return
      }
      const full = join(dir, entry.name)
      if (entry.isDirectory()) {
        // Excluded subtrees are measured on their own; walking them here too
        // would double both the figure and the cost.
        if (exclude.has(full)) continue
        await walk(full)
        if (truncated) return
        continue
      }
      try {
        const stats = await lstat(full)
        if (stats.isSymbolicLink() || stats.isFile()) {
          bytes += stats.size
          files += 1
        }
      } catch (error) {
        if ((error as { code?: string })?.code !== 'ENOENT') {
          log('lstat failed for %s: %s', full, errorMessage(error))
        }
      }
    }
  }

  try {
    await walk(path)
    return { path, bytes, files, truncated, error: null }
  } catch (error) {
    return { path, bytes: null, files: null, truncated: false, error: errorMessage(error) }
  }
}

/** Free and total bytes on the filesystem holding `path`. */
export async function measureDisk(path: string): Promise<DiskUsage | null> {
  try {
    const fs = await statfs(path)
    const blockSize = Number(fs.bsize)
    const totalBytes = Number(fs.blocks) * blockSize
    const freeBytes = Number(fs.bfree) * blockSize
    const availableBytes = Number(fs.bavail) * blockSize
    return { path, totalBytes, freeBytes, availableBytes, usedBytes: totalBytes - freeBytes }
  } catch (error) {
    log('statfs failed for %s: %s', path, errorMessage(error))
    return null
  }
}

const EMPTY_PIN_COUNTS: PinClassCounts = {
  syncHistory: null,
  heldOpen: null,
  inventoryDatabases: null,
  inventoryMedia: null,
  inventoryMediaPinned: null,
  heliaPinned: null,
  heliaError: null,
}

export class StorageUsageTracker {
  private readonly init: StorageUsageTrackerInit
  private readonly ttlMs: number
  private readonly maxEntries: number
  private readonly now: () => Date
  private last: StorageUsageSnapshot | null = null
  private inFlight: Promise<StorageUsageSnapshot> | null = null
  private timer: ReturnType<typeof setInterval> | null = null
  private stopped = false

  constructor(init: StorageUsageTrackerInit) {
    this.init = init
    this.ttlMs = init.ttlMs ?? envNumber('RELAY_STORAGE_USAGE_TTL_MS') ?? DEFAULT_TTL_MS
    this.maxEntries =
      init.maxEntriesPerDirectory ?? envNumber('RELAY_STORAGE_USAGE_MAX_ENTRIES') ?? DEFAULT_MAX_ENTRIES
    this.now = init.now ?? (() => new Date())
  }

  /** Measure once now, then keep the snapshot fresh in the background. */
  start(): void {
    if (this.stopped || this.timer != null) return
    void this.refresh().catch((error) => log('first measurement failed: %s', errorMessage(error)))
    if (this.ttlMs <= 0) return
    this.timer = setInterval(() => {
      void this.refresh().catch((error) => log('refresh failed: %s', errorMessage(error)))
    }, this.ttlMs)
    this.timer.unref?.()
  }

  async stop(): Promise<void> {
    this.stopped = true
    if (this.timer != null) {
      clearInterval(this.timer)
      this.timer = null
    }
    // Let a walk already in progress finish rather than leaving it to run
    // against a closed datastore.
    try {
      await this.inFlight
    } catch {
      /* already logged */
    }
  }

  /** Age of the cached snapshot in ms, or null when there is none yet. */
  ageMs(): number | null {
    if (this.last == null) return null
    return this.now().getTime() - new Date(this.last.measuredAt).getTime()
  }

  /**
   * The cached snapshot, with its age and whether it is stale.
   *
   * Synchronous and O(1). A stale snapshot is still returned — the reader is
   * told `stale: true` rather than made to wait — and a refresh is kicked off
   * for the next caller.
   */
  snapshot(): (StorageUsageSnapshot & { ageMs: number; stale: boolean }) | null {
    const last = this.last
    const age = this.ageMs()
    const stale = age == null || (this.ttlMs > 0 && age > this.ttlMs)
    if (stale && !this.stopped) {
      void this.refresh().catch((error) => log('on-demand refresh failed: %s', errorMessage(error)))
    }
    if (last == null || age == null) return null
    return { ...last, ageMs: age, stale }
  }

  /**
   * Measure now. Concurrent callers share one walk.
   *
   * The work starts on a microtask so `inFlight` is set before `measure()`
   * runs: `readPinCounts` calls back into the relay, which reads
   * {@link StorageUsageTracker.snapshot}, which asks for a refresh when the
   * cache is stale. Starting the walk synchronously would let that reentry
   * begin a second one.
   */
  async refresh(): Promise<StorageUsageSnapshot> {
    if (this.inFlight != null) return this.inFlight
    this.inFlight = Promise.resolve()
      .then(() => this.measure())
      .finally(() => {
        this.inFlight = null
      })
    return this.inFlight
  }

  private async measure(): Promise<StorageUsageSnapshot> {
    const startedAt = this.now().getTime()
    const dirs = this.init.directories

    // The root is walked with the three known subtrees excluded rather than
    // measured whole: it contains them, so measuring it whole would double
    // every lstat call for a figure that overlaps the others. What is left is
    // reported as `other`, which is how anything unexpected under the storage
    // directory stays visible.
    const nested = [dirs.datastore, dirs.blockstore, dirs.orbitdb].filter(
      (entry): entry is string => typeof entry === 'string' && entry !== '',
    )
    const [datastore, blockstore, orbitdb, other] = await Promise.all([
      dirs.datastore ? measureDirectory(dirs.datastore, { maxEntries: this.maxEntries }) : null,
      dirs.blockstore ? measureDirectory(dirs.blockstore, { maxEntries: this.maxEntries }) : null,
      dirs.orbitdb ? measureDirectory(dirs.orbitdb, { maxEntries: this.maxEntries }) : null,
      dirs.root ? measureDirectory(dirs.root, { maxEntries: this.maxEntries, exclude: nested }) : null,
    ])

    const measured = [datastore, blockstore, orbitdb, other].filter(
      (entry): entry is DirectoryUsage => entry != null && entry.bytes != null,
    )
    const totalBytes = measured.length > 0 ? measured.reduce((sum, entry) => sum + (entry.bytes ?? 0), 0) : null

    const diskPath = dirs.root ?? dirs.blockstore ?? dirs.datastore ?? dirs.orbitdb ?? null
    const disk = diskPath ? await measureDisk(diskPath) : null

    const pins: PinClassCounts = { ...EMPTY_PIN_COUNTS, ...(this.init.readPinCounts?.() ?? {}) }
    if (this.init.countHeliaPins) {
      try {
        pins.heliaPinned = await this.init.countHeliaPins()
        pins.heliaError = null
      } catch (error) {
        // A pin iteration that fails must not cost us the directory sizes.
        pins.heliaPinned = null
        pins.heliaError = errorMessage(error)
      }
    }

    const snapshot: StorageUsageSnapshot = {
      measuredAt: new Date(startedAt).toISOString(),
      durationMs: this.now().getTime() - startedAt,
      directories: { datastore, blockstore, orbitdb, other },
      totalBytes,
      disk,
      pins,
    }
    this.last = snapshot
    log(
      'measured %s bytes in %s ms (disk free %s)',
      totalBytes ?? 'unknown',
      snapshot.durationMs,
      disk?.availableBytes ?? 'unknown',
    )
    return snapshot
  }
}

/** The directories {@link initializeStorage} and the replication service create. */
export function storageDirectoriesFor(storageDir: string): StorageUsageDirectories {
  return {
    root: storageDir,
    datastore: join(storageDir, 'ipfs', 'data'),
    blockstore: join(storageDir, 'ipfs', 'blocks'),
    orbitdb: join(storageDir, 'orbitdb'),
  }
}
