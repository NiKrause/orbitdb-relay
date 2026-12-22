import assert from 'node:assert/strict'
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

describe('Storage usage', function () {
  this.timeout(60000)

  let StorageUsageTracker
  let measureDirectory
  let measureDisk
  let storageDirectoriesFor

  before(async () => {
    const mod = await import('../dist/services/storage-usage.js')
    StorageUsageTracker = mod.StorageUsageTracker
    measureDirectory = mod.measureDirectory
    measureDisk = mod.measureDisk
    storageDirectoriesFor = mod.storageDirectoriesFor
  })

  let root
  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'relay-storage-usage-'))
  })
  afterEach(async () => {
    await rm(root, { recursive: true, force: true })
  })

  describe('measuring a directory', () => {
    it('adds up nested files', async () => {
      await mkdir(join(root, 'a', 'b'), { recursive: true })
      await writeFile(join(root, 'top.bin'), Buffer.alloc(100))
      await writeFile(join(root, 'a', 'mid.bin'), Buffer.alloc(250))
      await writeFile(join(root, 'a', 'b', 'deep.bin'), Buffer.alloc(7))

      const usage = await measureDirectory(root)
      assert.equal(usage.error, null)
      assert.equal(usage.bytes, 357)
      assert.equal(usage.files, 3)
      assert.equal(usage.truncated, false)
    })

    it('counts a symlink as the link and never follows it', async () => {
      // A link out of the blockstore would attribute someone else's bytes to
      // us; a link back into it would count the same bytes twice.
      const outside = await mkdtemp(join(tmpdir(), 'relay-storage-outside-'))
      try {
        await writeFile(join(outside, 'big.bin'), Buffer.alloc(100_000))
        await symlink(join(outside, 'big.bin'), join(root, 'link-out'))
        await symlink(root, join(root, 'link-self'))

        const usage = await measureDirectory(root)
        assert.equal(usage.error, null)
        assert.equal(usage.files, 2, 'both links counted, neither followed')
        assert.ok(usage.bytes < 1000, `expected link sizes only, got ${usage.bytes}`)
      } finally {
        await rm(outside, { recursive: true, force: true })
      }
    })

    it('skips an excluded subtree, so a parent walk does not double its children', async () => {
      await mkdir(join(root, 'blocks'), { recursive: true })
      await writeFile(join(root, 'blocks', 'b.bin'), Buffer.alloc(500))
      await writeFile(join(root, 'stray.bin'), Buffer.alloc(11))

      const whole = await measureDirectory(root)
      assert.equal(whole.bytes, 511)

      const outside = await measureDirectory(root, { exclude: [join(root, 'blocks')] })
      assert.equal(outside.bytes, 11, 'only what is not measured separately')
      assert.equal(outside.files, 1)
    })

    it('reports a lower bound rather than failing when the budget is hit', async () => {
      for (let i = 0; i < 12; i++) await writeFile(join(root, `f${i}.bin`), Buffer.alloc(10))
      const usage = await measureDirectory(root, { maxEntries: 5 })
      assert.equal(usage.truncated, true)
      assert.equal(usage.error, null)
      assert.ok(usage.bytes <= 120 && usage.bytes > 0)
    })

    it('records why a missing directory could not be measured', async () => {
      const usage = await measureDirectory(join(root, 'not-there'))
      assert.equal(usage.bytes, null)
      assert.equal(usage.files, null)
      assert.match(usage.error, /ENOENT/)
    })
  })

  describe('disk figures', () => {
    it('reports total, free and available for a real path', async () => {
      const disk = await measureDisk(root)
      assert.ok(disk, 'statfs should answer for a temp dir')
      assert.ok(disk.totalBytes > 0)
      assert.ok(disk.availableBytes >= 0)
      assert.ok(disk.availableBytes <= disk.freeBytes || disk.freeBytes === disk.availableBytes)
      assert.equal(disk.usedBytes, disk.totalBytes - disk.freeBytes)
    })

    it('answers null instead of throwing for a path that is not there', async () => {
      assert.equal(await measureDisk(join(root, 'nope')), null)
    })
  })

  describe('the cache', () => {
    const dirsOf = (base) => ({ root: base, blockstore: join(base, 'blocks') })

    it('serves nothing until the first measurement, then the snapshot', async () => {
      await mkdir(join(root, 'blocks'), { recursive: true })
      await writeFile(join(root, 'blocks', 'b.bin'), Buffer.alloc(64))
      const tracker = new StorageUsageTracker({ directories: dirsOf(root), ttlMs: 60_000 })

      assert.equal(tracker.snapshot(), null, 'no figures before the first walk')
      await tracker.refresh()

      const snap = tracker.snapshot()
      assert.equal(snap.directories.blockstore.bytes, 64)
      assert.equal(snap.directories.other.bytes, 0, 'nothing but the blockstore under the root')
      assert.equal(snap.totalBytes, 64, 'the blockstore is not counted twice through the root')
      assert.equal(snap.stale, false)
      assert.ok(snap.ageMs >= 0)
      assert.ok(snap.durationMs >= 0)
      await tracker.stop()
    })

    it('counts a nested blockstore once, not twice through the root', async () => {
      await mkdir(join(root, 'ipfs', 'blocks'), { recursive: true })
      await mkdir(join(root, 'ipfs', 'data'), { recursive: true })
      await mkdir(join(root, 'orbitdb'), { recursive: true })
      await writeFile(join(root, 'ipfs', 'blocks', 'b.bin'), Buffer.alloc(400))
      await writeFile(join(root, 'ipfs', 'data', 'd.bin'), Buffer.alloc(30))
      await writeFile(join(root, 'orbitdb', 'o.bin'), Buffer.alloc(5))
      await writeFile(join(root, 'unexpected.bin'), Buffer.alloc(2))

      const tracker = new StorageUsageTracker({
        directories: storageDirectoriesFor(root),
        ttlMs: 60_000,
      })
      await tracker.refresh()
      const snap = tracker.snapshot()

      assert.equal(snap.directories.blockstore.bytes, 400)
      assert.equal(snap.directories.datastore.bytes, 30)
      assert.equal(snap.directories.orbitdb.bytes, 5)
      // `ipfs/` itself is walked as part of the root, but its two measured
      // children are excluded, so only the stray file is left.
      assert.equal(snap.directories.other.bytes, 2)
      assert.equal(snap.totalBytes, 437, 'each byte counted exactly once')
      await tracker.stop()
    })

    it('does not walk per request: concurrent refreshes share one walk', async () => {
      await mkdir(join(root, 'blocks'), { recursive: true })
      let walks = 0
      const tracker = new StorageUsageTracker({
        directories: dirsOf(root),
        ttlMs: 60_000,
        countHeliaPins: async () => {
          walks += 1
          return 7
        },
      })

      await Promise.all([tracker.refresh(), tracker.refresh(), tracker.refresh()])
      assert.equal(walks, 1, 'three callers, one measurement')
      assert.equal(tracker.snapshot().pins.heliaPinned, 7)

      // And a stale read does not stack a second one either.
      const reads = [tracker.snapshot(), tracker.snapshot(), tracker.snapshot()]
      assert.equal(reads.filter(Boolean).length, 3)
      assert.equal(walks, 1)
      await tracker.stop()
    })

    it('marks the snapshot stale once the ttl has passed, and still serves it', async () => {
      let t = 0
      const tracker = new StorageUsageTracker({
        directories: dirsOf(root),
        ttlMs: 1000,
        now: () => new Date(1_700_000_000_000 + t),
      })
      await tracker.refresh()
      assert.equal(tracker.snapshot().stale, false)

      t = 5000
      const stale = tracker.snapshot()
      assert.ok(stale, 'a stale snapshot is served, not withheld')
      assert.equal(stale.stale, true)
      assert.equal(stale.ageMs, 5000)
      await tracker.stop()
    })

    it('keeps the directory sizes when the pin count fails', async () => {
      await mkdir(join(root, 'blocks'), { recursive: true })
      await writeFile(join(root, 'blocks', 'b.bin'), Buffer.alloc(32))
      const tracker = new StorageUsageTracker({
        directories: dirsOf(root),
        ttlMs: 60_000,
        countHeliaPins: async () => {
          throw new Error('helia pins unavailable')
        },
      })
      await tracker.refresh()
      const snap = tracker.snapshot()
      assert.equal(snap.directories.blockstore.bytes, 32)
      assert.equal(snap.pins.heliaPinned, null)
      assert.match(snap.pins.heliaError, /helia pins unavailable/)
      await tracker.stop()
    })

    it('survives a re-entrant read from readPinCounts', async () => {
      // The relay's own pinCounts() reads the snapshot, which asks for a
      // refresh when stale. That must not start a second walk.
      await mkdir(join(root, 'blocks'), { recursive: true })
      let measurements = 0
      let tracker
      tracker = new StorageUsageTracker({
        directories: dirsOf(root),
        ttlMs: 1,
        readPinCounts: () => {
          measurements += 1
          // Re-entry, exactly as the relay does it.
          tracker.snapshot()
          return { syncHistory: 3 }
        },
      })
      await tracker.refresh()
      assert.equal(measurements, 1)
      assert.equal(tracker.snapshot().pins.syncHistory, 3)
      await tracker.stop()
    })

    it('stops measuring after stop()', async () => {
      const tracker = new StorageUsageTracker({ directories: dirsOf(root), ttlMs: 1 })
      await tracker.refresh()
      await tracker.stop()
      const before = tracker.snapshot()
      await new Promise((resolve) => setTimeout(resolve, 20))
      assert.equal(tracker.snapshot().measuredAt, before.measuredAt, 'no refresh after stop')
    })
  })

  describe('the Prometheus gauges', () => {
    let metrics
    let setStorageMetricsProvider
    let MetricsServer

    before(async () => {
      metrics = await import('../dist/services/metrics.js')
      setStorageMetricsProvider = metrics.setStorageMetricsProvider
      MetricsServer = metrics.MetricsServer
    })

    afterEach(() => {
      setStorageMetricsProvider(null)
    })

    const render = async () => await new MetricsServer().getMetrics()

    it('exports the storage figures with one label per directory and pin class', async () => {
      setStorageMetricsProvider(() => ({
        directories: {
          blockstore: { bytes: 2048 },
          datastore: { bytes: 512 },
          orbitdb: { bytes: 64 },
          other: { bytes: 0 },
        },
        totalBytes: 2624,
        disk: { totalBytes: 1000, freeBytes: 400, availableBytes: 300 },
        pins: { syncHistory: 2, heliaPinned: 41, heliaError: null },
        inventory: { databases: 7, mediaCids: 9 },
        ageMs: 30_000,
        durationMs: 1500,
      }))

      const text = await render()
      assert.match(text, /relay_storage_bytes\{directory="blockstore"\} 2048/)
      assert.match(text, /relay_storage_bytes\{directory="total"\} 2624/)
      assert.match(text, /relay_disk_bytes\{kind="available"\} 300/)
      assert.match(text, /relay_pins_total\{class="heliaPinned"\} 41/)
      assert.match(text, /relay_storage_inventory_total\{kind="databases"\} 7/)
      assert.match(text, /relay_storage_snapshot_timestamp_seconds \d+/)
      assert.match(text, /relay_storage_measure_duration_seconds 1.5/)
      // A string on the pins object is not a measurement and must not be
      // coerced into one.
      assert.doesNotMatch(text, /class="heliaError"/)
    })

    it('leaves an unmeasurable figure unset rather than reporting it as zero', async () => {
      // "The blockstore is empty" and "we could not read the blockstore" must
      // not look the same on the dashboard that is about to pick a quota.
      setStorageMetricsProvider(() => ({
        directories: { blockstore: { bytes: null }, datastore: { bytes: 128 } },
        totalBytes: null,
        disk: null,
        pins: { heliaPinned: null },
        inventory: null,
      }))

      const text = await render()
      assert.match(text, /relay_storage_bytes\{directory="datastore"\} 128/)
      // Values from an earlier, richer snapshot must be gone, not lingering.
      assert.doesNotMatch(text, /relay_storage_bytes\{directory="blockstore"\}/)
      assert.doesNotMatch(text, /relay_storage_bytes\{directory="total"\}/)
      assert.doesNotMatch(text, /relay_disk_bytes\{/)
      assert.doesNotMatch(text, /relay_pins_total\{/)
    })

    it('reads the cached snapshot, so a scrape never starts a measurement', async () => {
      await mkdir(join(root, 'blocks'), { recursive: true })
      let walks = 0
      const tracker = new StorageUsageTracker({
        directories: { root, blockstore: join(root, 'blocks') },
        ttlMs: 60_000,
        countHeliaPins: async () => {
          walks += 1
          return 3
        },
      })
      await tracker.refresh()
      setStorageMetricsProvider(() => tracker.snapshot())

      await render()
      await render()
      await render()
      assert.equal(walks, 1, 'three scrapes, still one measurement')
      await tracker.stop()
    })

    it('exports the host memory and load, not just the process', async () => {
      const text = await render()
      const total = Number(text.match(/relay_host_memory_bytes\{kind="total"\} (\d+)/)?.[1])
      const available = Number(text.match(/relay_host_memory_bytes\{kind="available"\} (\d+)/)?.[1])
      assert.ok(total > 0, 'total memory reported')
      assert.ok(available > 0 && available <= total, 'available is within total')
      assert.match(text, /relay_host_load_average\{period="1m"\} [\d.]+/)
      assert.match(text, /relay_host_load_average\{period="15m"\} [\d.]+/)
      assert.match(text, /relay_host_cpus [1-9]\d*/)
    })

    it('still exports the sync counters after libp2p clears the registry', async () => {
      // @libp2p/prometheus-metrics calls register.clear() while libp2p starts;
      // before this fix orbitdb_sync_total never reached /metrics after that.
      const { default: client } = await import('prom-client')
      new metrics.MetricsServer().trackSync('documents', 'failure')
      client.register.clear()
      new metrics.MetricsServer().trackSync('documents', 'failure')

      const text = await render()
      // The counter is global to the process: in a full run, the failed syncs
      // of earlier files count too, so it can be 10 or more.
      const failures = Number(text.match(/orbitdb_sync_total\{type="documents",status="failure"\} (\d+)/)?.[1])
      assert.ok(failures >= 2, `the count from before the clear is kept, not restarted (got ${failures})`)
      assert.match(text, /# TYPE orbitdb_sync_duration_seconds histogram/)
      assert.match(text, /# TYPE relay_inbound_rejected_missing_orbitdb_heads_total counter/)
      // The lazily registered gauges come back too.
      assert.match(text, /relay_host_memory_bytes\{kind="total"\}/)
    })

    it('survives a provider that throws', async () => {
      setStorageMetricsProvider(() => {
        throw new Error('snapshot unavailable')
      })
      const text = await render()
      assert.ok(text.length > 0, '/metrics still renders')
      assert.doesNotMatch(text, /relay_storage_bytes\{/)
    })
  })

  describe('the directories it measures', () => {
    it('matches the paths initializeStorage and the replication service create', () => {
      const dirs = storageDirectoriesFor('/data/relay')
      assert.deepEqual(dirs, {
        root: '/data/relay',
        datastore: '/data/relay/ipfs/data',
        blockstore: '/data/relay/ipfs/blocks',
        orbitdb: '/data/relay/orbitdb',
      })
    })
  })
})
