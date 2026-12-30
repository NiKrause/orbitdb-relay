import { logger } from '@libp2p/logger'
import client from 'prom-client'

import type { StorageAdmissionLimits } from '../config/storage-admission-env.js'
import { measureDisk, type DiskUsage } from './storage-usage.js'

const log = logger('le-space:relay:storage-admission')

/** What the relay refused while the disk was full. */
export type RefusedKind = 'database' | 'entry' | 'media' | 'block'

export type StorageAdmissionState = {
  /** True while the relay accepts nothing new. */
  frozen: boolean
  /** Null when the limit is off. */
  highWaterPercent: number | null
  resumeBelowPercent: number | null
  minFreeBytes: number | null
  /** Used share of the disk at the last measurement, as `df` counts it. */
  usedPercent: number | null
  availableBytes: number | null
  measuredAt: string | null
  /** Since when the relay is frozen, or null. */
  frozenSince: string | null
  refused: Record<RefusedKind, number>
}

export type StorageAdmissionInit = {
  /** A path on the filesystem that holds the relay's data. */
  path: string
  limits: StorageAdmissionLimits
  /** Injected in tests. */
  measure?: (path: string) => Promise<DiskUsage | null>
  now?: () => Date
}

/**
 * Error thrown by the gated blockstore when it refuses a new block. Callers
 * deep inside OrbitDB and Helia see an ordinary failed write.
 */
export class StorageFullError extends Error {
  readonly code = 'ERR_STORAGE_FULL'
  constructor() {
    super('The relay storage is full; no new blocks are accepted')
    this.name = 'StorageFullError'
  }
}

/** Used share of a disk as `df` shows it: root-reserved blocks do not count as available. */
export function usedPercentOf(disk: DiskUsage): number | null {
  const denominator = disk.usedBytes + disk.availableBytes
  if (!(denominator > 0)) return null
  return (disk.usedBytes / denominator) * 100
}

/**
 * The global high-water mark of S5.
 *
 * Measures the data disk with `statfs` on an interval (never per request) and
 * keeps one flag: frozen or not. Everything that brings new data in asks
 * {@link StorageAdmission.isFrozen}; nothing is measured on that path.
 *
 * Freezes when usage reaches `highWaterPercent` or available bytes drop below
 * `minFreeBytes`, and thaws only once usage is `resumeMarginPercent` points
 * lower and the free-bytes floor holds again. A failed measurement keeps the
 * previous state: the relay is not frozen because `statfs` hiccuped, and not
 * thawed either.
 */
export class StorageAdmission {
  private readonly path: string
  private readonly limits: StorageAdmissionLimits
  private readonly measure: (path: string) => Promise<DiskUsage | null>
  private readonly now: () => Date
  private timer: ReturnType<typeof setInterval> | null = null
  private inFlight: Promise<void> | null = null
  private frozen = false
  private frozenSince: string | null = null
  private last: { usedPercent: number | null; availableBytes: number; at: string } | null = null
  private readonly refused: Record<RefusedKind, number> = {
    database: 0,
    entry: 0,
    media: 0,
    block: 0,
  }
  private readonly lastRefusalLog = new Map<RefusedKind, number>()

  constructor(init: StorageAdmissionInit) {
    this.path = init.path
    this.limits = init.limits
    this.measure = init.measure ?? measureDisk
    this.now = init.now ?? (() => new Date())
  }

  /** Whether the limit is switched on at all. */
  get enabled(): boolean {
    return this.limits.highWaterPercent > 0 || this.limits.minFreeBytes > 0
  }

  async start(): Promise<void> {
    if (!this.enabled || this.timer != null) return
    await this.refresh()
    this.timer = setInterval(() => {
      void this.refresh()
    }, this.limits.intervalMs)
    this.timer.unref?.()
  }

  stop(): void {
    if (this.timer != null) clearInterval(this.timer)
    this.timer = null
  }

  /** Measure now. Concurrent calls share one measurement. */
  refresh(): Promise<void> {
    if (!this.enabled) return Promise.resolve()
    this.inFlight ??= this.measureOnce().finally(() => {
      this.inFlight = null
    })
    return this.inFlight
  }

  private async measureOnce(): Promise<void> {
    let disk: DiskUsage | null = null
    try {
      disk = await this.measure(this.path)
    } catch {
      disk = null
    }
    if (disk == null) return
    const usedPercent = usedPercentOf(disk)
    const at = this.now().toISOString()
    this.last = { usedPercent, availableBytes: disk.availableBytes, at }

    const { highWaterPercent, resumeMarginPercent, minFreeBytes } = this.limits
    const overPercent = highWaterPercent > 0 && usedPercent != null && usedPercent >= highWaterPercent
    const belowFloor = minFreeBytes > 0 && disk.availableBytes < minFreeBytes
    const clearPercent =
      highWaterPercent <= 0 || usedPercent == null || usedPercent < highWaterPercent - resumeMarginPercent
    const clearFloor = minFreeBytes <= 0 || disk.availableBytes >= minFreeBytes

    if (!this.frozen && (overPercent || belowFloor)) {
      this.frozen = true
      this.frozenSince = at
      console.warn(
        `⚠️  Storage high-water mark reached (${formatPercent(usedPercent)} used, ${disk.availableBytes} bytes available): ` +
          'the relay accepts no new databases, entries or media until space is back',
      )
    } else if (this.frozen && clearPercent && clearFloor) {
      this.frozen = false
      this.frozenSince = null
      console.warn(
        `Storage below the high-water mark again (${formatPercent(usedPercent)} used): the relay accepts new data again`,
      )
    }
    log('disk %s used, %d bytes available, frozen=%s', formatPercent(usedPercent), disk.availableBytes, this.frozen)
  }

  isFrozen(): boolean {
    return this.frozen
  }

  /**
   * Count a refusal. Logged at most once a minute per kind, so a peer pushing
   * heads at a frozen relay does not fill its log.
   */
  noteRefused(kind: RefusedKind, detail?: string): void {
    this.refused[kind]++
    incStorageRefused(kind)
    const nowMs = this.now().getTime()
    const lastAt = this.lastRefusalLog.get(kind) ?? 0
    if (nowMs - lastAt >= 60_000) {
      this.lastRefusalLog.set(kind, nowMs)
      console.warn(
        `Storage full: refused a new ${kind}${detail ? ` (${detail})` : ''}; ${this.refused[kind]} refused so far`,
      )
    }
  }

  state(): StorageAdmissionState {
    const { highWaterPercent, resumeMarginPercent, minFreeBytes } = this.limits
    return {
      frozen: this.frozen,
      highWaterPercent: highWaterPercent > 0 ? highWaterPercent : null,
      resumeBelowPercent: highWaterPercent > 0 ? highWaterPercent - resumeMarginPercent : null,
      minFreeBytes: minFreeBytes > 0 ? minFreeBytes : null,
      usedPercent: this.last?.usedPercent != null ? Math.round(this.last.usedPercent * 100) / 100 : null,
      availableBytes: this.last?.availableBytes ?? null,
      measuredAt: this.last?.at ?? null,
      frozenSince: this.frozenSince,
      refused: { ...this.refused },
    }
  }
}

function formatPercent(value: number | null): string {
  return value == null ? 'unknown %' : `${value.toFixed(1)} %`
}

/**
 * A blockstore that refuses blocks it does not hold yet while `isFrozen()` is
 * true. Everything else, including writing a block that is already there
 * (OrbitDB writes a manifest back when it opens a database), passes through.
 *
 * This is the backstop under the explicit refusals in the database service:
 * whatever path a new block takes (an access-controller database OrbitDB opened
 * by itself, the gateway's network fallback, a DAG walk), it does not reach the
 * disk while the relay is frozen.
 */
export function gateBlockstore<T extends object>(
  blockstore: T,
  isFrozen: () => boolean,
  onRefused?: () => void,
): T {
  const target = blockstore as any
  const gatedPut = async (cid: any, block: any, options?: any) => {
    if (isFrozen() && !(await target.has(cid, options))) {
      onRefused?.()
      throw new StorageFullError()
    }
    return target.put(cid, block, options)
  }
  const gatedPutMany = async function* (source: any, options?: any) {
    if (!isFrozen()) {
      yield* target.putMany(source, options)
      return
    }
    for await (const { cid, block } of source) {
      yield await gatedPut(cid, block, options)
    }
  }
  return new Proxy(target, {
    get(obj, prop) {
      if (prop === 'put') return gatedPut
      if (prop === 'putMany') return gatedPutMany
      const value = Reflect.get(obj, prop, obj)
      return typeof value === 'function' ? value.bind(obj) : value
    },
  }) as T
}

const STORAGE_FROZEN = 'relay_storage_admission_frozen'
const STORAGE_REFUSED = 'relay_storage_admission_refused_total'

let admissionProvider: (() => StorageAdmissionState | null) | null = null

/**
 * Point `relay_storage_admission_frozen` at the relay's admission state.
 * Registered lazily, as the other relay gauges are: `@libp2p/prometheus-metrics`
 * clears the registry while libp2p starts.
 */
export function setStorageAdmissionProvider(provider: (() => StorageAdmissionState | null) | null): void {
  admissionProvider = provider
  if (provider == null || client.register.getSingleMetric(STORAGE_FROZEN) != null) return
  new client.Gauge({
    name: STORAGE_FROZEN,
    help: '1 while the storage high-water mark is reached and the relay accepts no new data',
    collect() {
      this.reset()
      const state = admissionProvider?.()
      if (state != null) this.set(state.frozen ? 1 : 0)
    },
  })
}

function incStorageRefused(kind: RefusedKind): void {
  const existing = client.register.getSingleMetric(STORAGE_REFUSED) as client.Counter<string> | undefined
  const counter =
    existing ??
    new client.Counter({
      name: STORAGE_REFUSED,
      help: 'New data the relay refused because the storage high-water mark was reached',
      labelNames: ['kind'],
    })
  counter.labels(kind).inc()
}
