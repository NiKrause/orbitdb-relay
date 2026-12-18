/**
 * Bounds on the databases the relay holds open.
 *
 * A database the relay has entries for is held open: OrbitDB replicates it and
 * the relay is subscribed to its topic. Each one costs memory, open files and
 * a subscription named to every peer that connects. With these settings the
 * relay closes a database nobody connected follows. Closed is not deleted: the
 * blocks, the inventory record and the media pins stay, and the database is
 * opened again when a connected app follows it. That is the state every
 * database is in after a restart.
 *
 * Both are off until set. With neither set nothing is closed and no timer
 * runs.
 */

export type HeldOpenLimits = {
  /**
   * Close a held-open database that nobody connected has followed, and that
   * has not been used, for this long. `0` is off.
   */
  quietMs: number
  /**
   * Hold at most this many databases open. Above it, the least recently used
   * database that may be closed is closed first. A database somebody follows
   * is never closed, so the number can be exceeded. `0` is off.
   */
  max: number
  /** How often the relay looks. Derived from `quietMs` when left out. */
  sweepMs?: number
}

export const HELD_OPEN_QUIET_ENV = 'RELAY_HELD_OPEN_QUIET_MS'
export const HELD_OPEN_MAX_ENV = 'RELAY_HELD_OPEN_MAX'

const MIN_SWEEP_MS = 250
const MAX_SWEEP_MS = 30_000

/**
 * A setting's value: digits only (`600000`), `0` for off. Anything else
 * (`10m`, `1e3`, `0.5`, `1,000`, `-5`) is not taken: it is reported on
 * stderr and the setting stays off, so that a value that was meant to switch
 * the feature on does not leave it off without a word.
 */
function wholeNumberSetting(
  name: string,
  raw: string | undefined,
  warn: (message: string) => void,
): number {
  if (raw === undefined || raw.trim() === '') return 0
  const text = raw.trim()
  if (/^[0-9]+$/.test(text)) {
    const n = Number(text)
    if (Number.isSafeInteger(n)) return n
  }
  warn(`⚠️  ${name}=${JSON.stringify(raw)} is not a whole number of digits; it is ignored and stays off`)
  return 0
}

export function heldOpenLimitsFromEnv(
  env: NodeJS.ProcessEnv = process.env,
  warn: (message: string) => void = (message) => console.warn(message),
): HeldOpenLimits {
  return {
    quietMs: wholeNumberSetting(HELD_OPEN_QUIET_ENV, env[HELD_OPEN_QUIET_ENV], warn),
    max: wholeNumberSetting(HELD_OPEN_MAX_ENV, env[HELD_OPEN_MAX_ENV], warn),
  }
}

/**
 * Check the `heldOpen` option an embedder passes: each given field a whole
 * number, `0` or more (`sweepMs` above `0`). Throws a `TypeError` naming the
 * field otherwise, rather than reading a typo as "off".
 */
export function checkHeldOpenOption(option: Partial<HeldOpenLimits>): Partial<HeldOpenLimits> {
  for (const key of ['quietMs', 'max', 'sweepMs'] as const) {
    const value = option[key]
    if (value === undefined) continue
    const least = key === 'sweepMs' ? 1 : 0
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < least) {
      throw new TypeError(
        `heldOpen.${key} must be a whole number of ${least} or more, not ${JSON.stringify(value)}`,
      )
    }
  }
  return option
}

/** Whether anything is switched on. */
export function heldOpenLimitsEnabled(limits: HeldOpenLimits | null | undefined): boolean {
  return limits != null && (limits.quietMs > 0 || limits.max > 0)
}

/**
 * How often to look: a quarter of the quiet time, so a database is closed at
 * most a quarter late, between 250 ms and 30 s. With only a cap set, 30 s; a
 * database that takes the relay over the cap is looked at right away.
 */
export function heldOpenSweepMs(limits: HeldOpenLimits): number {
  if (limits.sweepMs != null && limits.sweepMs > 0) return limits.sweepMs
  if (limits.quietMs <= 0) return MAX_SWEEP_MS
  return Math.min(MAX_SWEEP_MS, Math.max(MIN_SWEEP_MS, Math.floor(limits.quietMs / 4)))
}
