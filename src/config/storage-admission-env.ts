/**
 * The relay's global storage limit (S5, the high-water mark only).
 *
 * When the disk holding the relay's data is this full, the relay accepts
 * nothing new until space is back: no new database, no new entry in a
 * database it already holds, no new media pin. It keeps serving what it has.
 *
 * On by default at 90 %. Limits per database or per identity are not part of
 * this setting.
 */

export type StorageAdmissionLimits = {
  /**
   * Stop accepting new data when this share of the disk is used, as `df`
   * counts it: used / (used + available to the relay). `0` is off.
   */
  highWaterPercent: number
  /**
   * Accept data again once usage is this many percentage points below
   * `highWaterPercent`, so the relay does not flip on every block.
   */
  resumeMarginPercent: number
  /** Stop as well when fewer bytes than this are available. `0` is off. */
  minFreeBytes: number
  /** How often the disk is measured (`statfs`, no directory walk). */
  intervalMs: number
}

export const STORAGE_HIGH_WATER_ENV = 'RELAY_STORAGE_HIGH_WATER_PERCENT'
export const STORAGE_MIN_FREE_ENV = 'RELAY_STORAGE_MIN_FREE_BYTES'
export const STORAGE_ADMISSION_INTERVAL_ENV = 'RELAY_STORAGE_ADMISSION_INTERVAL_MS'

export const DEFAULT_HIGH_WATER_PERCENT = 90
export const DEFAULT_RESUME_MARGIN_PERCENT = 2
export const DEFAULT_ADMISSION_INTERVAL_MS = 30_000
const MIN_INTERVAL_MS = 1_000

function numberSetting(
  name: string,
  raw: string | undefined,
  fallback: number,
  valid: (n: number) => boolean,
  warn: (message: string) => void,
): number {
  if (raw === undefined || raw.trim() === '') return fallback
  const text = raw.trim()
  if (/^[0-9]+(\.[0-9]+)?$/.test(text)) {
    const n = Number(text)
    if (Number.isFinite(n) && valid(n)) return n
  }
  warn(`⚠️  ${name}=${JSON.stringify(raw)} is not a valid value; using ${fallback}`)
  return fallback
}

export function storageAdmissionLimitsFromEnv(
  env: NodeJS.ProcessEnv = process.env,
  warn: (message: string) => void = (message) => console.warn(message),
): StorageAdmissionLimits {
  const highWaterPercent = numberSetting(
    STORAGE_HIGH_WATER_ENV,
    env[STORAGE_HIGH_WATER_ENV],
    DEFAULT_HIGH_WATER_PERCENT,
    (n) => n >= 0 && n <= 100,
    warn,
  )
  const minFreeBytes = Math.trunc(
    numberSetting(STORAGE_MIN_FREE_ENV, env[STORAGE_MIN_FREE_ENV], 0, (n) => n >= 0, warn),
  )
  const intervalMs = Math.max(
    MIN_INTERVAL_MS,
    Math.trunc(
      numberSetting(
        STORAGE_ADMISSION_INTERVAL_ENV,
        env[STORAGE_ADMISSION_INTERVAL_ENV],
        DEFAULT_ADMISSION_INTERVAL_MS,
        (n) => n > 0,
        warn,
      ),
    ),
  )
  return {
    highWaterPercent,
    resumeMarginPercent: DEFAULT_RESUME_MARGIN_PERCENT,
    minFreeBytes,
    intervalMs,
  }
}
