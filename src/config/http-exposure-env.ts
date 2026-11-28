/**
 * Which HTTP helper routes this relay serves, and on which interface.
 *
 * The HTTP API has no authentication. A route that answers everybody must not
 * say more than a caller could already know, so:
 *
 * - The full listing (`GET /pinning/databases` without a non-empty `address`
 *   or `dbAddress`) names every database the relay holds for other people. It
 *   is off unless `RELAY_PINNING_LIST_ALL` turns it on (tests, a private
 *   relay). A lookup of one address the caller already has stays available.
 * - `POST /pinning/sync`, `POST /pinning/has-entry` and `GET /ipfs/…` are on by
 *   default because apps use them, and each can be turned off:
 *   `RELAY_PINNING_SYNC`, `RELAY_PINNING_HAS_ENTRY`, `RELAY_IPFS_GATEWAY`.
 * - The plain HTTP server listens on loopback unless `METRICS_HOST` names
 *   another address, so a reverse proxy decides what reaches it.
 */

const OFF = new Set(['0', 'false', 'off', 'no'])
const ON = new Set(['1', 'true', 'on', 'yes'])

/** @returns the switch's value, or `fallback` when it is unset or unreadable */
export function envSwitch(name: string, fallback: boolean): boolean {
  const raw = process.env[name]?.trim().toLowerCase()
  if (raw == null || raw === '') return fallback
  if (ON.has(raw)) return true
  if (OFF.has(raw)) return false
  return fallback
}

export type HttpRouteSwitches = {
  /** `GET /pinning/databases` without an address filter. Default off. */
  fullDatabaseListing: boolean
  /** `POST /pinning/sync`. Default on. */
  sync: boolean
  /** `POST /pinning/has-entry`. Default on. */
  hasEntry: boolean
  /** `GET /ipfs/…`. Default on. */
  ipfsGateway: boolean
}

/** The route switches as the environment sets them. */
export function httpRouteSwitchesFromEnv(): HttpRouteSwitches {
  return {
    fullDatabaseListing: envSwitch('RELAY_PINNING_LIST_ALL', false),
    sync: envSwitch('RELAY_PINNING_SYNC', true),
    hasEntry: envSwitch('RELAY_PINNING_HAS_ENTRY', true),
    ipfsGateway: envSwitch('RELAY_IPFS_GATEWAY', true),
  }
}

/** Loopback unless `METRICS_HOST` says otherwise (for example `0.0.0.0` in a container). */
export const DEFAULT_HTTP_HOST = '127.0.0.1'

export function httpListenHostFromEnv(): string {
  return process.env.METRICS_HOST?.trim() || DEFAULT_HTTP_HOST
}
