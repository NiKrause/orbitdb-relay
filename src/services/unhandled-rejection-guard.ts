/**
 * A promise rejection nobody handled is reported, not fatal.
 *
 * Node ends the process on an unhandled rejection (`--unhandled-rejections=throw`,
 * the default since Node 15). The relay runs a large dependency tree over
 * input from peers it does not know, and one promise left without a handler
 * anywhere in that tree, rejected by something a peer sent, would stop the relay
 * for everybody; under a restart policy, for as long as that peer stays
 * connected. So `startRelay` listens for `'unhandledRejection'`, counts it in
 * `relay_unhandled_rejections_total` and logs it under flood control.
 *
 * This is narrower than a `process.on('uncaughtException')` net, which the relay
 * still does not have (see `websocket-error-guard.ts`). A synchronous throw
 * that reaches the top of the stack has interrupted whatever was running; a
 * rejected promise has interrupted nothing that was waiting for it, because
 * nothing was. The price is the same in kind, though: a real bug that shows up
 * as an unhandled rejection no longer restarts the process. That is why every
 * one is counted and the first of each minute is logged with its stack — alert
 * on the counter. `RELAY_UNHANDLED_REJECTIONS=exit` (or
 * `unhandledRejections: 'exit'`) keeps Node's default.
 */
import { incUnhandledRejection } from './metrics.js'

export type UnhandledRejectionMode = 'log' | 'exit'

export const UNHANDLED_REJECTIONS_ENV = 'RELAY_UNHANDLED_REJECTIONS'

/** `log` unless the variable says `exit` (also `throw`, `off`, `false`, `0`). */
export function unhandledRejectionModeFromEnv(env: NodeJS.ProcessEnv = process.env): UnhandledRejectionMode {
  const raw = String(env[UNHANDLED_REJECTIONS_ENV] ?? '').trim().toLowerCase()
  return ['exit', 'throw', 'off', 'false', '0'].includes(raw) ? 'exit' : 'log'
}

export type UnhandledRejectionReporterInit = {
  /** Where a log line goes. Default `console.error`. */
  write?: (line: string) => void
  now?: () => number
  /** At most one line per this many milliseconds. Default 60 s. */
  intervalMs?: number
  /** Counts every rejection, logged or not. Default the Prometheus counter. */
  count?: () => void
}

/**
 * Every rejection is counted; the first is logged at once with its stack, and
 * after that at most one per interval, with the number it stands for.
 */
export function createUnhandledRejectionReporter(
  init: UnhandledRejectionReporterInit = {},
): (reason: unknown) => void {
  const write =
    init.write ??
    ((line: string) => {
      // eslint-disable-next-line no-console
      console.error(line)
    })
  const now = init.now ?? Date.now
  const intervalMs = init.intervalMs ?? 60_000
  const count = init.count ?? incUnhandledRejection

  let suppressed = 0
  let windowStartedAt = 0
  let lastWriteAt: number | null = null

  return (reason) => {
    try {
      count()
    } catch {
      // observability must never take the relay down
    }
    try {
      const at = now()
      if (lastWriteAt != null && at - lastWriteAt < intervalMs) {
        suppressed++
        return
      }
      const more =
        suppressed > 0 ? ` (+${suppressed} more in the last ${Math.max(1, Math.round((at - windowStartedAt) / 1000))}s)` : ''
      suppressed = 0
      windowStartedAt = at
      lastWriteAt = at
      const detail = reason instanceof Error ? (reason.stack ?? reason.message) : String(reason)
      write(`⚠️  Unhandled promise rejection, relay keeps running${more}: ${detail.slice(0, 4000)}`)
    } catch {
      // a reason that cannot be printed must not become the next error
    }
  }
}

/**
 * Listen for `'unhandledRejection'` on this process.
 *
 * @returns removes the listener again (`startRelay` does on `stop()`)
 */
export function guardUnhandledRejections(
  report: (reason: unknown) => void = createUnhandledRejectionReporter(),
  target: Pick<NodeJS.Process, 'on' | 'off'> = process,
): () => void {
  const listener = (reason: unknown) => report(reason)
  target.on('unhandledRejection', listener)
  return () => {
    target.off('unhandledRejection', listener)
  }
}
