/**
 * A WebSocket protocol error must end one connection, not the relay.
 *
 * `ws` refuses a frame it cannot parse — one a client sent unmasked, an invalid
 * opcode, a reserved bit — and reports it by emitting `'error'` on the
 * `WebSocket`, which is a Node `EventEmitter`. `@libp2p/websockets` never
 * listens for that event: its listener hands the socket to `webSocketToMaConn`,
 * which subscribes to `close` and `message` through the DOM-style API only. So
 * Node rethrows the error and the process exits:
 *
 *     RangeError: Invalid WebSocket frame: MASK must be set
 *         at Receiver.getInfo (ws/lib/receiver.js:328:28)
 *       Emitted 'error' event on WebSocket instance   code: 'WS_ERR_EXPECTED_MASK'
 *
 * That is two bytes from anybody who can reach the WebSocket port, before any
 * authentication, and it takes the relay down for every other user — the live
 * public relay died that way three times.
 *
 * By the time `ws` emits, it has already begun closing the offending
 * connection itself (`receiverOnError` → `websocket.close(1002)`); the only
 * thing missing is a listener. So this attaches one to every socket the
 * listeners' `WebSocketServer` hands out, reports it under flood control, and
 * terminates whatever an error left open.
 *
 * Deliberately **not** a `process.on('uncaughtException')` net. That would also
 * swallow genuine bugs anywhere else in the relay — a failed invariant in the
 * sync path, a datastore write that threw — and leave the process running in a
 * state nobody checked, with the fault invisible. This handler sits at the
 * layer the error belongs to; everything else still crashes loudly and the
 * service manager restarts it. What the catch-all would have covered is instead
 * made visible: `guardWebSocketProtocolErrors` reports how many listeners it
 * guarded, and the relay warns at startup when a WebSocket listener exists that
 * it could not reach.
 */
import type { IncomingMessage } from 'node:http'

import { clientIp } from './client-limits.js'
import { incWebSocketProtocolError } from './metrics.js'

/** One refused connection: what `ws` rejected, and who sent it. */
export type WebSocketErrorReport = {
  /** `ws` error code, eg `WS_ERR_EXPECTED_MASK`, or `UNKNOWN`. */
  code: string
  /** The error's message. */
  message: string
  /** The client, for the log line only (see {@link clientIp}). */
  from: string
}

export type WebSocketErrorReporter = (report: WebSocketErrorReport) => void

export type WebSocketErrorReporterInit = {
  /** Where a log line goes. Default `console.warn`. */
  write?: (line: string) => void
  now?: () => number
  /** At most one line per this many milliseconds. Default 60 s. */
  intervalMs?: number
  /** Counts every refusal, logged or not. Default the Prometheus counter. */
  count?: (code: string) => void
}

/**
 * Reports refusals so that a flood is visible without flooding the log: every
 * one is counted in `relay_websocket_protocol_errors_total`, the first is
 * logged at once, and after that at most one line per interval — carrying the
 * number it stands for, so the rate can be read off the log alone.
 */
export function createWebSocketErrorReporter(init: WebSocketErrorReporterInit = {}): WebSocketErrorReporter {
  const write =
    init.write ??
    ((line: string) => {
      // eslint-disable-next-line no-console
      console.warn(line)
    })
  const now = init.now ?? Date.now
  const intervalMs = init.intervalMs ?? 60_000
  const count = init.count ?? incWebSocketProtocolError

  let suppressed = 0
  let windowStartedAt = 0
  let lastWriteAt: number | null = null

  return ({ code, message, from }) => {
    try {
      count(code)
    } catch {
      // observability must never take the relay down
    }
    const at = now()
    if (lastWriteAt != null && at - lastWriteAt < intervalMs) {
      suppressed++
      return
    }
    const alsoRefused =
      suppressed > 0 ? ` (+${suppressed} more in the last ${Math.max(1, Math.round((at - windowStartedAt) / 1000))}s)` : ''
    suppressed = 0
    windowStartedAt = at
    lastWriteAt = at
    write(`⚠️  WebSocket frame refused from ${from}: ${message} [${code}] — that connection closed${alsoRefused}`)
  }
}

/** Set on a socket and on a `WebSocketServer` we have already wrapped. */
const GUARDED = Symbol.for('le-space.relay.websocket-error-guard')

/**
 * Listen for `'error'` on one inbound WebSocket, so the error ends that
 * connection instead of the process.
 *
 * @returns whether a handler was added (false when the socket already has ours)
 */
export function attachWebSocketErrorGuard(
  socket: any,
  from: string,
  report: WebSocketErrorReporter,
): boolean {
  if (socket == null || typeof socket.on !== 'function' || socket[GUARDED] === true) return false
  socket[GUARDED] = true
  socket.on('error', (err: any) => {
    report({
      code: String(err?.code ?? 'UNKNOWN'),
      message: String(err?.message ?? err),
      from,
    })
    // A frame error is already closing (`ws` sent the 1002 itself), so leave
    // that handshake alone and only end a socket some other error left open.
    const CLOSING = 2
    const CLOSED = 3
    if (socket.readyState !== CLOSING && socket.readyState !== CLOSED) {
      try {
        socket.terminate?.()
      } catch {
        // already gone
      }
    }
  })
  return true
}

/**
 * Guard every inbound WebSocket of this libp2p node. The listeners'
 * `WebSocketServer` is the one place every upgrade passes — plain or TLS, also
 * after AutoTLS replaced the HTTPS server — and it hands the new socket to the
 * callback of `handleUpgrade`, so that is what gets wrapped. Composes with the
 * limiter's wrap of the same method (`services/client-limits.ts`), in either
 * order: an upgrade the limiter refuses never reaches the callback.
 *
 * @returns how many listeners it guards
 */
export function guardWebSocketProtocolErrors(
  libp2p: any,
  report: WebSocketErrorReporter = createWebSocketErrorReporter(),
): number {
  const listeners: any[] = libp2p?.components?.transportManager?.getListeners?.() ?? []
  let guarded = 0
  for (const listener of listeners) {
    const wsServer = listener?.wsServer
    if (!wsServer || typeof wsServer.handleUpgrade !== 'function' || wsServer[GUARDED] === true) continue
    const handleUpgrade = wsServer.handleUpgrade.bind(wsServer)
    wsServer.handleUpgrade = (req: IncomingMessage, socket: any, head: Buffer, done: (...args: any[]) => void) => {
      handleUpgrade(req, socket, head, (ws: any, request: IncomingMessage) => {
        // The client's own address where the proxy named it. A forged
        // X-Forwarded-For misnames the sender in this one log line and decides
        // nothing (see `clientIp`).
        attachWebSocketErrorGuard(
          ws,
          clientIp(request?.socket?.remoteAddress, request?.headers?.['x-forwarded-for']),
          report,
        )
        done(ws, request)
      })
    }
    wsServer[GUARDED] = true
    guarded++
  }
  return guarded
}
