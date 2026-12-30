/**
 * Circuit relay reservations that last as long as the relay promised.
 *
 * `@libp2p/circuit-relay-v2` (4.2.9 to 4.2.22) times each reservation with
 * `retimeable-signal` 1.0.1, and two things go wrong there:
 *
 * - From the second renewal on, the timer of the renewal before keeps running:
 *   `reset()` adds a listener that neither `clear()` nor the next `reset()`
 *   removes (achingbrain/retimeable-signal#27).
 * - The listener deletes whatever reservation the peer has by then, also a
 *   newer one. A browser that reloads under the same peer id gets a new
 *   reservation, and the timer of the one before it ends that.
 *
 * The client keeps its connection and its relayed address, so it goes on
 * announcing itself while every call to it is answered `NO_RESERVATION`, until
 * its next renewal.
 *
 * Here: each reservation gets one timer of its own, which a renewal moves, and
 * which ends that reservation only.
 */

/** The longest delay `setTimeout` takes; above it, it fires at once. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1

/** What the library calls on a reservation's signal: `reset` at a renewal, `clear` to stop it. */
type ReservationSignal = AbortSignal & { reset(ms: number): void; clear(): void }

function reservationSignal(ms: number, onEnd: () => void): ReservationSignal {
  const controller = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  const clear = () => clearTimeout(timer)
  const reset = (delay: number) => {
    clear()
    timer = setTimeout(
      () => {
        controller.abort()
        onEnd()
      },
      Math.min(Math.max(delay, 0), MAX_TIMEOUT_MS),
    )
    // A reservation must not keep the process from ending.
    timer.unref?.()
  }
  reset(ms)
  return Object.assign(controller.signal, { reset, clear })
}

/**
 * Wrap `circuitRelayServer(...)`. The library stores a reservation with
 * `reservations.set` at each grant and each renewal; a new one gets its timer
 * there, before the client has its answer.
 */
export function withReservationTimers<T>(factory: (components: any) => T): (components: any) => T {
  return (components: any) => {
    const service = factory(components)
    const reservations = (service as any).reservations
    const set = reservations.set.bind(reservations)
    const timed = new WeakSet<object>()

    reservations.set = (peer: any, reservation: any) => {
      if (reservation?.signal != null && !timed.has(reservation)) {
        timed.add(reservation)
        // Not reset yet, so the library's own timer can still be stopped.
        reservation.signal.clear()
        reservation.signal = reservationSignal(reservation.expiry.getTime() - Date.now(), () => {
          if (reservations.get(peer) === reservation) reservations.delete(peer)
        })
      }
      return set(peer, reservation)
    }
    return service
  }
}
