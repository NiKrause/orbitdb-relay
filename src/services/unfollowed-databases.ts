/**
 * Which held-open databases to close.
 *
 * The choice is kept apart from the closing so that it can be tested without a
 * relay: `chooseDatabasesToClose` is given what the relay knows about each
 * database it holds open and answers with the ones to close, in order.
 *
 * The rules:
 *   - A database somebody connected follows is never chosen.
 *   - A database that may not be closed right now (`closable: false`: a sync
 *     is running on it, it is the access-controller database of another open
 *     database, ...) is never chosen.
 *   - Quiet time: one that was last used or followed `quietMs` ago or longer.
 *   - Cap: while more than `max` would stay open, the least recently used of
 *     the rest.
 *
 * A candidate can stand for several databases that are closed together
 * (`size`); the cap counts databases, not candidates.
 */

export type HeldOpenCandidate = {
  address: string
  /** When it was last used, or last seen followed (epoch ms). */
  lastUsedAt: number
  /** A connected peer that is not another relay is subscribed to its topic. */
  followed: boolean
  /** Nothing else stands against closing it now. */
  closable: boolean
  /**
   * How many held-open databases closing it closes: it, or a group of
   * databases that read one access-controller database and that one. Default 1.
   */
  size?: number
}

/** `operator`: closed for an operator removal (S7), not by the sweep. */
export type CloseReason = 'quiet' | 'cap' | 'operator'

export type CloseChoice = { address: string; reason: CloseReason }

export function chooseDatabasesToClose(
  candidates: HeldOpenCandidate[],
  options: { now: number; quietMs: number; max: number },
): CloseChoice[] {
  const { now, quietMs, max } = options
  const mayClose = candidates
    .filter((candidate) => !candidate.followed && candidate.closable)
    .sort((a, b) => a.lastUsedAt - b.lastUsedAt || a.address.localeCompare(b.address))

  const choices: CloseChoice[] = []
  const chosen = new Set<string>()
  if (quietMs > 0) {
    for (const candidate of mayClose) {
      if (now - candidate.lastUsedAt >= quietMs) {
        choices.push({ address: candidate.address, reason: 'quiet' })
        chosen.add(candidate.address)
      }
    }
  }
  if (max > 0) {
    const sizeOf = (candidate: HeldOpenCandidate) => candidate.size ?? 1
    let excess = candidates.reduce((sum, candidate) => sum + sizeOf(candidate), 0) - max
    for (const candidate of mayClose) {
      if (chosen.has(candidate.address)) excess -= sizeOf(candidate)
    }
    for (const candidate of mayClose) {
      if (excess <= 0) break
      if (chosen.has(candidate.address)) continue
      choices.push({ address: candidate.address, reason: 'cap' })
      excess -= sizeOf(candidate)
    }
  }
  return choices
}
