/**
 * Samples a relay process: what the kernel says about it (`/proc/<pid>`) and
 * what the relay says about itself (`/health`, `/pinning/stats`).
 *
 * Locally `pid` is the relay's own process; on an Aleph VM the same reads run
 * over SSH (the relay's HTTP API listens on loopback only).
 */
import { readFile, readdir } from 'node:fs/promises'

const CLOCK_TICKS = 100

async function json(url) {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(5000) })
    return res.ok ? await res.json() : null
  } catch {
    return null
  }
}

/** One sample. `previous` gives the CPU share since then. */
export async function sampleRelay({ pid, http }, previous = null) {
  const now = Date.now()
  const [status, stat, fds, health, stats] = await Promise.all([
    readFile(`/proc/${pid}/status`, 'utf8').catch(() => ''),
    readFile(`/proc/${pid}/stat`, 'utf8').catch(() => ''),
    readdir(`/proc/${pid}/fd`).then((names) => names.length).catch(() => null),
    json(`${http}/health`),
    json(`${http}/pinning/stats`),
  ])
  const kib = (name) => Number(status.match(new RegExp(`^${name}:\\s+(\\d+)`, 'm'))?.[1] ?? NaN)
  const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
  const cpuSeconds = (Number(fields[11]) + Number(fields[12])) / CLOCK_TICKS
  const directories = stats?.storage?.directories ?? {}
  const diskBytes = Object.values(directories).reduce((sum, d) => sum + (Number(d?.bytes) || 0), 0)
  return {
    t: now,
    rssMiB: kib('VmRSS') / 1024,
    hwmMiB: kib('VmHWM') / 1024,
    threads: kib('Threads'),
    fds,
    cpuSeconds,
    cpuPercent: previous ? (100 * (cpuSeconds - previous.cpuSeconds)) / ((now - previous.t) / 1000) : null,
    connections: health?.connections?.active ?? null,
    openDatabases: stats?.pins?.openDatabases ?? null,
    heldOpen: stats?.pins?.heldOpen ?? null,
    closedNow: stats?.heldOpen?.closedNow ?? null,
    reopened: stats?.heldOpen?.reopened ?? null,
    syncedDatabases: stats?.totalPinned ?? null,
    syncOperations: stats?.syncOperations ?? null,
    failedSyncs: stats?.failedSyncs ?? null,
    diskMiB: diskBytes / 2 ** 20,
    up: health != null,
  }
}

/** Samples every `intervalMs` until stopped; `onSample` gets each one. */
export function startCollector(target, { intervalMs = 5000, onSample }) {
  let previous = null
  let stopped = false
  const loop = async () => {
    while (!stopped) {
      const sample = await sampleRelay(target, previous)
      previous = sample
      onSample?.(sample)
      await new Promise((resolve) => setTimeout(resolve, intervalMs))
    }
  }
  const done = loop()
  return {
    stop: async () => {
      stopped = true
      await done
    },
  }
}
