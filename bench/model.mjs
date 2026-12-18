#!/usr/bin/env node
/**
 * How many relays, of which size, for how many people: the modelled part of
 * the benchmark (#117). Measured coefficients in, a table out.
 *
 *   node bench/model.mjs
 *   node bench/model.mjs --people 1000,100000,1000000 --contacts 50,200 --online 0.1
 *   node bench/model.mjs --placement all          # today: every app on every relay
 *   node bench/model.mjs --placement 3            # each book on 3 relays
 *   node bench/model.mjs --coefficients my.json   # override any coefficient
 *   node bench/model.mjs --from-results a.jsonl,b.jsonl  # fit to measured runs
 *   node bench/model.mjs --closing off            # a relay that holds every book open
 *
 * Closing (orbitdb-relay 0.12.2, on in the Aleph image since #128): a relay
 * closes a book nobody connected follows. A book is followed while its owner
 * or one of its contacts has the app open, since an app holds its own book
 * and its contacts' books open. With people online at random that is
 * 1 - (1 - online)^(contacts + 1) of the books: 99.5 % with 10 % online and
 * 50 contacts, 40 % with 1 % online. Closing lowers open files and the
 * subscriptions a relay names, not reliably its resident memory, which does
 * not go back after a peak: size for the busiest hour (`--online`).
 *
 * Placement:
 *
 * - `all` is how deContact works today. An app dials every relay registered on
 *   Aleph and hands every book it holds open to every relay it is connected
 *   to, so every relay holds every book whose people were ever online, and
 *   has every open app connected. More relays add redundancy, not capacity.
 * - A number k is where #117 points: an app uses k relays, and a relay that
 *   lacks a book fetches it from a peer relay on demand (stage 1 for relays
 *   that see each other, stage 2/3 for the rest). Each relay then holds k/N
 *   of the books and of the open apps.
 *
 * What the model does not know: CPU per card written (deContact measured
 * three quarters of a core for 13 cards/s on 4 cores at 2.3 GHz), the
 * internet, and how the books spread over the relays in practice. It
 * says where memory, open files, gossipsub's bounds and the discovery topic
 * run out first.
 */
import { readFileSync } from 'node:fs'
import { parseArgs } from 'node:util'

/** Every coefficient with where it comes from. Override with --coefficients <json>. */
export const COEFFICIENTS = {
  relayBaseMiB: { value: 200, source: 'deContact docs/relays.md, "What one relay carries": 185-201 MB with no book (orbitdb-relay 0.11.2)' },
  perOpenBookMiB: { value: 0.4, source: 'bench/run-local.mjs books (S2), 2026-12-18, 0.12.3, one core, books of 41 entries of 1.5 KB: 184 MiB with 1,000 books closed after a restart, 578 MiB with 990 of them open again and their 42 followers connected (0.40 MiB a book); without closing 376 MiB with 100 books open, 437 MiB with 300 (0.31 MiB a book). deContact docs/relays.md measured about 1 MB a book with 0.11.2. While books arrive the relay peaks higher (high-water mark 455 MiB with 1,000 books arriving 96 at a time)' },
  perClosedBookMiB: { value: 0.015, source: 'S2, 2026-12-18: 184 MiB with 1,000 closed books after a restart against 165-179 MiB with none. A running relay does not hand memory back: after closing 990 books it stayed at 644 MiB, so a relay is sized for its busiest hour' },
  restartReopenPerSecond: { value: 0.39, source: 'S2, 2026-12-18: after a restart, 1,000 followed books: half open after 1,277 s, 90 % after 2,299 s, one by one through the sync queue (orbitdb-relay #130). Books closed by a running relay reopen at about 40 a second (90 % of 1,000 in 24 s)' },
  runningReopenPerSecond: { value: 40, source: 'S2, 2026-12-18: books a running relay closed itself, 1,000 followed again at once: half open after 12 s, 90 % after 24 s (eight at a time beside the sync queue). What a restart would take if #130 is fixed that way' },
  perBookDiskKiB: { value: 125, source: 'deContact docs/relays.md: about 125 KB per book without photos (950 KB with a photo on every card)' },
  perBookOpenFiles: { value: 8, source: 'deContact docs/relays.md: two LevelDB stores of four files; S2 2026-12-18: 8,060 open files with 990 books open, 44 with every book closed' },
  openFilesLimit: { value: 65536, source: 'the guide\'s Compose file; Aleph VMs not measured' },
  perConnectedAppMiB: { value: 1.25, source: 'bench/run-local.mjs connections, 2026-12-15, one core, three runs (one on 0.12.0) fitted with --from-results: relay RSS 206-213 MiB with 25, 247-273 with 50, 367-375 with 100, 394-427 with 150, 408-430 with 200 apps connected to it alone. Each app brought a book of one entry, so this holds the book too: an upper bound for the connection' },
  perConnectedAppCpuPercent: { value: 0.145, source: 'the same runs, one core of 4 (container, 2.3 GHz class): 3.5 % with 25, 5-8 % with 50, 12-15 % with 100, 21-24 % with 150, 25-30 % with 200 apps at rest; 75-92 % while books came in' },
  cpuBudgetPercent: { value: 70, source: 'share of each vCPU the open apps may take; the rest for cards, syncs and restarts' },
  perOpenAppWithCircuitsMiB: { value: 18, source: 'deContact docs/relays.md: 25 open apps that dial each other through the relay +506 MB, 50 apps +781 MB' },
  topicEntryBytes: { value: 58 + 1024, source: 'gossipsub charges a subscription its topic length (58 for a book) and 1,024 bytes' },
  gossipsubTopicBytesPerPeer: { value: 1048576, source: 'gossipsub maxTopicBytesPerPeer default; the relay sets none: 968 books per app' },
  appBooksPerRelay: { value: 8192, source: 'deContact src/lib/network/pubsub-limits.js RELAY_BOOKS: the books of one relay an app hears of' },
  discoveryIntervalS: { value: 5, source: 'deContact src/config.js and orbitdb-relay src/config/libp2p.ts: pubsub discovery every 5 s' },
  discoveryRecordBytes: { value: 300, source: 'a signed peer record with key and a few addresses, estimated' },
  syncsPerSecond: { value: 2, source: 'bench/repro-concurrent-arrivals.mjs: the sync queue takes about two books a second (concurrency 2)' },
  memoryHeadroom: { value: 0.75, source: 'share of a VM\'s memory the relay may use; the rest for the system' },
  cuMemoryMiB: { value: 2048, source: 'Aleph pricing aggregate: one compute unit is 1 vCPU, 2 GiB, 20 GiB disk' },
  cuDiskGiB: { value: 20, source: 'Aleph pricing aggregate' },
  creditsPerCuHour: { value: 14250, source: 'Aleph pricing aggregate and GET /api/v0/price of the production relay (3.958 credits/s), 2026-12-15' },
}

const HOURS_PER_MONTH = 730

/**
 * The load of one relay.
 * @param {object} input { people, contacts, online, placement ('all' | k), relays, circuits }
 */
export function relayLoad({ people, contacts, online, placement, relays, circuits, closing = true }, c = values(COEFFICIENTS)) {
  const share = placement === 'all' ? 1 : Math.min(1, placement / relays)
  const books = people * share
  const openBooks = books * openShare({ online, contacts, closing })
  const openApps = people * online * share
  const appMiB = circuits ? c.perOpenAppWithCircuitsMiB : c.perConnectedAppMiB
  // Every open app holds its own book and its contacts' books open, and the
  // relay keeps the subscriptions of each connected app.
  const subscriptionsMiB = (openApps * (contacts + 1) * c.topicEntryBytes) / 2 ** 20
  const memoryMiB =
    c.relayBaseMiB + openBooks * c.perOpenBookMiB + (books - openBooks) * c.perClosedBookMiB + openApps * appMiB + subscriptionsMiB
  return {
    books: Math.round(books),
    openBooks: Math.round(openBooks),
    openApps: Math.round(openApps),
    memoryMiB: Math.round(memoryMiB),
    diskGiB: (books * c.perBookDiskKiB) / 2 ** 20,
    openFiles: Math.round(openBooks * c.perBookOpenFiles),
    cpuPercent: circuits ? 0 : openApps * c.perConnectedAppCpuPercent,
    // after a restart every book is closed; the followed ones are asked for at once
    resyncMinutes: openBooks / c.restartReopenPerSecond / 60,
    resyncMinutesFixed: openBooks / c.runningReopenPerSecond / 60,
  }
}

/** The share of a relay's books it holds open: the followed ones with closing, else all. */
export function openShare({ online, contacts, closing = true }) {
  return closing ? 1 - (1 - online) ** (contacts + 1) : 1
}

/** The smallest compute-unit size (1, 2, 4, 6, 8, 12) that carries a load, or null. */
export function sizeFor(load, c = values(COEFFICIENTS)) {
  for (const cu of [1, 2, 4, 6, 8, 12]) {
    const memoryOk = load.memoryMiB <= cu * c.cuMemoryMiB * c.memoryHeadroom
    const diskOk = load.diskGiB <= cu * c.cuDiskGiB * 0.8 && load.cpuPercent <= cu * c.cpuBudgetPercent
    if (memoryOk && diskOk && load.openFiles <= c.openFilesLimit && load.openBooks <= c.appBooksPerRelay) return cu
  }
  return null
}

/**
 * Placement k: the fewest relays of `cu` units that carry everything, from
 * what one relay of that size can hold. Null where not even one book fits.
 */
export function relaysNeeded({ people, contacts, online, placement, circuits, closing = true }, cu, c = values(COEFFICIENTS)) {
  const appMiB = circuits ? c.perOpenAppWithCircuitsMiB : c.perConnectedAppMiB
  const open = openShare({ online, contacts, closing })
  const perBookMiB =
    open * c.perOpenBookMiB + (1 - open) * c.perClosedBookMiB + online * (appMiB + ((contacts + 1) * c.topicEntryBytes) / 2 ** 20)
  const byMemory = (cu * c.cuMemoryMiB * c.memoryHeadroom - c.relayBaseMiB) / perBookMiB
  const byDisk = (cu * c.cuDiskGiB * 0.8 * 2 ** 20) / c.perBookDiskKiB
  const byFiles = c.openFilesLimit / c.perBookOpenFiles / open
  // an app hears of at most appBooksPerRelay of the books a relay holds open
  const byBound = c.appBooksPerRelay / open
  // CPU: the open apps on a relay are the books on it times the share online
  const byCpu = online > 0 && !circuits ? (cu * c.cpuBudgetPercent) / c.perConnectedAppCpuPercent / online : Infinity
  const booksPerRelay = Math.floor(Math.min(byMemory, byDisk, byFiles, byBound, byCpu))
  if (booksPerRelay < 1) return null
  return Math.max(placement, Math.ceil((people * placement) / booksPerRelay))
}

/** Placement k: the size with the fewest credits a month, and its relay count. */
export function cheapest(input, c = values(COEFFICIENTS)) {
  let best = null
  for (const cu of [1, 2, 4, 6, 8, 12]) {
    const relays = relaysNeeded(input, cu, c)
    if (relays == null) continue
    const credits = relays * cu * c.creditsPerCuHour * HOURS_PER_MONTH
    if (best == null || credits < best.credits) best = { cu, relays, credits }
  }
  return best
}

/** The most apps that can be open at once before each gets `budget` discovery records a second. */
export function discoveryCeiling(budget, relays, c = values(COEFFICIENTS)) {
  return Math.max(0, Math.floor(budget * c.discoveryIntervalS - relays))
}

/** What the shared discovery topic costs every participant, apps and relays alike. */
export function discoveryLoad({ people, online, relays }, c = values(COEFFICIENTS)) {
  // Relays forward the topic, and apps connected to several relays bridge it:
  // every record reaches everybody on the topic. This is the upper bound. With
  // apps connected to one relay alone, an app got within the round 93-95 % of
  // the records with 25 apps, 67 % with 50, 63-64 % with 100, 59-61 % with 150
  // and 60 % with 200 (bench/run-local.mjs connections, 2026-12-15): gossipsub
  // forwards to its mesh (up to D_hi = 12 peers) and tells a quarter of the
  // rest per heartbeat (IHAVE, three heartbeats), which tends to about 58 %.
  // The cost per app still grows with the open apps.
  const publishers = people * online + relays
  const perSecond = publishers / c.discoveryIntervalS
  return { publishers: Math.round(publishers), messagesPerSecond: perSecond, kibPerSecond: (perSecond * c.discoveryRecordBytes) / 1024 }
}

/** Where a bound of gossipsub or of the app is crossed. */
export function bounds({ people, contacts, online, placement, relays, closing = true }, c = values(COEFFICIENTS)) {
  const notes = []
  const booksPerAppTopicBytes = Math.floor(c.gossipsubTopicBytesPerPeer / c.topicEntryBytes)
  if (contacts + 1 > booksPerAppTopicBytes) {
    notes.push(`an app with ${contacts + 1} books open is past the ${booksPerAppTopicBytes} subscriptions a relay keeps of one peer`)
  }
  const openOnRelay = (placement === 'all' ? people : (people * placement) / relays) * openShare({ online, contacts, closing })
  if (openOnRelay > c.appBooksPerRelay) {
    notes.push(`a relay with ${Math.round(openOnRelay)} books open names more than the ${c.appBooksPerRelay} an app hears of`)
  }
  return notes
}

/**
 * Fits the coefficients per connected app to the steps of
 * `run-local.mjs --scenario connections`: memory and CPU of the relay against
 * the apps connected, least squares through the steps.
 */
export function fitConnections(files) {
  const steps = []
  for (const file of files) {
    for (const line of readFileSync(file, 'utf8').split('\n')) {
      if (!line.trim()) continue
      const record = JSON.parse(line)
      if (record.kind === 'step' && typeof record.step === 'number' && record.connections != null) steps.push(record)
    }
  }
  if (steps.length < 2) throw new Error('need at least two steps of the connections scenario')
  const fit = (ys) => {
    const xs = steps.map((s) => s.connections)
    const n = xs.length
    const mx = xs.reduce((a, b) => a + b) / n
    const my = ys.reduce((a, b) => a + b) / n
    const slope = xs.reduce((sum, x, i) => sum + (x - mx) * (ys[i] - my), 0) / xs.reduce((sum, x) => sum + (x - mx) ** 2, 0)
    return { slope, intercept: my - slope * mx }
  }
  const rss = fit(steps.map((s) => s.rssMiB))
  const cpu = fit(steps.map((s) => s.cpuPercentMedian))
  return {
    steps: steps.map((s) => ({ apps: s.connections, rssMiB: s.rssMiB, cpuPercent: s.cpuPercentMedian })),
    perConnectedAppMiB: rss.slope,
    relayBaseMiB: rss.intercept,
    perConnectedAppCpuPercent: cpu.slope,
  }
}

function values(coefficients) {
  return Object.fromEntries(Object.entries(coefficients).map(([key, { value }]) => [key, value]))
}

const fmt = (n, digits = 0) =>
  n == null ? '–' : Number(n).toLocaleString('en-US', { maximumFractionDigits: digits, minimumFractionDigits: digits })

function main() {
  const { values: args } = parseArgs({
    options: {
      people: { type: 'string', default: '1000,10000,100000,1000000' },
      contacts: { type: 'string', default: '50,200' },
      online: { type: 'string', default: '0.1' },
      placement: { type: 'string', default: 'all,3' },
      circuits: { type: 'boolean', default: false },
      closing: { type: 'string', default: 'on' },
      coefficients: { type: 'string' },
      json: { type: 'boolean', default: false },
      'discovery-budget': { type: 'string', default: '20' },
      'from-results': { type: 'string' },
      help: { type: 'boolean', default: false },
    },
  })
  if (args.help) {
    console.log(`node bench/model.mjs [options]

  --people <n,n>          people in total (1000,10000,100000,1000000)
  --contacts <n,n>        contacts in each book (50,200)
  --online <share>        share of people with the app open at once (0.1)
  --placement <all,k>     all: every book on every relay (deContact today); k: each book on k relays (all,3)
  --circuits              open apps dial each other through the relay
  --closing <on|off>      the relay closes books nobody connected follows (on, as the Aleph image)
  --coefficients <json>   override coefficients: { "perOpenBookMiB": 1.2, ... }
  --from-results <jsonl>  fit the cost per connected app to bench/run-local.mjs connections runs (comma-separated)
  --discovery-budget <n>  discovery records a second an app should take at most (20)
  --json                  rows and coefficients as JSON`)
    return
  }
  const coefficients = structuredClone(COEFFICIENTS)
  if (args.coefficients) {
    for (const [key, value] of Object.entries(JSON.parse(readFileSync(args.coefficients, 'utf8')))) {
      coefficients[key] = typeof value === 'object' ? value : { value, source: args.coefficients }
    }
  }
  if (args['from-results']) {
    const fitted = fitConnections(args['from-results'].split(','))
    const source = `fitted to ${args['from-results']}`
    coefficients.perConnectedAppMiB = { value: fitted.perConnectedAppMiB, source }
    coefficients.perConnectedAppCpuPercent = { value: fitted.perConnectedAppCpuPercent, source }
    console.log(`Fitted to ${fitted.steps.length} steps: ${fmt(fitted.perConnectedAppMiB, 2)} MiB and ${fmt(fitted.perConnectedAppCpuPercent, 3)} % of a core per connected app (relay with no app: ${fmt(fitted.relayBaseMiB)} MiB).`)
    console.log(fitted.steps.map((s) => `  ${s.apps} apps: ${fmt(s.rssMiB)} MiB, ${fmt(s.cpuPercent, 1)} %`).join('\n') + '\n')
  }
  const c = values(coefficients)
  const online = Number(args.online)
  const rows = []
  for (const placementText of args.placement.split(',')) {
    const placement = placementText === 'all' ? 'all' : Number(placementText)
    for (const contacts of args.contacts.split(',').map(Number)) {
      for (const people of args.people.split(',').map(Number)) {
        const input = { people, contacts, online, placement, circuits: args.circuits, closing: args.closing !== 'off' }
        let relays = 1
        let cu = null
        if (placement === 'all') {
          cu = sizeFor(relayLoad({ ...input, relays }, c), c)
        } else {
          const best = cheapest(input, c)
          relays = best?.relays ?? null
          cu = best?.cu ?? null
        }
        const load = relays != null ? relayLoad({ ...input, relays }, c) : null
        const discovery = discoveryLoad({ people, online, relays: relays ?? 0 }, c)
        if (placement !== 'all' && relays == null) cu = null
        rows.push({
          placement,
          contacts,
          people,
          relays,
          cu,
          ...load,
          creditsPerMonth: relays != null && cu != null ? relays * cu * c.creditsPerCuHour * HOURS_PER_MONTH : null,
          discoveryMessagesPerSecond: discovery.messagesPerSecond,
          discoveryKiBPerSecond: discovery.kibPerSecond,
          bounds: bounds({ ...input, relays: relays ?? 1 }, c),
        })
      }
    }
  }
  if (args.json) {
    console.log(JSON.stringify({ online, circuits: args.circuits, coefficients, rows }, null, 2))
    return
  }
  console.log(`Online at once: ${online * 100} %, open apps ${args.circuits ? 'dial each other through the relay' : 'connected to the relay alone'}.`)
  if (args.circuits) {
    console.log('Linear in the open apps, as measured with 25 and 50; an app that dials every other one it hears of makes the circuits grow with their square.')
  }
  console.log(
    args.closing === 'off'
      ? 'Closing off: a relay holds every book open.'
      : `Closing on: a relay holds open the books followed, ${fmt(100 * openShare({ online, contacts: 50 }), 1)} % with 50 contacts, ${fmt(100 * openShare({ online, contacts: 200 }), 1)} % with 200.`,
  )
  console.log('Placement "all": every relay holds everything (one relay shown; more add redundancy, not capacity).')
  console.log('Placement k: each book on k relays; the relay size with the fewest credits a month.\n')
  console.log('| Placement | Contacts | People | Relays × CU | Books per relay (open) | Open apps per relay | Memory per relay | Open files | Reopen after restart | Credits a month | Discovery msgs/s per app | Bounds crossed |')
  console.log('|---|---|---|---|---|---|---|---|---|---|---|---|')
  for (const r of rows) {
    const size = r.cu == null ? 'none fits (> 12 CU)' : `${fmt(r.relays)} × ${r.cu}`
    console.log(
      `| ${r.placement} | ${r.contacts} | ${fmt(r.people)} | ${size} | ${fmt(r.books)} (${fmt(r.openBooks)}) | ${fmt(r.openApps)} | ${fmt(r.memoryMiB)} MiB | ${fmt(r.openFiles)} | ${fmt(r.resyncMinutes, 0)} min (${fmt(r.resyncMinutesFixed, 1)} with #130 fixed) | ${r.creditsPerMonth == null ? '–' : fmt(r.creditsPerMonth / 1e6, 1) + ' M'} | ${fmt(r.discoveryMessagesPerSecond)} (${fmt(r.discoveryKiBPerSecond)} KiB/s) | ${r.bounds.join('; ') || '–'} |`,
    )
  }
  console.log('\nBooks followed (held open with closing on), by people online at once and contacts:\n')
  const shares = [0.01, 0.02, 0.05, 0.1, 0.2]
  console.log(`| Contacts | ${shares.map((o) => `${o * 100} % online`).join(' | ')} |`)
  console.log(`|---|${shares.map(() => '---').join('|')}|`)
  for (const contacts of [10, 20, 50, 200]) {
    console.log(`| ${contacts} | ${shares.map((o) => `${fmt(100 * openShare({ online: o, contacts }), 1)} %`).join(' | ')} |`)
  }
  const budget = Number(args['discovery-budget'])
  const ceiling = discoveryCeiling(budget, 3, c)
  console.log(
    `\nDiscovery: with ${budget} records a second as the most an app should take, at most ${fmt(ceiling)} apps and 3 relays can share one discovery topic (${fmt(Math.round(ceiling / online))} people at ${online * 100} % online). Past that, apps have to stop publishing there or publish rarely (#117 stage 4).`,
  )
}

if (import.meta.url === `file://${process.argv[1]}`) main()
