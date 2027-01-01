import assert from 'node:assert/strict'
import http from 'node:http'
import { fakeAddress } from './lib/fake-address.mjs'

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => resolve(server.address()))
  })
}

function close(server) {
  return new Promise((resolve) => {
    server.close(() => resolve())
  })
}

const REMOTE = { remoteAddress: '203.0.113.7' }
const LOCAL = { remoteAddress: '127.0.0.1' }

describe('Operator route gate', function () {
  this.timeout(60000)

  let exports

  before(async () => {
    exports = await import('../dist/index.js')
  })

  describe('route classes', () => {
    it('keeps the routes applications call open and classes operator data as operator data', () => {
      const { routeClassOf } = exports
      assert.equal(routeClassOf('/health'), 'public')
      assert.equal(routeClassOf('/pinning/sync'), 'app')
      assert.equal(routeClassOf('/pinning/has-entry'), 'app')
      assert.equal(routeClassOf('/ipfs/bafyfoo'), 'app')
      assert.equal(routeClassOf('/metrics'), 'operator-read')
      // Public on purpose: relay-button reads it from the browser and the
      // deploy probes read it over HTTPS to find where a relay is reachable.
      assert.equal(routeClassOf('/multiaddrs'), 'public')
      assert.equal(routeClassOf('/pinning/stats'), 'operator-read')
      assert.equal(routeClassOf('/admin/storage'), 'operator-write')
    })

    it('splits /pinning/databases by whether one address was named', () => {
      const { routeClassOf } = exports
      // A lookup of an address the caller already holds stays an app call.
      assert.equal(routeClassOf('/pinning/databases', { addressFiltered: true }), 'app')
      // The unfiltered listing names every database the relay holds.
      assert.equal(routeClassOf('/pinning/databases', { addressFiltered: false }), 'operator-read')
      assert.equal(routeClassOf('/pinning/databases'), 'operator-read')
    })

    it('keeps the inventory listings operator-read, address filter or not', () => {
      const { routeClassOf } = exports
      assert.equal(routeClassOf('/pinning/inventory/databases'), 'operator-read')
      assert.equal(routeClassOf('/pinning/inventory/media'), 'operator-read')
      // Unlike /pinning/databases, naming one record does not make this an app
      // call: the listing is the relay's own bookkeeping about who it holds
      // data for, not the caller's copy of their own database.
      assert.equal(routeClassOf('/pinning/inventory/databases', { addressFiltered: true }), 'operator-read')
    })

    it('does not let an unrecognised route become public by being forgotten', () => {
      assert.equal(exports.routeClassOf('/something/new'), 'operator-read')
    })
  })

  describe('without a token', () => {
    const config = { token: null, trustLoopback: true }

    it('answers local callers and refuses remote ones', () => {
      const { authorizeRoute } = exports
      assert.deepEqual(authorizeRoute('operator-read', LOCAL, config), { allowed: true })
      const denied = authorizeRoute('operator-read', REMOTE, config)
      assert.equal(denied.allowed, false)
      assert.equal(denied.status, 403)
      assert.equal(denied.code, 'operator_route_local_only')
    })

    it('still answers public and app routes for remote callers', () => {
      const { authorizeRoute } = exports
      assert.deepEqual(authorizeRoute('public', REMOTE, config), { allowed: true })
      assert.deepEqual(authorizeRoute('app', REMOTE, config), { allowed: true })
    })
  })

  describe('with a token', () => {
    const config = { token: 'correct-horse', trustLoopback: false }

    it('challenges a request that presents nothing', () => {
      const denied = exports.authorizeRoute('operator-read', REMOTE, config)
      assert.equal(denied.allowed, false)
      assert.equal(denied.status, 401)
      assert.equal(denied.code, 'operator_auth_required')
      assert.equal(denied.challenge, true)
    })

    it('rejects a wrong token with 403 rather than a challenge', () => {
      const denied = exports.authorizeRoute(
        'operator-read',
        { ...REMOTE, authorization: 'Bearer battery-staple' },
        config,
      )
      assert.equal(denied.allowed, false)
      assert.equal(denied.status, 403)
      assert.equal(denied.code, 'operator_auth_invalid')
    })

    it('accepts the right token, case-insensitively on the scheme', () => {
      const { authorizeRoute } = exports
      assert.deepEqual(authorizeRoute('operator-read', { ...REMOTE, authorization: 'Bearer correct-horse' }, config), {
        allowed: true,
      })
      assert.deepEqual(authorizeRoute('operator-read', { ...REMOTE, authorization: 'bearer correct-horse' }, config), {
        allowed: true,
      })
    })

    it('requires the token from local callers too, unless loopback is trusted', () => {
      const { authorizeRoute } = exports
      assert.equal(authorizeRoute('operator-read', LOCAL, config).allowed, false)
      assert.deepEqual(authorizeRoute('operator-read', LOCAL, { ...config, trustLoopback: true }), { allowed: true })
    })

    it('gates operator-write the same way', () => {
      const denied = exports.authorizeRoute('operator-write', REMOTE, config)
      assert.equal(denied.allowed, false)
      assert.equal(denied.status, 401)
    })
  })

  describe('loopback detection', () => {
    it('recognises the loopback forms, including IPv4-mapped IPv6', () => {
      const { isLoopbackSocket } = exports
      assert.equal(isLoopbackSocket('127.0.0.1'), true)
      assert.equal(isLoopbackSocket('127.1.2.3'), true)
      assert.equal(isLoopbackSocket('::1'), true)
      assert.equal(isLoopbackSocket('::ffff:127.0.0.1'), true)
      assert.equal(isLoopbackSocket('203.0.113.7'), false)
      assert.equal(isLoopbackSocket(undefined), false)
    })

    it('cannot be talked into loopback by a forwarded-for header', () => {
      // The gate reads the socket address only. clientIp() in the limiter does
      // consult X-Forwarded-For, and reusing it here would let any client
      // claim to be local.
      const denied = exports.authorizeRoute(
        'operator-read',
        { remoteAddress: '203.0.113.7', authorization: undefined },
        { token: null, trustLoopback: true },
      )
      assert.equal(denied.allowed, false)
      assert.equal(denied.code, 'operator_route_local_only')
    })

    it('does not count a forwarded request as local, however it arrives', () => {
      const { isLocalCaller } = exports
      // An operator with a shell on the box.
      assert.equal(isLocalCaller('127.0.0.1', undefined), true)
      assert.equal(isLocalCaller('::1', ''), true)
      assert.equal(isLocalCaller('127.0.0.1', '   '), true)
      // Caddy on the same host, forwarding somebody from the internet.
      assert.equal(isLocalCaller('127.0.0.1', '203.0.113.7'), false)
      assert.equal(isLocalCaller('::1', ['203.0.113.7', '198.51.100.4']), false)
      // A forwarded-for on a remote socket was never local either way.
      assert.equal(isLocalCaller('203.0.113.7', '127.0.0.1'), false)
    })

    it('refuses an operator route forwarded by a proxy on this machine', () => {
      // relay-button's image proxies /metrics and /pinning/* through a Caddy on
      // the relay's own host, so the socket is loopback for every caller on the
      // internet. Before this, the loopback default served them all.
      const forwarded = { remoteAddress: '127.0.0.1', forwardedFor: '203.0.113.7' }

      const noToken = exports.authorizeRoute('operator-read', forwarded, { token: null, trustLoopback: true })
      assert.equal(noToken.allowed, false)
      assert.equal(noToken.code, 'operator_route_local_only')

      // With a token set, trustLoopback cannot exempt a forwarded request.
      const withToken = exports.authorizeRoute('operator-read', forwarded, {
        token: 'shibboleth',
        trustLoopback: true,
      })
      assert.equal(withToken.allowed, false)
      assert.equal(withToken.status, 401)

      // The proxy may still pass the token on the caller's behalf.
      assert.deepEqual(
        exports.authorizeRoute(
          'operator-read',
          { ...forwarded, authorization: 'Bearer shibboleth' },
          { token: 'shibboleth', trustLoopback: true },
        ),
        { allowed: true },
      )
    })
  })

  describe('over HTTP', () => {
    const pinning = {
      getStats: () => ({ totalPinned: 1 }),
      getDatabases: () => ({ databases: [], total: 0 }),
      syncDatabase: async () => ({ ok: true, extractedMediaCids: [], entryCount: 0 }),
    }

    it('gates operator routes on a real socket and leaves /health alone', async () => {
      // trustLoopback false, so the loopback test socket must present the token.
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        operatorAuth: { token: 'shibboleth', trustLoopback: false },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        const health = await fetch(`${base}/health`)
        assert.equal(health.status, 200, 'public route stays open')

        const noToken = await fetch(`${base}/pinning/stats`)
        assert.equal(noToken.status, 401)
        assert.equal(noToken.headers.get('www-authenticate'), 'Bearer realm="orbitdb-relay"')
        assert.deepEqual(await noToken.json(), {
          ok: false,
          code: 'operator_auth_required',
          error: 'This route requires an operator bearer token',
        })

        const wrongToken = await fetch(`${base}/pinning/stats`, {
          headers: { Authorization: 'Bearer wrong' },
        })
        assert.equal(wrongToken.status, 403)
        assert.equal((await wrongToken.json()).code, 'operator_auth_invalid')

        const good = await fetch(`${base}/pinning/stats`, {
          headers: { Authorization: 'Bearer shibboleth' },
        })
        assert.equal(good.status, 200)
        assert.deepEqual(await good.json(), { totalPinned: 1 })
      } finally {
        await close(server)
      }
    })

    it('leaves an address lookup callable without a token', async () => {
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        // The unfiltered listing is off by default and would answer 404 before
        // the gate is reached; on, so this proves the gate and not the switch.
        routes: { fullDatabaseListing: true },
        operatorAuth: { token: 'shibboleth', trustLoopback: false },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        // Not found, not unauthorized: the gate classed it as an app call.
        const lookup = await fetch(`${base}/pinning/databases?address=%2Forbitdb%2Fmissing`)
        assert.equal(lookup.status, 404)
        assert.equal((await lookup.json()).code, 'database_not_found')

        // The unfiltered listing is operator data.
        const listing = await fetch(`${base}/pinning/databases`)
        assert.equal(listing.status, 401)
        assert.equal((await listing.json()).code, 'operator_auth_required')
      } finally {
        await close(server)
      }
    })

    it('refuses a proxied operator route over a real loopback socket', async () => {
      // The no-token default. The socket is genuinely 127.0.0.1 here, as it is
      // for every request Caddy forwards on the Aleph VM.
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        operatorAuth: { token: null, trustLoopback: true },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        const direct = await fetch(`${base}/pinning/stats`)
        assert.equal(direct.status, 200, 'an operator on the box still reads it')

        const proxied = await fetch(`${base}/pinning/stats`, {
          headers: { 'X-Forwarded-For': '203.0.113.7' },
        })
        assert.equal(proxied.status, 403)
        assert.equal((await proxied.json()).code, 'operator_route_local_only')

        // App routes are unaffected: they are open by class, proxy or not.
        const app = await fetch(`${base}/pinning/has-entry`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-Forwarded-For': '203.0.113.7' },
          body: JSON.stringify({ dbAddress: fakeAddress('missing'), entryHash: 'zdpu' }),
        })
        assert.notEqual(app.status, 403)
      } finally {
        await close(server)
      }
    })

    it('answers a disabled route as absent before asking for a token', async () => {
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        routes: { sync: false },
        operatorAuth: { token: 'shibboleth', trustLoopback: false },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        const res = await fetch(`${base}/pinning/sync`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: '{}',
        })
        assert.equal(res.status, 404)
        assert.equal((await res.json()).code, 'route_disabled')
      } finally {
        await close(server)
      }
    })

    it('keeps serving everything to loopback when no token is configured', async () => {
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        operatorAuth: { token: null, trustLoopback: true },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        assert.equal((await fetch(`${base}/health`)).status, 200)
        assert.equal((await fetch(`${base}/pinning/stats`)).status, 200)
        assert.equal((await fetch(`${base}/multiaddrs`)).status, 200)
      } finally {
        await close(server)
      }
    })

    it('keeps /multiaddrs answering remote callers even with a token set', async () => {
      // relay-button fetches it from a browser; gating it would make a
      // deployment unable to say where it is reachable.
      const handler = exports.createPinningHttpRequestHandler({
        pinning,
        operatorAuth: { token: 'shibboleth', trustLoopback: false },
      })
      const server = http.createServer(handler)
      const addr = await listen(server)
      const base = `http://127.0.0.1:${addr.port}`

      try {
        assert.equal((await fetch(`${base}/multiaddrs`)).status, 200)
        assert.equal((await fetch(`${base}/health`)).status, 200)
      } finally {
        await close(server)
      }
    })
  })

  describe('configuration', () => {
    const saved = { ...process.env }
    afterEach(() => {
      process.env = { ...saved }
    })

    it('trusts loopback when no token is set', () => {
      delete process.env.RELAY_OPERATOR_TOKEN
      delete process.env.RELAY_OPERATOR_TRUST_LOOPBACK
      assert.deepEqual(exports.operatorAuthFromEnv(), { token: null, trustLoopback: true })
    })

    it('cannot be made to trust nothing, which would lock the operator out', () => {
      delete process.env.RELAY_OPERATOR_TOKEN
      process.env.RELAY_OPERATOR_TRUST_LOOPBACK = '0'
      assert.equal(exports.operatorAuthFromEnv().trustLoopback, true)
    })

    it('stops trusting loopback once a token is set, unless asked to', () => {
      process.env.RELAY_OPERATOR_TOKEN = 'tok'
      delete process.env.RELAY_OPERATOR_TRUST_LOOPBACK
      assert.deepEqual(exports.operatorAuthFromEnv(), { token: 'tok', trustLoopback: false })
      process.env.RELAY_OPERATOR_TRUST_LOOPBACK = 'true'
      assert.equal(exports.operatorAuthFromEnv().trustLoopback, true)
    })

    it('says in one line what it is doing', () => {
      const { describeOperatorAuth } = exports
      assert.match(describeOperatorAuth({ token: null, trustLoopback: true }), /local callers only/)
      assert.match(describeOperatorAuth({ token: 'x', trustLoopback: false }), /required for all callers/)
      assert.match(describeOperatorAuth({ token: 'x', trustLoopback: true }), /local callers exempt/)
    })
  })
})
