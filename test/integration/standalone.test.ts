import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { describe, it } from 'node:test'

import { RedisClient } from '../../src/client/index.ts'
import { decodeInt, decodeNullableString, defineScript } from '../../src/commands/index.ts'
import { ERR_WRONGTYPE, RedisReplyError } from '../../src/errors.ts'
import { DedicatedRedisClient, RedisPool } from '../../src/pool/index.ts'
import type { PubSubMessage } from '../../src/pubsub/index.ts'

const REDIS_HOST = process.env['REDIS_HOST']
const REDIS_PORT_RAW = process.env['REDIS_PORT']
const REDIS_TLS_PORT_RAW = process.env['REDIS_TLS_PORT']
const REDIS_UNIX_SOCKET = process.env['REDIS_UNIX_SOCKET']
const REDIS_PASSWORD = process.env['REDIS_PASSWORD']
const REDIS_ACL_USER = process.env['REDIS_ACL_USER']
const REDIS_ACL_PASS = process.env['REDIS_ACL_PASS']
const REDIS_CA_FILE = process.env['REDIS_CA_FILE']
const REDIS_CLIENT_CERT_FILE = process.env['REDIS_CLIENT_CERT_FILE']
const REDIS_CLIENT_KEY_FILE = process.env['REDIS_CLIENT_KEY_FILE']

const SKIP_REASON =
  REDIS_HOST === undefined || REDIS_PORT_RAW === undefined
    ? 'REDIS_HOST / REDIS_PORT not set (run via test/docker/run-standalone.sh)'
    : false

function parsePort(raw: string | undefined, fallback: number): number {
  if (raw === undefined) {
    return fallback
  }
  const n = Number(raw)
  return Number.isInteger(n) && n > 0 ? n : fallback
}

const HOST = REDIS_HOST ?? '127.0.0.1'
const PORT = parsePort(REDIS_PORT_RAW, 16379)
const TLS_PORT = parsePort(REDIS_TLS_PORT_RAW, 16380)

function makeClient(protocol: 2 | 3 = 3): RedisClient {
  return new RedisClient({
    host: HOST,
    port: PORT,
    ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
    protocol,
    reconnect: false,
  })
}

function keyPrefix(tag: string): string {
  return `it:standalone:${tag}:${Date.now()}:`
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('Live Docker Standalone Redis 7.4+ Integration', { skip: SKIP_REASON }, () => {
  it('connects with RESP3 HELLO 3, forced RESP2, ACL user, Unix socket, and TLS+mTLS', async () => {
    // 1. RESP3
    const c3 = makeClient(3)
    try {
      await c3.connect()
      assert.equal(c3.negotiatedProtocol, 3)
      assert.equal(await c3.ping(), 'PONG')
      assert.equal(await c3.ping('hello'), 'hello')
    } finally {
      await c3.close()
    }

    // 2. Forced RESP2
    const c2 = makeClient(2)
    try {
      await c2.connect()
      assert.equal(c2.negotiatedProtocol, 2)
      assert.equal(await c2.ping(), 'PONG')
    } finally {
      await c2.close()
    }

    // 3. ACL user
    if (REDIS_ACL_USER !== undefined && REDIS_ACL_PASS !== undefined) {
      const aclClient = new RedisClient({
        host: HOST,
        port: PORT,
        username: REDIS_ACL_USER,
        password: REDIS_ACL_PASS,
        protocol: 3,
        reconnect: false,
      })
      try {
        await aclClient.connect()
        assert.equal(await aclClient.aclWhoAmI(), REDIS_ACL_USER)
      } finally {
        await aclClient.close()
      }
    }

    // 4. Unix socket
    if (REDIS_UNIX_SOCKET !== undefined) {
      const unixClient = new RedisClient({
        path: REDIS_UNIX_SOCKET,
        ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
        protocol: 3,
        reconnect: false,
      })
      try {
        await unixClient.connect()
        assert.equal(await unixClient.ping(), 'PONG')
      } finally {
        await unixClient.close()
      }
    }

    // 5. TLS + mTLS
    if (
      REDIS_CA_FILE !== undefined &&
      REDIS_CLIENT_CERT_FILE !== undefined &&
      REDIS_CLIENT_KEY_FILE !== undefined
    ) {
      const tlsClient = new RedisClient({
        host: 'localhost',
        port: TLS_PORT,
        ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
        tls: {
          ca: readFileSync(REDIS_CA_FILE),
          cert: readFileSync(REDIS_CLIENT_CERT_FILE),
          key: readFileSync(REDIS_CLIENT_KEY_FILE),
          rejectUnauthorized: true,
        },
        protocol: 3,
        reconnect: false,
      })
      try {
        await tlsClient.connect()
        assert.equal(await tlsClient.ping(), 'PONG')
      } finally {
        await tlsClient.close()
      }
    }
  })

  it('exercises all typed command families (Strings, Bitmaps, Keys, Hashes, Lists, Sets, ZSets, Streams, Geo, HLL) and scanIter', async () => {
    const client = makeClient(3)
    const p = keyPrefix('cmds')
    try {
      await client.connect()

      // Strings & Bitmaps
      assert.equal(
        await client.set(`${p}str`, 'hello', {
          ttl: { kind: 'ex', value: 60 },
          condition: 'nx',
        }),
        true,
      )
      assert.equal(await client.get(`${p}str`), 'hello')
      assert.equal(await client.append(`${p}str`, ' world'), 11)
      assert.equal(await client.getRange(`${p}str`, 0, 4), 'hello')
      assert.equal(await client.strLen(`${p}str`), 11)
      assert.equal(await client.setGet(`${p}str`, 'updated'), 'hello world')

      const bin = new Uint8Array([0, 1, 2, 13, 10, 255])
      await client.set(`${p}bin`, bin)
      assert.deepEqual(await client.getBytes(`${p}bin`), bin)

      await client.mSet([
        [`${p}m1`, 'a'],
        [`${p}m2`, 'b'],
      ])
      assert.deepEqual(await client.mGet([`${p}m1`, `${p}m2`, `${p}missing`]), [
        'a',
        'b',
        null,
      ])

      assert.equal(await client.incr(`${p}num`), 1)
      assert.equal(await client.incrBy(`${p}num`, 9), 10)
      assert.equal(await client.decr(`${p}num`), 9)
      assert.equal(await client.incrByBigInt(`${p}big`, 100n), 100n)
      assert.equal(await client.incrByFloat(`${p}flt`, 1.5), 1.5)

      await client.setBit(`${p}bits`, 7, 1)
      assert.equal(await client.getBit(`${p}bits`, 7), 1)
      assert.equal(await client.bitCount(`${p}bits`), 1)

      // Keys & Server
      assert.equal(await client.exists([`${p}str`, `${p}m1`]), 2)
      assert.equal(await client.type(`${p}str`), 'string')
      assert.equal(await client.expire(`${p}m1`, 120), true)
      assert.equal((await client.ttl(`${p}m1`)) > 0, true)
      assert.equal(await client.persist(`${p}m1`), true)
      assert.equal(await client.copy(`${p}m1`, `${p}m1copy`), true)
      const dumped = await client.dump(`${p}m1copy`)
      assert.notEqual(dumped, null)
      if (dumped !== null) {
        await client.restore(`${p}m1restored`, 0, dumped, { replace: true })
        assert.equal(await client.get(`${p}m1restored`), 'a')
      }
      await client.rename(`${p}m1copy`, `${p}m1renamed`)
      assert.equal(await client.echo('echo-ok'), 'echo-ok')
      assert.equal((await client.dbSize()) >= 1, true)
      assert.equal((await client.time()).seconds > 0, true)
      assert.equal((await client.role()).kind, 'master')
      assert.equal((await client.clientId()) > 0, true)

      // scanIter
      const scanned: string[] = []
      for await (const k of client.scanIter({ match: `${p}*`, count: 50 })) {
        scanned.push(k)
      }
      assert.equal(scanned.includes(`${p}str`), true)
      assert.equal(scanned.includes(`${p}m1renamed`), true)

      // Hashes (including Redis 7.4 HEXPIRE / HTTL)
      await client.hSet(`${p}hash`, [
        ['f1', 'v1'],
        ['f2', '10'],
      ])
      assert.equal(await client.hGet(`${p}hash`, 'f1'), 'v1')
      assert.equal(await client.hSetNx(`${p}hash`, 'f1', 'nope'), false)
      assert.equal(await client.hIncrBy(`${p}hash`, 'f2', 5), 15)
      assert.equal(await client.hExists(`${p}hash`, 'f1'), true)
      assert.equal(await client.hLen(`${p}hash`), 2)
      const hAll = await client.hGetAll(`${p}hash`)
      assert.equal(hAll.get('f1'), 'v1')
      assert.equal(hAll.get('f2'), '15')
      const hexp = await client.hExpire(`${p}hash`, 60, ['f1'])
      assert.equal(hexp[0], 1)
      const httl = await client.hTtl(`${p}hash`, ['f1'])
      assert.equal((httl[0] ?? 0) > 0, true)
      assert.equal(await client.hDel(`${p}hash`, ['f1']), 1)

      // Lists
      assert.equal(await client.rPush(`${p}list`, ['a', 'b', 'c']), 3)
      assert.equal(await client.lPush(`${p}list`, ['z']), 4)
      assert.deepEqual(await client.lRange(`${p}list`, 0, -1), [
        'z',
        'a',
        'b',
        'c',
      ])
      assert.equal(await client.lIndex(`${p}list`, 1), 'a')
      await client.lSet(`${p}list`, 1, 'A')
      assert.equal(await client.lPop(`${p}list`), 'z')
      assert.equal(await client.rPop(`${p}list`), 'c')
      assert.equal(
        await client.lMove(`${p}list`, `${p}list2`, 'LEFT', 'RIGHT'),
        'A',
      )
      assert.equal(await client.lLen(`${p}list2`), 1)

      // Sets
      assert.equal(await client.sAdd(`${p}s1`, ['a', 'b', 'c']), 3)
      assert.equal(await client.sAdd(`${p}s2`, ['b', 'c', 'd']), 3)
      assert.equal(await client.sIsMember(`${p}s1`, 'a'), true)
      assert.deepEqual(await client.sMIsMember(`${p}s1`, ['a', 'z']), [
        true,
        false,
      ])
      assert.equal(await client.sCard(`${p}s1`), 3)
      assert.deepEqual(await client.sInter([`${p}s1`, `${p}s2`]), new Set(['b', 'c']))
      assert.deepEqual(await client.sDiff([`${p}s1`, `${p}s2`]), new Set(['a']))
      assert.equal((await client.sUnion([`${p}s1`, `${p}s2`])).size, 4)
      assert.equal(await client.sRem(`${p}s1`, ['a']), 1)

      // Sorted Sets
      assert.equal(
        await client.zAdd(`${p}z`, [
          { member: 'alice', score: 10 },
          { member: 'bob', score: 20 },
          { member: 'carol', score: 30 },
        ]),
        3,
      )
      assert.equal(await client.zScore(`${p}z`, 'bob'), 20)
      assert.equal(await client.zRank(`${p}z`, 'bob'), 1)
      assert.equal(await client.zRevRank(`${p}z`, 'bob'), 1)
      assert.equal(await client.zCard(`${p}z`), 3)
      assert.equal(await client.zCount(`${p}z`, 10, 25), 2)
      assert.equal(await client.zIncrBy(`${p}z`, 5, 'alice'), 15)
      assert.deepEqual(await client.zRange(`${p}z`, 0, -1), [
        'alice',
        'bob',
        'carol',
      ])
      const withScores = await client.zRangeWithScores(`${p}z`, 0, 1)
      assert.deepEqual(withScores, [
        { member: 'alice', score: 15 },
        { member: 'bob', score: 20 },
      ])
      const popped = await client.zPopMin(`${p}z`, 1)
      assert.equal(popped[0]?.member, 'alice')

      // Streams
      const sid = await client.xAdd(`${p}stream`, [
        ['event', 'signup'],
        ['user', 'u1'],
      ])
      assert.notEqual(sid, null)
      assert.equal(await client.xLen(`${p}stream`), 1)
      const sRange = await client.xRange(`${p}stream`, '-', '+')
      assert.equal(sRange.length, 1)
      assert.equal(sRange[0]?.fields.get('event'), 'signup')
      const sRead = await client.xRead([{ key: `${p}stream`, id: '0-0' }])
      assert.equal(sRead.length, 1)
      assert.equal(sRead[0]?.entries.length, 1)
      await client.xGroupCreate(`${p}stream`, 'g1', '0', { mkStream: true })
      const grpRead = await client.xReadGroup('g1', 'c1', [
        { key: `${p}stream`, id: '>' },
      ])
      assert.equal(grpRead.length, 1)
      if (sid !== null) {
        assert.equal(await client.xAck(`${p}stream`, 'g1', [sid]), 1)
        assert.equal(await client.xDel(`${p}stream`, [sid]), 1)
      }
      assert.equal(await client.xGroupDestroy(`${p}stream`, 'g1'), true)

      // Geo & HyperLogLog
      assert.equal(
        await client.geoAdd(`${p}geo`, [
          { longitude: 13.361389, latitude: 38.115556, member: 'Palermo' },
          { longitude: 15.087269, latitude: 37.502669, member: 'Catania' },
        ]),
        2,
      )
      const distKm = await client.geoDist(`${p}geo`, 'Palermo', 'Catania', 'km')
      assert.equal(distKm !== null && distKm > 160 && distKm < 170, true)
      const nearby = await client.geoSearch(`${p}geo`, {
        from: { kind: 'member', member: 'Palermo' },
        by: { kind: 'radius', radius: 200, unit: 'km' },
        sort: 'ASC',
      })
      assert.deepEqual(nearby, ['Palermo', 'Catania'])

      assert.equal(await client.pfAdd(`${p}hll1`, ['a', 'b', 'c']), true)
      assert.equal(await client.pfAdd(`${p}hll2`, ['c', 'd', 'e']), true)
      await client.pfMerge(`${p}hllMerged`, [`${p}hll1`, `${p}hll2`])
      assert.equal(await client.pfCount([`${p}hllMerged`]), 5)

      await client.unlink([
        `${p}str`,
        `${p}bin`,
        `${p}m1`,
        `${p}m2`,
        `${p}m1renamed`,
        `${p}m1restored`,
        `${p}num`,
        `${p}big`,
        `${p}flt`,
        `${p}bits`,
        `${p}hash`,
        `${p}list`,
        `${p}list2`,
        `${p}s1`,
        `${p}s2`,
        `${p}z`,
        `${p}stream`,
        `${p}geo`,
        `${p}hll1`,
        `${p}hll2`,
        `${p}hllMerged`,
      ])
    } finally {
      await client.close()
    }
  })

  it('supports pipeline(), multi() with WRONGTYPE + WATCH abort, defineScript(), and AbortSignal', async () => {
    const client = makeClient(3)
    const p = keyPrefix('tx')
    try {
      await client.connect()

      // pipeline()
      const pipeRes = await client
        .pipeline()
        .set(`${p}k1`, 'v1')
        .incr(`${p}cnt`)
        .get(`${p}k1`)
        .exec()
      assert.equal(pipeRes.length, 3)
      assert.deepEqual(pipeRes[0], { kind: 'ok', value: true })
      assert.deepEqual(pipeRes[1], { kind: 'ok', value: 1 })
      assert.deepEqual(pipeRes[2], { kind: 'ok', value: 'v1' })

      // multi() normal + runtime WRONGTYPE (4001) in slot
      const multiRes = await client
        .multi()
        .set(`${p}str`, 'hello')
        .lPush(`${p}str`, ['bad'])
        .get(`${p}str`)
        .exec()
      assert.equal(multiRes.kind, 'ok')
      if (multiRes.kind === 'ok') {
        assert.deepEqual(multiRes.results[0], { kind: 'ok', value: true })
        const slot1 = multiRes.results[1]
        assert.equal(slot1?.kind, 'err')
        if (slot1?.kind === 'err') {
          assert.equal(slot1.error instanceof RedisReplyError, true)
          assert.equal(slot1.error.code, ERR_WRONGTYPE)
        }
        assert.deepEqual(multiRes.results[2], { kind: 'ok', value: 'hello' })
      }

      // WATCH conflict returns { kind: 'aborted' }
      const dedicated = new DedicatedRedisClient({
        host: HOST,
        port: PORT,
        ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
        protocol: 3,
        reconnect: false,
      })
      try {
        await dedicated.connect()
        await client.set(`${p}watched`, 'initial')
        const watchTx = await dedicated.watch([`${p}watched`], async (c) => {
          // Concurrent modification from another client invalidates WATCH
          await client.set(`${p}watched`, 'modified-concurrently')
          return c.multi().set(`${p}watched`, 'tx-write').exec()
        })
        assert.deepEqual(watchTx, { kind: 'aborted' })
        assert.equal(await client.get(`${p}watched`), 'modified-concurrently')
      } finally {
        await dedicated.close()
      }

      // defineScript: EVALSHA -> NOSCRIPT -> EVAL fallback + EVALSHA_RO
      await client.scriptFlush('SYNC')
      const writeScript = defineScript({
        source:
          'redis.call("SET", KEYS[1], ARGV[1]); return redis.call("INCR", KEYS[2])',
        access: 'write',
        decode: decodeInt,
      })
      const r1 = await client.runScript(
        writeScript,
        [`${p}sc1`, `${p}sc2`],
        ['loaded'],
      )
      assert.equal(r1, 1)
      const r2 = await client.runScript(
        writeScript,
        [`${p}sc1`, `${p}sc2`],
        ['cached'],
      )
      assert.equal(r2, 2)

      const roScript = defineScript({
        source: 'return redis.call("GET", KEYS[1])',
        access: 'read',
        decode: decodeNullableString,
      })
      assert.equal(await client.runScript(roScript, [`${p}sc1`], []), 'cached')

      // AbortSignal cancellation (pre-aborted + mid-flight blocking abort)
      const preAc = new AbortController()
      preAc.abort(new Error('pre-aborted'))
      await assert.rejects(
        () => client.ping(undefined, { signal: preAc.signal }),
        (err: unknown) => err instanceof Error && err.name === 'AbortError',
      )

      const blockClient = new DedicatedRedisClient({
        host: HOST,
        port: PORT,
        ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
        protocol: 3,
        reconnect: false,
      })
      try {
        await blockClient.connect()
        const midAc = new AbortController()
        setTimeout(() => {
          midAc.abort(new Error('cancel-mid-flight'))
        }, 80)
        await assert.rejects(
          () => blockClient.bLPop([`${p}empty-block`], 5, { signal: midAc.signal }),
          (err: unknown) => err instanceof Error && err.name === 'AbortError',
        )
      } finally {
        await blockClient.close()
      }

      await client.del([
        `${p}k1`,
        `${p}cnt`,
        `${p}str`,
        `${p}watched`,
        `${p}sc1`,
        `${p}sc2`,
      ])
    } finally {
      await client.close()
    }
  })

  it('exercises RedisSubscriber (subscribe/pSubscribe/sSubscribe/messages/ping in RESP2 & RESP3) and RESP3 tracking', async () => {
    const pub = makeClient(3)
    const p = keyPrefix('pubsub')
    try {
      await pub.connect()

      const protocols: readonly (2 | 3)[] = [2, 3]
      for (let pi = 0; pi < protocols.length; pi += 1) {
        const proto = protocols[pi]
        if (proto === undefined) {
          continue
        }
        const subClient = makeClient(proto)
        const sub = subClient.duplicateSubscriber()
        try {
          await sub.connect()
          assert.equal(sub.negotiatedProtocol, proto)
          await sub.subscribe(`${p}ch`)
          await sub.pSubscribe(`${p}pat:*`)
          await sub.sSubscribe(`${p}shard`)

          assert.equal(await sub.ping('alive'), 'alive')

          const ac = new AbortController()
          const received: PubSubMessage[] = []
          const consumer = (async (): Promise<void> => {
            for await (const msg of sub.messages({ signal: ac.signal })) {
              received.push(msg)
              if (received.length >= 3) {
                ac.abort()
              }
            }
          })()

          await pub.raw('PUBLISH', `${p}ch`, 'm1')
          await pub.raw('PUBLISH', `${p}pat:a`, 'm2')
          await pub.raw('SPUBLISH', `${p}shard`, 'm3')
          await consumer

          assert.equal(
            received.some(
              (m) => m.kind === 'message' && m.channel === `${p}ch` && m.payload === 'm1',
            ),
            true,
          )
          assert.equal(
            received.some(
              (m) =>
                m.kind === 'pmessage' &&
                m.pattern === `${p}pat:*` &&
                m.payload === 'm2',
            ),
            true,
          )
          assert.equal(
            received.some(
              (m) => m.kind === 'smessage' && m.channel === `${p}shard` && m.payload === 'm3',
            ),
            true,
          )
        } finally {
          await sub.close()
          await subClient.close()
        }
      }

      // RESP3 client-side tracking invalidations
      const tracked = makeClient(3)
      try {
        await tracked.connect()
        const invalidated: string[] = []
        await tracked.enableTracking({
          mode: 'default',
          onInvalidate: (keys) => {
            if (keys !== null) {
              for (let i = 0; i < keys.length; i += 1) {
                const k = keys[i]
                if (k !== undefined) {
                  invalidated.push(k)
                }
              }
            }
          },
        })
        await pub.set(`${p}tracked`, 'v1')
        assert.equal(await tracked.get(`${p}tracked`), 'v1')
        await pub.set(`${p}tracked`, 'v2')

        for (let i = 0; i < 20 && !invalidated.includes(`${p}tracked`); i += 1) {
          await waitMs(25)
        }
        assert.equal(invalidated.includes(`${p}tracked`), true)
        await tracked.disableTracking()
      } finally {
        await tracked.close()
      }

      await pub.del([`${p}tracked`])
    } finally {
      await pub.close()
    }
  })

  it('exercises RedisPool & DedicatedRedisClient (bLPop grace timeout + wakeup, xReadBlock, watch taint-on-throw, idle shrink)', async () => {
    const pusher = makeClient(3)
    const pool = new RedisPool({
      host: HOST,
      port: PORT,
      ...(REDIS_PASSWORD !== undefined ? { password: REDIS_PASSWORD } : {}),
      protocol: 3,
      min: 1,
      max: 4,
      idleTimeoutMs: 150,
      blockingTimeoutGraceMs: 2_000,
      commandTimeoutMs: 500,
      reconnect: false,
    })
    const p = keyPrefix('pool')
    try {
      await pusher.connect()

      // 1. bLPop server timeout (1s) exceeds commandTimeoutMs (500ms) -> grace window prevents client timeout
      const timedOut = await pool.bLPop([`${p}empty-list`], 1)
      assert.equal(timedOut, null)

      // 2. bLPop immediate wakeup
      const popPromise = pool.bLPop([`${p}wake-list`], 5)
      await waitMs(50)
      await pusher.rPush(`${p}wake-list`, ['payload-1'])
      const popped = await popPromise
      assert.deepEqual(popped, { key: `${p}wake-list`, value: 'payload-1' })

      // 3. xReadBlock wakeup
      const xReadPromise = pool.xReadBlock(
        [{ key: `${p}block-stream`, id: '$' }],
        { blockMs: 3_000 },
      )
      await waitMs(50)
      await pusher.xAdd(`${p}block-stream`, [['k', 'v']])
      const streamRes = await xReadPromise
      assert.equal(streamRes.length, 1)
      assert.equal(streamRes[0]?.entries[0]?.fields.get('k'), 'v')

      // 4. watch() taint-on-throw discards socket instead of returning it to idle pool
      await assert.rejects(
        () =>
          pool.watch([`${p}watch-err`], async () => {
            throw new Error('intentional watch error')
          }),
        { message: 'intentional watch error' },
      )

      // 5. Idle shrink back to min (1) after bursting to 3 concurrent connections
      await Promise.all([
        pool.use((c) => c.ping()),
        pool.use((c) => c.ping()),
        pool.use((c) => c.ping()),
      ])
      assert.equal(pool.size >= 1, true)
      await waitMs(350)
      assert.equal(pool.idleCount <= 1, true)

      await pusher.del([`${p}wake-list`, `${p}block-stream`])
    } finally {
      await pool.close()
      await pusher.close()
    }
  })
})
