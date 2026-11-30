import { readFileSync } from '@hyperts/sys/fs'
import { env, exit } from '@hyperts/sys/process'

import {
  ERR_WRONGTYPE,
  RedisClient,
  RedisPool,
  RedisReplyError,
  decodeInt,
  decodeNullableString,
  defineScript,
  type PubSubMessage,
} from '../../src/index.ts'

function assertTrue(condition: boolean, message: string): void {
  if (!condition) {
    throw new Error(`Assertion failed: ${message}`)
  }
}

function assertEq<T>(actual: T, expected: T, message: string): void {
  if (actual !== expected) {
    throw new Error(
      `Assertion failed (${message}): expected ${String(expected)}, got ${String(actual)}`,
    )
  }
}

function assertBytesEq(
  actual: Uint8Array | null,
  expected: Uint8Array,
  message: string,
): void {
  if (actual === null) {
    throw new Error(`Assertion failed (${message}): got null`)
  }
  assertEq(actual.byteLength, expected.byteLength, `${message} length`)
  for (let i = 0; i < expected.byteLength; i += 1) {
    assertEq(actual[i], expected[i], `${message}[${i}]`)
  }
}

function parsePort(raw: string | undefined, fallback: number): number {
  if (raw === undefined) {
    return fallback
  }
  const n = Number(raw)
  return Number.isInteger(n) && n > 0 ? n : fallback
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

async function main(): Promise<void> {
  const host = env['REDIS_HOST'] ?? '127.0.0.1'
  const port = parsePort(env['REDIS_PORT'], 16379)
  const tlsPort = parsePort(env['REDIS_TLS_PORT'], 16380)
  const password = env['REDIS_PASSWORD']
  const aclUser = env['REDIS_ACL_USER']
  const aclPass = env['REDIS_ACL_PASS']
  const caFile = env['REDIS_CA_FILE']
  const clientCertFile = env['REDIS_CLIENT_CERT_FILE']
  const clientKeyFile = env['REDIS_CLIENT_KEY_FILE']

  const makeClient = (protocol: 2 | 3 = 3): RedisClient =>
    new RedisClient({
      host,
      port,
      ...(password !== undefined ? { password } : {}),
      protocol,
      reconnect: false,
    })

  const prefix = `native:smoke:${Date.now()}:`

  // 1. RESP3 HELLO 3 + forced RESP2 + ACL user auth
  const c3 = makeClient(3)
  try {
    await c3.connect()
    assertEq(c3.negotiatedProtocol, 3, 'RESP3 negotiatedProtocol')
    assertEq(await c3.ping(), 'PONG', 'RESP3 PING')
    assertEq(await c3.ping('hello'), 'hello', 'RESP3 PING echo')
  } finally {
    await c3.close()
  }

  const c2 = makeClient(2)
  try {
    await c2.connect()
    assertEq(c2.negotiatedProtocol, 2, 'RESP2 negotiatedProtocol')
    assertEq(await c2.ping(), 'PONG', 'RESP2 PING')
  } finally {
    await c2.close()
  }

  if (aclUser !== undefined && aclPass !== undefined) {
    const aclClient = new RedisClient({
      host,
      port,
      username: aclUser,
      password: aclPass,
      protocol: 3,
      reconnect: false,
    })
    try {
      await aclClient.connect()
      assertEq(await aclClient.aclWhoAmI(), aclUser, 'ACL WHOAMI')
    } finally {
      await aclClient.close()
    }
  }

  // 2. TLS + mTLS connection
  if (
    caFile !== undefined &&
    clientCertFile !== undefined &&
    clientKeyFile !== undefined
  ) {
    const tlsClient = new RedisClient({
      host: 'localhost',
      port: tlsPort,
      ...(password !== undefined ? { password } : {}),
      tls: {
        ca: readFileSync(caFile),
        cert: readFileSync(clientCertFile),
        key: readFileSync(clientKeyFile),
        rejectUnauthorized: true,
      },
      protocol: 3,
      reconnect: false,
    })
    try {
      await tlsClient.connect()
      assertEq(await tlsClient.ping(), 'PONG', 'TLS+mTLS PING')
    } finally {
      await tlsClient.close()
    }
  }

  // 3. Typed command families + 4. pipeline/multi + 5. defineScript
  const client = makeClient(3)
  try {
    await client.connect()

    // Strings
    assertEq(
      await client.set(`${prefix}str`, 'hello', {
        ttl: { kind: 'ex', value: 60 },
        condition: 'nx',
      }),
      true,
      'SET NX EX',
    )
    assertEq(await client.get(`${prefix}str`), 'hello', 'GET string')

    const bin = new Uint8Array([0, 1, 2, 13, 10, 255])
    await client.set(`${prefix}bin`, bin)
    assertBytesEq(await client.getBytes(`${prefix}bin`), bin, 'GET bytes')

    assertEq(await client.incr(`${prefix}num`), 1, 'INCR 1')
    assertEq(await client.incr(`${prefix}num`), 2, 'INCR 2')

    const mgetRes = await client.mGet([
      `${prefix}str`,
      `${prefix}num`,
      `${prefix}missing`,
    ])
    assertEq(mgetRes.length, 3, 'MGET length')
    assertEq(mgetRes[0], 'hello', 'MGET[0]')
    assertEq(mgetRes[1], '2', 'MGET[1]')
    assertEq(mgetRes[2], null, 'MGET[2]')

    // Hashes
    await client.hSet(`${prefix}hash`, [
      ['f1', 'v1'],
      ['f2', 'v2'],
    ])
    const hashAll = await client.hGetAll(`${prefix}hash`)
    assertEq(hashAll.size, 2, 'HGETALL size')
    assertEq(hashAll.get('f1'), 'v1', 'HGETALL f1')
    assertEq(hashAll.get('f2'), 'v2', 'HGETALL f2')

    // Lists
    assertEq(await client.rPush(`${prefix}list`, ['a', 'b', 'c']), 3, 'RPUSH')
    const lrange = await client.lRange(`${prefix}list`, 0, -1)
    assertEq(lrange.length, 3, 'LRANGE length')
    assertEq(lrange[0], 'a', 'LRANGE[0]')
    assertEq(lrange[1], 'b', 'LRANGE[1]')
    assertEq(lrange[2], 'c', 'LRANGE[2]')
    assertEq(await client.lPop(`${prefix}list`), 'a', 'LPOP')

    // Sets
    assertEq(await client.sAdd(`${prefix}set`, ['x', 'y', 'z']), 3, 'SADD')
    const members = await client.sMembers(`${prefix}set`)
    assertEq(members.size, 3, 'SMEMBERS size')
    assertTrue(members.has('x') && members.has('y') && members.has('z'), 'SMEMBERS values')

    // Sorted Sets
    assertEq(
      await client.zAdd(`${prefix}zset`, [
        { member: 'alice', score: 10 },
        { member: 'bob', score: 20 },
      ]),
      2,
      'ZADD',
    )
    const zrange = await client.zRangeWithScores(`${prefix}zset`, 0, -1)
    assertEq(zrange.length, 2, 'ZRANGE WITHSCORES length')
    assertEq(zrange[0]?.member, 'alice', 'ZRANGE[0].member')
    assertEq(zrange[0]?.score, 10, 'ZRANGE[0].score')
    assertEq(zrange[1]?.member, 'bob', 'ZRANGE[1].member')
    assertEq(zrange[1]?.score, 20, 'ZRANGE[1].score')

    // Streams
    const streamId = await client.xAdd(`${prefix}stream`, [
      ['event', 'login'],
      ['user', 'u42'],
    ])
    assertTrue(streamId !== null, 'XADD id non-null')
    const entries = await client.xRange(`${prefix}stream`, '-', '+')
    assertEq(entries.length, 1, 'XRANGE length')
    assertEq(entries[0]?.fields.get('event'), 'login', 'XRANGE event')
    assertEq(entries[0]?.fields.get('user'), 'u42', 'XRANGE user')

    // HyperLogLog
    assertEq(await client.pfAdd(`${prefix}hll`, ['a', 'b', 'c', 'a']), true, 'PFADD')
    assertEq(await client.pfCount([`${prefix}hll`]), 3, 'PFCOUNT')

    // 4. pipeline() (10 commands in one batch)
    const pipe = client.pipeline()
    for (let i = 0; i < 5; i += 1) {
      pipe.set(`${prefix}p:${i}`, `val-${i}`)
    }
    for (let i = 0; i < 4; i += 1) {
      pipe.get(`${prefix}p:${i}`)
    }
    pipe.incr(`${prefix}p:cnt`)
    const pipeResults = await pipe.exec()
    assertEq(pipeResults.length, 10, 'pipeline length')
    for (let i = 0; i < 5; i += 1) {
      const slot = pipeResults[i]
      assertTrue(slot !== undefined && slot.kind === 'ok' && slot.value === true, `pipeline set[${i}]`)
    }
    for (let i = 0; i < 4; i += 1) {
      const slot = pipeResults[5 + i]
      assertTrue(
        slot !== undefined && slot.kind === 'ok' && slot.value === `val-${i}`,
        `pipeline get[${i}]`,
      )
    }
    const cntSlot = pipeResults[9]
    assertTrue(cntSlot !== undefined && cntSlot.kind === 'ok' && cntSlot.value === 1, 'pipeline incr')

    // multi() with runtime WRONGTYPE (4001)
    const multiRes = await client
      .multi()
      .set(`${prefix}txstr`, 'scalar')
      .lPush(`${prefix}txstr`, ['bad'])
      .get(`${prefix}txstr`)
      .exec()
    assertEq(multiRes.kind, 'ok', 'multi kind ok')
    if (multiRes.kind === 'ok') {
      assertEq(multiRes.results.length, 3, 'multi results length')
      const r0 = multiRes.results[0]
      const r1 = multiRes.results[1]
      const r2 = multiRes.results[2]
      assertTrue(r0 !== undefined && r0.kind === 'ok' && r0.value === true, 'multi[0]')
      assertTrue(r1 !== undefined && r1.kind === 'err', 'multi[1] is err')
      if (r1 !== undefined && r1.kind === 'err') {
        assertTrue(r1.error instanceof RedisReplyError, 'multi[1] RedisReplyError')
        assertEq(r1.error.code, ERR_WRONGTYPE, 'multi[1] ERR_WRONGTYPE (4001)')
      }
      assertTrue(r2 !== undefined && r2.kind === 'ok' && r2.value === 'scalar', 'multi[2]')
    }

    // 5. defineScript (EVALSHA -> NOSCRIPT -> EVAL + cached EVALSHA)
    await client.scriptFlush('SYNC')
    const script = defineScript({
      source: 'redis.call("SET", KEYS[1], ARGV[1]); return redis.call("INCR", KEYS[2])',
      access: 'write',
      decode: decodeInt,
    })
    assertEq(
      await client.runScript(script, [`${prefix}sc1`, `${prefix}sc2`], ['first']),
      1,
      'defineScript first run (NOSCRIPT fallback)',
    )
    assertEq(
      await client.runScript(script, [`${prefix}sc1`, `${prefix}sc2`], ['second']),
      2,
      'defineScript cached EVALSHA',
    )
    const roScript = defineScript({
      source: 'return redis.call("GET", KEYS[1])',
      access: 'read',
      decode: decodeNullableString,
    })
    assertEq(
      await client.runScript(roScript, [`${prefix}sc1`], []),
      'second',
      'defineScript read-only',
    )

    // 6. RedisSubscriber (subscribe + publish + messages() async generator)
    const sub = client.duplicateSubscriber()
    try {
      await sub.connect()
      await sub.subscribe(`${prefix}ch`)
      const ac = new AbortController()
      const received: PubSubMessage[] = []
      const consumer = (async (): Promise<void> => {
        for await (const msg of sub.messages({ signal: ac.signal })) {
          received.push(msg)
          if (received.length >= 2) {
            ac.abort()
          }
        }
      })()

      await client.raw('PUBLISH', `${prefix}ch`, 'hello-1')
      await client.raw('PUBLISH', `${prefix}ch`, 'hello-2')
      await consumer

      assertEq(received.length, 2, 'PubSub received count')
      const m0 = received[0]
      const m1 = received[1]
      assertTrue(
        m0 !== undefined &&
          m0.kind === 'message' &&
          m0.channel === `${prefix}ch` &&
          m0.payload === 'hello-1',
        'PubSub msg[0]',
      )
      assertTrue(
        m1 !== undefined &&
          m1.kind === 'message' &&
          m1.channel === `${prefix}ch` &&
          m1.payload === 'hello-2',
        'PubSub msg[1]',
      )
    } finally {
      await sub.close()
    }

    // 7. RESP3 enableTracking invalidation delivery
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
      await client.set(`${prefix}tracked`, 'v1')
      assertEq(await tracked.get(`${prefix}tracked`), 'v1', 'tracked GET v1')
      await client.set(`${prefix}tracked`, 'v2')

      for (let i = 0; i < 40 && !invalidated.includes(`${prefix}tracked`); i += 1) {
        await waitMs(25)
      }
      assertTrue(invalidated.includes(`${prefix}tracked`), 'RESP3 tracking invalidation')
      await tracked.disableTracking()
    } finally {
      await tracked.close()
    }

    // 8. RedisPool (use<T>, bLPop immediate wakeup, watch clean UNWATCH)
    const pool = new RedisPool({
      host,
      port,
      ...(password !== undefined ? { password } : {}),
      protocol: 3,
      min: 1,
      max: 4,
      reconnect: false,
    })
    try {
      const pong = await pool.use<string>((c) => c.ping())
      assertEq(pong, 'PONG', 'pool.use<string> PING')

      const popPromise = pool.bLPop([`${prefix}wake`], 5)
      await waitMs(50)
      await client.rPush(`${prefix}wake`, ['woken'])
      const popped = await popPromise
      assertTrue(
        popped !== null &&
          popped.key === `${prefix}wake` &&
          popped.value === 'woken',
        'pool.bLPop wakeup',
      )

      await client.set(`${prefix}watch`, 'before')
      const watchResult = await pool.watch([`${prefix}watch`], async (c) => {
        const cur = await c.get(`${prefix}watch`)
        assertEq(cur, 'before', 'pool.watch read')
        return c.multi().set(`${prefix}watch`, 'after').exec()
      })
      assertEq(watchResult.kind, 'ok', 'pool.watch committed')
      assertEq(await client.get(`${prefix}watch`), 'after', 'pool.watch updated value')

      // Clean UNWATCH path (returning without calling multi().exec())
      const cleanUnwatch = await pool.watch([`${prefix}watch`], async (c) => {
        const cur = await c.get(`${prefix}watch`)
        return cur
      })
      assertEq(cleanUnwatch, 'after', 'pool.watch clean UNWATCH')
      assertEq(await pool.use<string>((c) => c.ping()), 'PONG', 'pool healthy after UNWATCH')
    } finally {
      await pool.close()
    }

    await client.del([
      `${prefix}str`,
      `${prefix}bin`,
      `${prefix}num`,
      `${prefix}hash`,
      `${prefix}list`,
      `${prefix}set`,
      `${prefix}zset`,
      `${prefix}stream`,
      `${prefix}hll`,
      `${prefix}p:0`,
      `${prefix}p:1`,
      `${prefix}p:2`,
      `${prefix}p:3`,
      `${prefix}p:4`,
      `${prefix}p:cnt`,
      `${prefix}txstr`,
      `${prefix}sc1`,
      `${prefix}sc2`,
      `${prefix}tracked`,
      `${prefix}wake`,
      `${prefix}watch`,
    ])
  } finally {
    await client.close()
  }

  console.log('hyper-redis native smoke: ALL PASS')
  exit(0)
}

main().catch((err: unknown) => {
  console.error(err)
  exit(1)
})
