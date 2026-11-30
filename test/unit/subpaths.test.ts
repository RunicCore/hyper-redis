import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import { Module, start } from '@hyperts/di'
import { PLAN_VERSION, type PlanOf } from '@hyperts/schema'
import { build, freeze } from '@hyperts/threads'

import { RedisClient } from '../../src/client/client.ts'
import { RedisCluster } from '../../src/cluster/cluster.ts'
import type {
  CommandCallOptions,
  RedisKey,
  SetOptions,
} from '../../src/commands/types.ts'
import {
  REDIS_CLIENT,
  REDIS_POOL,
  RedisModule,
} from '../../src/di.ts'
import {
  ERR_CLIENT_CLOSED,
  ERR_SCHEMA_DECODE,
  ERR_SCHEMA_ENCODE,
  ERR_SCHEMA_JSON,
  RedisConnectionError,
  RedisSchemaError,
} from '../../src/errors.ts'
import { RedisPool } from '../../src/pool/pool.ts'
import {
  RedisClusterRealmHandle,
  RedisRealmHandle,
  RedisSentinelRealmHandle,
  realmConfigToRedisConfig,
  type RealmRedisClusterConfig,
  type RealmRedisConfig,
  type RealmRedisSentinelConfig,
} from '../../src/realms.ts'
import type { RespArg } from '../../src/resp/types.ts'
import {
  TypedRedisStore,
  typedStore,
  type RedisStringStore,
} from '../../src/schema.ts'
import { RedisSentinelClient } from '../../src/sentinel/sentinel.ts'

interface Session {
  readonly userId: string
  readonly expiresAt: number
}

const sessionPlan: PlanOf<Session> = {
  v: PLAN_VERSION,
  root: {
    k: 'object',
    fields: [
      { name: 'userId', plan: { k: 'string' } },
      { name: 'expiresAt', plan: { k: 'number' } },
    ],
  },
  defs: {},
}

function keyToString(key: RedisKey): string {
  if (typeof key === 'string') {
    return key
  }
  return new TextDecoder('utf-8').decode(key)
}

function argToString(val: RespArg): string {
  if (typeof val === 'string') {
    return val
  }
  if (typeof val === 'number' || typeof val === 'bigint') {
    return String(val)
  }
  return new TextDecoder('utf-8').decode(val)
}

class InMemoryStringStore implements RedisStringStore {
  readonly data: Map<string, string> = new Map<string, string>()
  lastSetOpts: SetOptions | undefined = undefined

  async get(key: RedisKey, _opts?: CommandCallOptions): Promise<string | null> {
    const val = this.data.get(keyToString(key))
    return val !== undefined ? val : null
  }

  async set(
    key: RedisKey,
    value: RespArg,
    setOpts?: SetOptions,
    _callOpts?: CommandCallOptions,
  ): Promise<boolean> {
    this.lastSetOpts = setOpts
    this.data.set(keyToString(key), argToString(value))
    return true
  }

  async mGet(
    keys: readonly RedisKey[],
    _opts?: CommandCallOptions,
  ): Promise<readonly (string | null)[]> {
    const out: (string | null)[] = []
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined) {
        const val = this.data.get(keyToString(k))
        out.push(val !== undefined ? val : null)
      }
    }
    return out
  }

  async del(
    keys: readonly RedisKey[],
    _opts?: CommandCallOptions,
  ): Promise<number> {
    let deleted = 0
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined && this.data.delete(keyToString(k))) {
        deleted += 1
      }
    }
    return deleted
  }
}

describe('hyper-redis/realms', () => {
  it('converts pure-data RealmRedisConfig to RedisConfig including TLS fields', () => {
    const plain = realmConfigToRedisConfig({
      host: '127.0.0.1',
      port: 6380,
      username: 'app',
      password: 'secret',
      db: 2,
      clientName: 'worker-1',
      protocol: 3,
      allowResp2Fallback: false,
      connectTimeoutMs: 2500,
      commandTimeoutMs: 1500,
      readOnly: true,
      offlineQueue: false,
      maxOfflineQueue: 500,
      autoPipelining: true,
      reconnect: false,
      maxReconnectAttempts: 5,
      drainTimeoutMs: 1000,
      tls: true,
    })

    assert.equal(plain.host, '127.0.0.1')
    assert.equal(plain.port, 6380)
    assert.equal(plain.username, 'app')
    assert.equal(plain.password, 'secret')
    assert.equal(plain.db, 2)
    assert.equal(plain.clientName, 'worker-1')
    assert.equal(plain.protocol, 3)
    assert.equal(plain.allowResp2Fallback, false)
    assert.equal(plain.connectTimeoutMs, 2500)
    assert.equal(plain.commandTimeoutMs, 1500)
    assert.equal(plain.readOnly, true)
    assert.equal(plain.offlineQueue, false)
    assert.equal(plain.maxOfflineQueue, 500)
    assert.equal(plain.autoPipelining, true)
    assert.equal(plain.reconnect, false)
    assert.equal(plain.maxReconnectAttempts, 5)
    assert.equal(plain.drainTimeoutMs, 1000)
    assert.equal(plain.tls, true)

    const mtls = realmConfigToRedisConfig({
      host: 'redis.internal',
      port: 6380,
      tlsCa: 'CA-PEM',
      tlsCert: 'CERT-PEM',
      tlsKey: 'KEY-PEM',
      tlsServername: 'redis.internal',
      tlsRejectUnauthorized: true,
    })

    assert.deepEqual(mtls.tls, {
      ca: 'CA-PEM',
      cert: 'CERT-PEM',
      key: 'KEY-PEM',
      servername: 'redis.internal',
      rejectUnauthorized: true,
    })

    const noTls = realmConfigToRedisConfig({
      url: 'rediss://127.0.0.1:6380',
      tls: false,
    })
    assert.equal(noTls.tls, false)
  })

  it('RedisRealmHandle creates client lazily, disposes cleanly, and rejects after close (1005)', async () => {
    const cfg = freeze(
      build(
        (): RealmRedisConfig => ({
          url: 'redis://127.0.0.1:6379',
          reconnect: false,
        }),
      ),
    )

    const handle = new RedisRealmHandle(cfg)
    assert.equal(handle.isClosed, false)

    const c1 = handle.client()
    const c2 = handle.client()
    assert.ok(c1 instanceof RedisClient)
    assert.equal(c1, c2)

    await handle.close()
    assert.equal(handle.isClosed, true)
    assert.equal(c1.status, 'closed')

    assert.throws(
      () => handle.client(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )

    // [Symbol.asyncDispose]() closes lazily-created client as well
    const handle2 = new RedisRealmHandle(cfg)
    const c3 = handle2.client()
    await handle2[Symbol.asyncDispose]()
    assert.equal(handle2.isClosed, true)
    assert.equal(c3.status, 'closed')
    assert.throws(
      () => handle2.client(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )
  })

  it('RedisSentinelRealmHandle creates sentinel client lazily and throws 1005 after close/asyncDispose', async () => {
    const cfg = freeze(
      build(
        (): RealmRedisSentinelConfig => ({
          sentinels: [{ host: '127.0.0.1', port: 26379 }],
          masterName: 'mymaster',
          readPreference: 'prefer-replica',
        }),
      ),
    )

    const handle = new RedisSentinelRealmHandle(cfg)
    assert.equal(handle.isClosed, false)

    const s1 = handle.client()
    const s2 = handle.client()
    assert.ok(s1 instanceof RedisSentinelClient)
    assert.equal(s1, s2)

    await handle.close()
    assert.equal(handle.isClosed, true)
    assert.throws(
      () => handle.client(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )

    const handle2 = new RedisSentinelRealmHandle(cfg)
    handle2.client()
    await handle2[Symbol.asyncDispose]()
    assert.equal(handle2.isClosed, true)
    assert.throws(
      () => handle2.client(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )
  })

  it('RedisClusterRealmHandle creates cluster lazily and throws 1005 after close/asyncDispose', async () => {
    const cfg = freeze(
      build(
        (): RealmRedisClusterConfig => ({
          rootNodes: [{ host: '127.0.0.1', port: 7000 }],
          scaleReads: 'replica',
          maxRedirections: 8,
        }),
      ),
    )

    const handle = new RedisClusterRealmHandle(cfg)
    assert.equal(handle.isClosed, false)

    const cl1 = handle.cluster()
    const cl2 = handle.cluster()
    assert.ok(cl1 instanceof RedisCluster)
    assert.equal(cl1, cl2)

    await handle.close()
    assert.equal(handle.isClosed, true)
    assert.throws(
      () => handle.cluster(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )

    const handle2 = new RedisClusterRealmHandle(cfg)
    handle2.cluster()
    await handle2[Symbol.asyncDispose]()
    assert.equal(handle2.isClosed, true)
    assert.throws(
      () => handle2.cluster(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )
  })
})

describe('hyper-redis/di', () => {
  it('RedisModule.forRoot registers REDIS_CLIENT and closes it on app.close()', async () => {
    class ClientAppModule {}
    Module({
      imports: [
        RedisModule.forRoot({
          host: '127.0.0.1',
          port: 6379,
          reconnect: false,
        }),
      ],
    })(ClientAppModule)

    const app = await start(ClientAppModule)
    const client = app.get<RedisClient>(REDIS_CLIENT)
    assert.ok(client instanceof RedisClient)
    assert.notEqual(client.status, 'closed')

    await app.close()
    assert.equal(client.status, 'closed')
  })

  it('RedisModule.forPool registers REDIS_POOL and closes it on app.close()', async () => {
    class PoolAppModule {}
    Module({
      imports: [
        RedisModule.forPool({
          host: '127.0.0.1',
          port: 6379,
          max: 4,
          reconnect: false,
        }),
      ],
    })(PoolAppModule)

    const app = await start(PoolAppModule)
    const pool = app.get<RedisPool>(REDIS_POOL)
    assert.ok(pool instanceof RedisPool)

    await app.close()
    await assert.rejects(
      () => pool.acquire(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )
  })
})

describe('hyper-redis/schema', () => {
  it('supports set, get, mGet, and del round-trip with key prefix', async () => {
    const backing = new InMemoryStringStore()
    const sessions = typedStore<Session>(
      backing,
      { prefix: 'sess:' },
      sessionPlan,
    )
    assert.ok(sessions instanceof TypedRedisStore)

    const s1: Session = { userId: 'u1', expiresAt: 1790000000 }
    const s2: Session = { userId: 'u2', expiresAt: 1790003600 }

    const ok1 = await sessions.set('a', s1, {
      ttl: { kind: 'ex', value: 3600 },
    })
    assert.equal(ok1, true)
    assert.deepEqual(backing.lastSetOpts, { ttl: { kind: 'ex', value: 3600 } })
    assert.equal(backing.data.has('sess:a'), true)

    await sessions.set('b', s2)

    assert.deepEqual(await sessions.get('a'), s1)
    assert.equal(await sessions.get('missing'), null)

    const batch = await sessions.mGet(['a', 'missing', 'b'])
    assert.deepEqual(batch, [s1, null, s2])
    assert.deepEqual(await sessions.mGet([]), [])

    const removed = await sessions.del(['a', 'missing'])
    assert.equal(removed, 1)
    assert.equal(await sessions.get('a'), null)
    assert.equal(await sessions.del([]), 0)
  })

  it('throws RedisSchemaError (6001) with non-empty issues on encode validation failure', async () => {
    const backing = new InMemoryStringStore()
    const sessions = typedStore<Session>(
      backing,
      { prefix: 'sess:' },
      sessionPlan,
    )

    await assert.rejects(
      () => sessions.set('bad', { userId: 'u1', expiresAt: Number.NaN }),
      (err: unknown) =>
        err instanceof RedisSchemaError &&
        err.code === ERR_SCHEMA_ENCODE &&
        err.issues.length > 0,
    )
    assert.equal(backing.data.size, 0)
  })

  it('throws RedisSchemaError (6002) when stored Redis value is corrupt JSON', async () => {
    const backing = new InMemoryStringStore()
    backing.data.set('sess:corrupt', '{not-valid-json')
    const sessions = typedStore<Session>(
      backing,
      { prefix: 'sess:' },
      sessionPlan,
    )

    await assert.rejects(
      () => sessions.get('corrupt'),
      (err: unknown) =>
        err instanceof RedisSchemaError && err.code === ERR_SCHEMA_JSON,
    )

    await assert.rejects(
      () => sessions.mGet(['corrupt']),
      (err: unknown) =>
        err instanceof RedisSchemaError && err.code === ERR_SCHEMA_JSON,
    )
  })

  it('throws RedisSchemaError (6003) with non-empty issues on decode schema mismatch', async () => {
    const backing = new InMemoryStringStore()
    backing.data.set(
      'sess:wrong',
      JSON.stringify({ userId: 12345, expiresAt: 'not-a-number' }),
    )
    const sessions = typedStore<Session>(
      backing,
      { prefix: 'sess:' },
      sessionPlan,
    )

    await assert.rejects(
      () => sessions.get('wrong'),
      (err: unknown) =>
        err instanceof RedisSchemaError &&
        err.code === ERR_SCHEMA_DECODE &&
        err.issues.length > 0,
    )

    await assert.rejects(
      () => sessions.mGet(['wrong']),
      (err: unknown) =>
        err instanceof RedisSchemaError &&
        err.code === ERR_SCHEMA_DECODE &&
        err.issues.length > 0,
    )
  })

  it('throws RedisSchemaError (6003) when plan is omitted in plain Node', () => {
    const backing = new InMemoryStringStore()
    assert.throws(
      () => typedStore<Session>(backing, { prefix: 'sess:' }),
      (err: unknown) =>
        err instanceof RedisSchemaError && err.code === ERR_SCHEMA_DECODE,
    )
  })
})
