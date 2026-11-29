import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import {
  formatEndpoint,
  parseRedisUrl,
  resolveRedisConfig,
} from '../../src/config.ts'
import {
  ERR_AUTH,
  ERR_BUSY_OR_LOADING,
  ERR_CONNECT_FAILED,
  ERR_CONNECT_TIMEOUT,
  ERR_CROSSSLOT,
  ERR_EXECABORT,
  ERR_INVALID_CONFIG,
  ERR_INVALID_PREFIX,
  ERR_NOSCRIPT,
  ERR_NO_HEALTHY_NODE,
  ERR_READONLY,
  ERR_SCHEMA_DECODE,
  ERR_SERVER_GENERIC,
  ERR_STREAM_GROUP,
  ERR_WRONGTYPE,
  RedisClusterError,
  RedisConnectionError,
  RedisError,
  RedisProtocolError,
  RedisReplyError,
  RedisSchemaError,
  RedisTimeoutError,
  classifyReplyErrorCode,
  makeReplyError,
  splitRespError,
} from '../../src/errors.ts'

function buildUrl(scheme: string, auth: string, rest: string): string {
  return `${scheme}://${auth}@${rest}`
}

describe('errors', () => {
  it('constructs error hierarchy with numeric codes and metadata', () => {
    const base = new RedisError(ERR_CONNECT_FAILED, 'base')
    assert.equal(base.name, 'RedisError')
    assert.equal(base.code, 1001)
    assert.equal(base instanceof Error, true)

    const cause = new Error('ECONNREFUSED')
    const conn = new RedisConnectionError(
      ERR_CONNECT_FAILED,
      'failed',
      'tcp://127.0.0.1:6379',
      { cause },
    )
    assert.equal(conn.name, 'RedisConnectionError')
    assert.equal(conn.code, 1001)
    assert.equal(conn.endpoint, 'tcp://127.0.0.1:6379')
    assert.equal(conn.cause, cause)
    assert.equal(conn instanceof RedisError, true)

    const proto = new RedisProtocolError(ERR_INVALID_PREFIX, 'bad prefix')
    assert.equal(proto.name, 'RedisProtocolError')
    assert.equal(proto.code, 2001)

    const timeout = new RedisTimeoutError(
      ERR_CONNECT_TIMEOUT,
      'timed out',
      5000,
      'PING',
    )
    assert.equal(timeout.name, 'RedisTimeoutError')
    assert.equal(timeout.code, 3001)
    assert.equal(timeout.timeoutMs, 5000)
    assert.equal(timeout.command, 'PING')

    const cluster = new RedisClusterError(
      ERR_NO_HEALTHY_NODE,
      'no nodes',
      12182,
      3,
    )
    assert.equal(cluster.name, 'RedisClusterError')
    assert.equal(cluster.code, 5001)
    assert.equal(cluster.slot, 12182)
    assert.equal(cluster.attempts, 3)

    const schema = new RedisSchemaError(ERR_SCHEMA_DECODE, 'bad shape', [
      'missing id',
    ])
    assert.equal(schema.name, 'RedisSchemaError')
    assert.equal(schema.code, 6003)
    assert.deepEqual(schema.issues, ['missing id'])
  })

  it('splits RESP error strings by first space or tab', () => {
    assert.deepEqual(
      splitRespError('WRONGTYPE Operation against a key'),
      { prefix: 'WRONGTYPE', message: 'Operation against a key' },
    )
    assert.deepEqual(splitRespError('ERR\tinvalid syntax'), {
      prefix: 'ERR',
      message: 'invalid syntax',
    })
    assert.deepEqual(splitRespError('NOSCRIPT'), {
      prefix: 'NOSCRIPT',
      message: 'NOSCRIPT',
    })
    assert.deepEqual(splitRespError(''), {
      prefix: 'ERR',
      message: '',
    })
    assert.deepEqual(splitRespError(' leading space'), {
      prefix: 'ERR',
      message: 'leading space',
    })
  })

  it('classifies reply error prefixes and builds RedisReplyError', () => {
    assert.equal(classifyReplyErrorCode('WRONGTYPE'), ERR_WRONGTYPE)
    assert.equal(classifyReplyErrorCode('NOSCRIPT'), ERR_NOSCRIPT)
    assert.equal(classifyReplyErrorCode('NOAUTH'), ERR_AUTH)
    assert.equal(classifyReplyErrorCode('WRONGPASS'), ERR_AUTH)
    assert.equal(classifyReplyErrorCode('NOPERM'), ERR_AUTH)
    assert.equal(classifyReplyErrorCode('READONLY'), ERR_READONLY)
    assert.equal(classifyReplyErrorCode('BUSY'), ERR_BUSY_OR_LOADING)
    assert.equal(classifyReplyErrorCode('LOADING'), ERR_BUSY_OR_LOADING)
    assert.equal(classifyReplyErrorCode('CROSSSLOT'), ERR_CROSSSLOT)
    assert.equal(classifyReplyErrorCode('BUSYGROUP'), ERR_STREAM_GROUP)
    assert.equal(classifyReplyErrorCode('NOGROUP'), ERR_STREAM_GROUP)
    assert.equal(classifyReplyErrorCode('EXECABORT'), ERR_EXECABORT)
    assert.equal(classifyReplyErrorCode('ERR'), ERR_SERVER_GENERIC)
    assert.equal(classifyReplyErrorCode('CUSTOM'), ERR_SERVER_GENERIC)

    const err = makeReplyError('WRONGTYPE', 'wrong type', 'HGET')
    assert.equal(err instanceof RedisReplyError, true)
    assert.equal(err.code, ERR_WRONGTYPE)
    assert.equal(err.prefix, 'WRONGTYPE')
    assert.equal(err.message, 'wrong type')
    assert.equal(err.command, 'HGET')
  })
})

describe('parseRedisUrl & resolveRedisConfig', () => {
  it('parses redis://, rediss://, and redis+unix:// URLs', () => {
    const tcp = parseRedisUrl('redis://localhost:6380/2')
    assert.deepEqual(tcp.endpoint, {
      kind: 'tcp',
      host: 'localhost',
      port: 6380,
    })
    assert.equal(tcp.db, 2)
    assert.equal(tcp.username, undefined)
    assert.equal(tcp.password, undefined)

    const tls = parseRedisUrl('REDISS://redis.example.com')
    assert.deepEqual(tls.endpoint, {
      kind: 'tls',
      host: 'redis.example.com',
      port: 6379,
      tls: {},
    })
    assert.equal(tls.db, undefined)

    const unix = parseRedisUrl('redis+unix:///tmp/redis.sock?db=1')
    assert.deepEqual(unix.endpoint, { kind: 'unix', path: '/tmp/redis.sock' })
    assert.equal(unix.db, 1)

    const unixAuth = parseRedisUrl(
      buildUrl('redis+unix', ':val%21', '/tmp/redis%201.sock'),
    )
    assert.deepEqual(unixAuth.endpoint, {
      kind: 'unix',
      path: '/tmp/redis 1.sock',
    })
    assert.equal(unixAuth.username, undefined)
    assert.equal(unixAuth.password, 'val!')
  })

  it('parses IPv6 literals, credentials, percent-encoding, and query params', () => {
    const v6 = parseRedisUrl('redis://[::1]:6381/0')
    assert.deepEqual(v6.endpoint, { kind: 'tcp', host: '::1', port: 6381 })
    assert.equal(v6.db, 0)

    const v6DefaultPort = parseRedisUrl('rediss://[2001:db8::1]')
    assert.deepEqual(v6DefaultPort.endpoint, {
      kind: 'tls',
      host: '2001:db8::1',
      port: 6379,
      tls: {},
    })

    const passOnly = parseRedisUrl(
      buildUrl('redis', ':a%40b%3Ac', '127.0.0.1:6379'),
    )
    assert.equal(passOnly.username, undefined)
    assert.equal(passOnly.password, 'a@b:c')

    const userPass = parseRedisUrl(
      buildUrl(
        'redis',
        'user%201:caf%C3%A9',
        '127.0.0.1/3?clientName=app-1&protocol=2&family=6&connectTimeoutMs=2500&commandTimeoutMs=1500&readOnly=true',
      ),
    )
    assert.equal(userPass.username, 'user 1')
    assert.equal(userPass.password, 'café')
    assert.equal(userPass.db, 3)
    assert.equal(userPass.clientName, 'app-1')
    assert.equal(userPass.protocol, 2)
    assert.equal(userPass.family, 6)
    assert.equal(userPass.connectTimeoutMs, 2500)
    assert.equal(userPass.commandTimeoutMs, 1500)
    assert.equal(userPass.readOnly, true)
  })

  it('rejects invalid URLs with ERR_INVALID_CONFIG (1007)', () => {
    const invalidUrls = [
      'ftp://127.0.0.1:6379',
      '127.0.0.1:6379',
      'redis://',
      'redis://127.0.0.1:0',
      'redis://127.0.0.1:65536',
      'redis://127.0.0.1:abc',
      'redis://[::1',
      'redis://::1:6379',
      'redis://127.0.0.1/-1',
      'redis://127.0.0.1/notadb',
      buildUrl('redis', ':bad%ZZ', '127.0.0.1'),
      buildUrl('redis', ':bad%2', '127.0.0.1'),
      buildUrl('redis', ':%FF', '127.0.0.1'),
      'redis+unix://',
      'redis://127.0.0.1?protocol=4',
      'redis://127.0.0.1?family=5',
      'redis://127.0.0.1?readOnly=maybe',
    ]

    for (const url of invalidUrls) {
      assert.throws(
        () => parseRedisUrl(url),
        (err: unknown) => {
          assert.equal(err instanceof RedisConnectionError, true)
          if (err instanceof RedisConnectionError) {
            assert.equal(err.code, ERR_INVALID_CONFIG)
          }
          return true
        },
        `Expected ERR_INVALID_CONFIG for ${url}`,
      )
    }
  })

  it('resolves defaults and applies explicit overrides over URL', () => {
    const defaults = resolveRedisConfig()
    assert.deepEqual(defaults.endpoint, {
      kind: 'tcp',
      host: '127.0.0.1',
      port: 6379,
    })
    assert.equal(defaults.db, 0)
    assert.equal(defaults.protocol, 3)
    assert.equal(defaults.allowResp2Fallback, true)
    assert.equal(defaults.maxNestingDepth, 64)
    assert.equal(defaults.maxBulkBytes, 536_870_912)
    assert.equal(defaults.maxCollectionLen, 16_777_216)

    const merged = resolveRedisConfig({
      url: buildUrl(
        'rediss',
        'u1:v1',
        'db.internal:6380/2?protocol=2&readOnly=true',
      ),
      port: 6385,
      db: 5,
      protocol: 3,
      readOnly: false,
      tls: { servername: 'db.internal', rejectUnauthorized: true },
    })
    assert.deepEqual(merged.endpoint, {
      kind: 'tls',
      host: 'db.internal',
      port: 6385,
      tls: { servername: 'db.internal', rejectUnauthorized: true },
    })
    assert.equal(merged.username, 'u1')
    assert.equal(merged.password, 'v1')
    assert.equal(merged.db, 5)
    assert.equal(merged.protocol, 3)
    assert.equal(merged.readOnly, false)

    assert.throws(
      () => resolveRedisConfig({ db: -1 }),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_INVALID_CONFIG,
    )
    assert.throws(
      () => resolveRedisConfig({ maxNestingDepth: 0 }),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_INVALID_CONFIG,
    )
  })

  it('formats endpoints cleanly including IPv6 brackets', () => {
    assert.equal(
      formatEndpoint({ kind: 'tcp', host: '127.0.0.1', port: 6379 }),
      'tcp://127.0.0.1:6379',
    )
    assert.equal(
      formatEndpoint({ kind: 'tcp', host: '::1', port: 6379 }),
      'tcp://[::1]:6379',
    )
    assert.equal(
      formatEndpoint({ kind: 'tls', host: '::1', port: 6380, tls: {} }),
      'tls://[::1]:6380',
    )
    assert.equal(
      formatEndpoint({ kind: 'unix', path: '/tmp/redis.sock' }),
      'unix:///tmp/redis.sock',
    )
  })
})
