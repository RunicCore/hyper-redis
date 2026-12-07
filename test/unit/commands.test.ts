import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import {
  RedisCommandsBase,
  bLPopSpec,
  bMPopSpec,
  bZPopMinSpec,
  bitFieldSpec,
  decodeBool,
  decodeInt,
  decodeNullableFloat,
  decodeReplyForSpec,
  decodeRole,
  decodeScoredMembers,
  decodeStreamRead,
  decodeString,
  decodeStringMap,
  decodeStringSet,
  defineScript,
  executeScript,
  geoAddSpec,
  geoSearchSpec,
  getExSpec,
  hExpireSpec,
  hGetAllSpec,
  hSetSpec,
  lMoveSpec,
  pfAddSpec,
  pfCountSpec,
  pfMergeSpec,
  sMIsMemberSpec,
  sUnionStoreSpec,
  setGetSpec,
  setSpec,
  xAddSpec,
  xReadBlockSpec,
  xReadGroupBlockSpec,
  xReadSpec,
  zAddSpec,
  zRangeWithScoresSpec,
  zUnionStoreSpec,
} from '../../src/commands/index.ts'
import type {
  CommandCallOptions,
  CommandSpec,
  CommandTransport,
} from '../../src/commands/index.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_EXECABORT,
  ERR_INT_OVERFLOW,
  ERR_UNEXPECTED_REPLY,
  ERR_WRONGTYPE,
  RedisConnectionError,
  RedisProtocolError,
  RedisReplyError,
} from '../../src/errors.ts'
import { RedisMulti, RedisPipeline } from '../../src/pipeline/index.ts'
import type { RespArg, RespReply, RespValue } from '../../src/resp/index.ts'

function bulk(text: string): RespValue {
  return { kind: 'bulk', bytes: new TextEncoder().encode(text) }
}

function simple(value: string): RespValue {
  return { kind: 'simple', value }
}

function int(value: number): RespValue {
  return { kind: 'integer', value }
}

function replyOf(value: RespValue): RespReply {
  return { value, attrs: null }
}

class MockTransport implements CommandTransport {
  readonly rawCalls: (readonly RespArg[])[] = []
  readonly batchCalls: {
    readonly commands: readonly (readonly RespArg[])[]
    readonly isMulti: boolean | undefined
  }[] = []
  readonly loadedScripts = new Set<string>()
  private readonly rawQueue: RespReply[] = []
  private readonly batchQueue: (readonly RespReply[])[] = []

  enqueueRaw(value: RespValue): void {
    this.rawQueue.push(replyOf(value))
  }

  enqueueBatch(values: readonly RespValue[]): void {
    this.batchQueue.push(values.map((v) => replyOf(v)))
  }

  async sendRaw(
    args: readonly RespArg[],
    _opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isBlocking?: boolean
      readonly isMulti?: boolean
    },
  ): Promise<RespReply> {
    this.rawCalls.push(args)
    const next = this.rawQueue.shift()
    if (next === undefined) {
      throw new Error(`No mock raw reply queued for ${String(args[0])}`)
    }
    return next
  }

  async sendBatch(
    commands: readonly (readonly RespArg[])[],
    opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isMulti?: boolean
    },
  ): Promise<readonly RespReply[]> {
    this.batchCalls.push({ commands, isMulti: opts?.isMulti })
    const next = this.batchQueue.shift()
    if (next === undefined) {
      throw new Error('No mock batch reply queued')
    }
    return next
  }

  hasLoadedScript(sha: string): boolean {
    return this.loadedScripts.has(sha)
  }

  markScriptLoaded(sha: string): void {
    this.loadedScripts.add(sha)
  }
}

class MockClient extends RedisCommandsBase {
  private readonly transport: MockTransport

  constructor(transport: MockTransport) {
    super()
    this.transport = transport
  }

  protected override async dispatchSpec(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    const reply = await this.transport.sendRaw(spec.args, opts)
    return reply.value
  }

  override async raw(name: string, ...args: RespArg[]): Promise<RespValue> {
    const reply = await this.transport.sendRaw([name, ...args])
    return reply.value
  }

  override async rawWithAttrs(
    name: string,
    ...args: RespArg[]
  ): Promise<RespReply> {
    return this.transport.sendRaw([name, ...args])
  }
}

describe('Unified RESP2/RESP3 decoders', () => {
  it('decodes booleans from RESP3 boolean and RESP2 0/1 integers', () => {
    assert.equal(decodeBool({ kind: 'boolean', value: true }), true)
    assert.equal(decodeBool({ kind: 'boolean', value: false }), false)
    assert.equal(decodeBool(int(1)), true)
    assert.equal(decodeBool(int(0)), false)
    assert.throws(
      () => decodeBool(int(2)),
      (err: unknown) =>
        err instanceof RedisProtocolError && err.code === ERR_UNEXPECTED_REPLY,
    )
  })

  it('decodes nullable floats from RESP3 double, RESP2 bulk strings, inf/-inf/nan, and null', () => {
    assert.equal(decodeNullableFloat({ kind: 'null' }), null)
    assert.equal(decodeNullableFloat({ kind: 'double', value: 3.5 }), 3.5)
    assert.equal(decodeNullableFloat(bulk('42.25')), 42.25)
    assert.equal(decodeNullableFloat(bulk('inf')), Number.POSITIVE_INFINITY)
    assert.equal(decodeNullableFloat(bulk('+inf')), Number.POSITIVE_INFINITY)
    assert.equal(decodeNullableFloat(bulk('-inf')), Number.NEGATIVE_INFINITY)
    assert.equal(Number.isNaN(decodeNullableFloat(bulk('nan'))), true)
    assert.throws(
      () => decodeNullableFloat(bulk('not-a-number')),
      (err: unknown) =>
        err instanceof RedisProtocolError && err.code === ERR_UNEXPECTED_REPLY,
    )
  })

  it('decodes string maps from RESP3 map and RESP2 flat array safely with __proto__', () => {
    const resp3Map = decodeStringMap({
      kind: 'map',
      entries: [
        { key: bulk('__proto__'), value: bulk('polluted') },
        { key: bulk('a'), value: bulk('1') },
      ],
    })
    assert.equal(resp3Map.get('__proto__'), 'polluted')
    assert.equal(resp3Map.get('a'), '1')
    assert.equal(
      Object.getOwnPropertyDescriptor(Object.prototype, 'a'),
      undefined,
    )

    const resp2Map = decodeStringMap({
      kind: 'array',
      items: [bulk('__proto__'), bulk('safe'), bulk('k'), bulk('v')],
    })
    assert.equal(resp2Map.get('__proto__'), 'safe')
    assert.equal(resp2Map.get('k'), 'v')
  })

  it('decodes string sets from RESP3 set and RESP2 array', () => {
    const s1 = decodeStringSet({
      kind: 'set',
      items: [bulk('x'), bulk('y')],
    })
    assert.deepEqual(s1, new Set(['x', 'y']))

    const s2 = decodeStringSet({
      kind: 'array',
      items: [bulk('a'), bulk('b')],
    })
    assert.deepEqual(s2, new Set(['a', 'b']))
  })

  it('decodes safe integers and throws ERR_INT_OVERFLOW (2004) on bigint', () => {
    assert.equal(decodeInt(int(9007199254740991)), Number.MAX_SAFE_INTEGER)
    assert.throws(
      () => decodeInt({ kind: 'bigint', value: 9007199254740992n }),
      (err: unknown) =>
        err instanceof RedisProtocolError && err.code === ERR_INT_OVERFLOW,
    )
  })

  it('decodes scored members from RESP3 nested pairs and RESP2 flat arrays', () => {
    const resp3 = decodeScoredMembers({
      kind: 'array',
      items: [
        {
          kind: 'array',
          items: [bulk('alice'), { kind: 'double', value: 10.5 }],
        },
        {
          kind: 'array',
          items: [bulk('bob'), { kind: 'double', value: 20 }],
        },
      ],
    })
    assert.deepEqual(resp3, [
      { member: 'alice', score: 10.5 },
      { member: 'bob', score: 20 },
    ])

    const resp2 = decodeScoredMembers({
      kind: 'array',
      items: [bulk('alice'), bulk('10.5'), bulk('bob'), bulk('20')],
    })
    assert.deepEqual(resp2, [
      { member: 'alice', score: 10.5 },
      { member: 'bob', score: 20 },
    ])
  })

  it('decodes XREAD from null, RESP3 map, and RESP2 nested array', () => {
    assert.deepEqual(decodeStreamRead({ kind: 'null' }), [])

    const entryReply: RespValue = {
      kind: 'array',
      items: [
        bulk('1700000000000-0'),
        { kind: 'array', items: [bulk('sensor'), bulk('42')] },
      ],
    }

    const resp3 = decodeStreamRead({
      kind: 'map',
      entries: [
        { key: bulk('events'), value: { kind: 'array', items: [entryReply] } },
      ],
    })
    assert.equal(resp3.length, 1)
    assert.equal(resp3[0]?.stream, 'events')
    assert.equal(resp3[0]?.entries[0]?.id, '1700000000000-0')
    assert.equal(resp3[0]?.entries[0]?.fields.get('sensor'), '42')

    const resp2 = decodeStreamRead({
      kind: 'array',
      items: [
        {
          kind: 'array',
          items: [bulk('events'), { kind: 'array', items: [entryReply] }],
        },
      ],
    })
    assert.equal(resp2.length, 1)
    assert.equal(resp2[0]?.stream, 'events')
    assert.equal(resp2[0]?.entries[0]?.fields.get('sensor'), '42')
  })

  it('decodes ROLE for master, slave, and sentinel', () => {
    const master = decodeRole({
      kind: 'array',
      items: [
        bulk('master'),
        int(12345),
        {
          kind: 'array',
          items: [
            {
              kind: 'array',
              items: [bulk('127.0.0.1'), bulk('6380'), bulk('12340')],
            },
          ],
        },
      ],
    })
    assert.deepEqual(master, {
      kind: 'master',
      replicationOffset: 12345,
      replicas: [{ host: '127.0.0.1', port: 6380, offset: 12340 }],
    })

    const slave = decodeRole({
      kind: 'array',
      items: [bulk('slave'), bulk('10.0.0.1'), int(6379), bulk('connected'), int(99)],
    })
    assert.deepEqual(slave, {
      kind: 'slave',
      host: '10.0.0.1',
      port: 6379,
      state: 'connected',
      offset: 99,
    })

    const sentinel = decodeRole({
      kind: 'array',
      items: [
        bulk('sentinel'),
        { kind: 'array', items: [bulk('mymaster'), bulk('other')] },
      ],
    })
    assert.deepEqual(sentinel, {
      kind: 'sentinel',
      masters: ['mymaster', 'other'],
    })
  })
})

describe('CommandSpec builders', () => {
  it('encodes String & Bitmap specs with tagged options and key metadata', () => {
    const s1 = setSpec('k', 'v', {
      ttl: { kind: 'ex', value: 60 },
      condition: 'nx',
    })
    assert.deepEqual(s1.args, ['SET', 'k', 'v', 'EX', 60, 'NX'])
    assert.equal(s1.access, 'write')
    assert.equal(s1.blocking, false)
    assert.deepEqual(s1.keys, { kind: 'single', key: 'k' })

    const s2 = setGetSpec('k', 'v2', { ttl: { kind: 'keepTtl' }, condition: 'xx' })
    assert.deepEqual(s2.args, ['SET', 'k', 'v2', 'KEEPTTL', 'XX', 'GET'])

    const s3 = getExSpec('k', { ttl: { kind: 'persist' } })
    assert.deepEqual(s3.args, ['GETEX', 'k', 'PERSIST'])

    const bf = bitFieldSpec('bits', [
      { kind: 'overflow', mode: 'SAT' },
      { kind: 'incrBy', encoding: 'u8', offset: 0, increment: 1 },
      { kind: 'get', encoding: 'u8', offset: 0 },
    ])
    assert.deepEqual(bf.args, [
      'BITFIELD',
      'bits',
      'OVERFLOW',
      'SAT',
      'INCRBY',
      'u8',
      0,
      1,
      'GET',
      'u8',
      0,
    ])
  })

  it('encodes Hash, List, Set, ZSet, Stream, Geo, HLL, and blocking specs accurately', () => {
    const hs = hSetSpec('h', [
      ['f1', 'v1'],
      ['f2', 2],
    ])
    assert.deepEqual(hs.args, ['HSET', 'h', 'f1', 'v1', 'f2', 2])
    assert.deepEqual(hs.keys, { kind: 'single', key: 'h' })

    const he = hExpireSpec('h', 30, ['f1', 'f2'], { condition: 'nx' })
    assert.deepEqual(he.args, ['HEXPIRE', 'h', 30, 'NX', 'FIELDS', 2, 'f1', 'f2'])

    const hga = hGetAllSpec('h')
    assert.equal(hga.access, 'read')

    const lm = lMoveSpec('src', 'dst', 'LEFT', 'RIGHT')
    assert.deepEqual(lm.args, ['LMOVE', 'src', 'dst', 'LEFT', 'RIGHT'])
    assert.deepEqual(lm.keys, { kind: 'multi', keys: ['src', 'dst'] })
    assert.equal(lm.blocking, false)

    const blp = bLPopSpec(['q1', 'q2'], 5)
    assert.deepEqual(blp.args, ['BLPOP', 'q1', 'q2', 5])
    assert.equal(blp.blocking, true)
    assert.deepEqual(blp.keys, { kind: 'multi', keys: ['q1', 'q2'] })

    const bmp = bMPopSpec(10, ['q1', 'q2'], 'LEFT', 2)
    assert.deepEqual(bmp.args, ['BLMPOP', 10, 2, 'q1', 'q2', 'LEFT', 'COUNT', 2])
    assert.equal(bmp.blocking, true)

    const su = sUnionStoreSpec('dest', ['s1', 's2'])
    assert.deepEqual(su.keys, { kind: 'multi', keys: ['dest', 's1', 's2'] })

    const smi = sMIsMemberSpec('s1', ['a', 'b'])
    assert.equal(smi.access, 'read')

    const za = zAddSpec(
      'z',
      [{ member: 'm1', score: 1.5 }],
      { condition: 'nx', comparison: 'gt', ch: true },
    )
    assert.deepEqual(za.args, ['ZADD', 'z', 'NX', 'GT', 'CH', 1.5, 'm1'])

    const zr = zRangeWithScoresSpec('z', 0, -1, {
      by: 'score',
      rev: true,
      limit: { offset: 0, count: 10 },
    })
    assert.deepEqual(zr.args, [
      'ZRANGE',
      'z',
      0,
      -1,
      'BYSCORE',
      'REV',
      'LIMIT',
      0,
      10,
      'WITHSCORES',
    ])

    const zus = zUnionStoreSpec('zout', ['z1', 'z2'], {
      weights: [1, 2],
      aggregate: 'MAX',
    })
    assert.deepEqual(zus.args, [
      'ZUNIONSTORE',
      'zout',
      2,
      'z1',
      'z2',
      'WEIGHTS',
      1,
      2,
      'AGGREGATE',
      'MAX',
    ])
    assert.deepEqual(zus.keys, { kind: 'multi', keys: ['zout', 'z1', 'z2'] })

    const bzp = bZPopMinSpec(['z1', 'z2'], 3)
    assert.equal(bzp.blocking, true)
    assert.deepEqual(bzp.args, ['BZPOPMIN', 'z1', 'z2', 3])

    const xa = xAddSpec('s', [['a', '1']], {
      noMkStream: true,
      trim: { kind: 'maxLen', threshold: 100, exact: false, limit: 10 },
    })
    assert.deepEqual(xa.args, [
      'XADD',
      's',
      'NOMKSTREAM',
      'MAXLEN',
      '~',
      100,
      'LIMIT',
      10,
      '*',
      'a',
      '1',
    ])

    const xr = xReadSpec(
      [
        { key: 's1', id: '0-0' },
        { key: 's2', id: '$' },
      ],
      { count: 5 },
    )
    assert.deepEqual(xr.args, ['XREAD', 'COUNT', 5, 'STREAMS', 's1', 's2', '0-0', '$'])
    assert.equal(xr.blocking, false)

    const xrb = xReadBlockSpec([{ key: 's1', id: '$' }], { blockMs: 5000, count: 1 })
    assert.deepEqual(xrb.args, ['XREAD', 'COUNT', 1, 'BLOCK', 5000, 'STREAMS', 's1', '$'])
    assert.equal(xrb.blocking, true)

    const xrgb = xReadGroupBlockSpec('g1', 'c1', [{ key: 's1', id: '>' }], {
      blockMs: 2000,
      noAck: true,
    })
    assert.deepEqual(xrgb.args, [
      'XREADGROUP',
      'GROUP',
      'g1',
      'c1',
      'BLOCK',
      2000,
      'NOACK',
      'STREAMS',
      's1',
      '>',
    ])
    assert.equal(xrgb.blocking, true)

    const ga = geoAddSpec(
      'places',
      [{ longitude: 13.361389, latitude: 38.115556, member: 'Palermo' }],
      { condition: 'nx', ch: true },
    )
    assert.deepEqual(ga.args, [
      'GEOADD',
      'places',
      'NX',
      'CH',
      13.361389,
      38.115556,
      'Palermo',
    ])

    const gs = geoSearchSpec('places', {
      from: { kind: 'lonLat', longitude: 15, latitude: 37 },
      by: { kind: 'radius', radius: 200, unit: 'km' },
      sort: 'ASC',
      count: 5,
      any: true,
    })
    assert.deepEqual(gs.args, [
      'GEOSEARCH',
      'places',
      'FROMLONLAT',
      15,
      37,
      'BYRADIUS',
      200,
      'km',
      'ASC',
      'COUNT',
      5,
      'ANY',
    ])

    assert.deepEqual(pfAddSpec('hll', ['a', 'b']).args, ['PFADD', 'hll', 'a', 'b'])
    assert.deepEqual(pfCountSpec(['hll1', 'hll2']).args, ['PFCOUNT', 'hll1', 'hll2'])
    assert.deepEqual(pfMergeSpec('out', ['hll1', 'hll2']).keys, {
      kind: 'multi',
      keys: ['out', 'hll1', 'hll2'],
    })
  })
})

describe('defineScript & executeScript', () => {
  it('computes SHA-1 matching standard FIPS 180-4 test vector', () => {
    const script = defineScript({
      source: 'abc',
      access: 'write',
      decode: decodeString,
    })
    assert.equal(script.sha1, 'a9993e364706816aba3e25717850c26c9cd0d89d')
  })

  it('sends EVAL on first run, marks loaded, uses EVALSHA thereafter, and falls back to EVAL on NOSCRIPT (4002)', async () => {
    const transport = new MockTransport()
    const script = defineScript({
      source: 'return redis.call("GET", KEYS[1])',
      access: 'write',
      decode: decodeString,
    })

    transport.enqueueRaw(bulk('first'))
    const r1 = await executeScript(transport, script, ['k1'], ['arg1'])
    assert.equal(r1, 'first')
    assert.equal(transport.rawCalls.length, 1)
    assert.deepEqual(transport.rawCalls[0], [
      'EVAL',
      script.source,
      1,
      'k1',
      'arg1',
    ])
    assert.equal(transport.hasLoadedScript(script.sha1), true)

    transport.enqueueRaw(bulk('second'))
    const r2 = await executeScript(transport, script, ['k1'], ['arg2'])
    assert.equal(r2, 'second')
    assert.equal(transport.rawCalls.length, 2)
    assert.deepEqual(transport.rawCalls[1], [
      'EVALSHA',
      script.sha1,
      1,
      'k1',
      'arg2',
    ])

    transport.enqueueRaw({
      kind: 'error',
      prefix: 'NOSCRIPT',
      message: 'No matching script. Please use EVAL.',
    })
    transport.enqueueRaw(bulk('third'))
    const r3 = await executeScript(transport, script, ['k1'], ['arg3'])
    assert.equal(r3, 'third')
    assert.equal(transport.rawCalls.length, 4)
    assert.deepEqual(transport.rawCalls[2], [
      'EVALSHA',
      script.sha1,
      1,
      'k1',
      'arg3',
    ])
    assert.deepEqual(transport.rawCalls[3], [
      'EVAL',
      script.source,
      1,
      'k1',
      'arg3',
    ])
  })

  it('uses EVAL_RO on first run and EVALSHA_RO thereafter for read-only scripts', async () => {
    const transport = new MockTransport()
    const script = defineScript({
      source: 'return ARGV[1]',
      access: 'read',
      decode: decodeString,
    })

    transport.enqueueRaw(bulk('ro-first'))
    const r1 = await executeScript(transport, script, [], ['ro-first'])
    assert.equal(r1, 'ro-first')
    assert.equal(transport.rawCalls[0]?.[0], 'EVAL_RO')
    assert.equal(transport.hasLoadedScript(script.sha1), true)

    transport.enqueueRaw({
      kind: 'error',
      prefix: 'NOSCRIPT',
      message: 'No matching script.',
    })
    transport.enqueueRaw(bulk('ro-fallback'))
    const r2 = await executeScript(transport, script, [], ['ro-fallback'])
    assert.equal(r2, 'ro-fallback')
    assert.equal(transport.rawCalls[1]?.[0], 'EVALSHA_RO')
    assert.equal(transport.rawCalls[2]?.[0], 'EVAL_RO')
  })
})

describe('RedisPipeline', () => {
  it('isolates per-item ok/err results without aborting sibling commands', async () => {
    const transport = new MockTransport()
    transport.enqueueBatch([
      simple('OK'),
      { kind: 'error', prefix: 'WRONGTYPE', message: 'Operation against wrong kind' },
      int(42),
    ])

    const pipe = new RedisPipeline(transport)
      .set('k', 'v')
      .hGet('k', 'f')
      .incr('counter')

    assert.equal(pipe.length, 3)
    const results = await pipe.exec()
    assert.equal(results.length, 3)

    assert.deepEqual(results[0], { kind: 'ok', value: true })
    assert.equal(results[1]?.kind, 'err')
    if (results[1]?.kind === 'err') {
      assert.equal(results[1].error instanceof RedisReplyError, true)
      assert.equal(results[1].error.code, ERR_WRONGTYPE)
    }
    assert.deepEqual(results[2], { kind: 'ok', value: 42 })
  })

  it('returns [] immediately for an empty pipeline', async () => {
    const transport = new MockTransport()
    const pipe = new RedisPipeline(transport)
    const results = await pipe.exec()
    assert.deepEqual(results, [])
    assert.equal(transport.batchCalls.length, 0)
  })

  it('rejects blocking specs immediately with ERR_BLOCKING_ON_MULTIPLEXED (1008)', () => {
    const transport = new MockTransport()
    const pipe = new RedisPipeline(transport)
    assert.throws(
      () => pipe.add(bLPopSpec(['q'], 5)),
      (err: unknown) =>
        err instanceof RedisConnectionError &&
        err.code === ERR_BLOCKING_ON_MULTIPLEXED,
    )
  })
})

describe('RedisMulti', () => {
  it('decodes ok EXEC results including per-command runtime WRONGTYPE (4001) without protocol error', async () => {
    const transport = new MockTransport()
    transport.enqueueBatch([
      simple('OK'), // MULTI
      simple('QUEUED'), // SET
      simple('QUEUED'), // HGET
      simple('QUEUED'), // INCR
      {
        kind: 'array',
        items: [
          simple('OK'),
          {
            kind: 'error',
            prefix: 'WRONGTYPE',
            message: 'Operation against a key holding the wrong kind of value',
          },
          int(7),
        ],
      }, // EXEC
    ])

    const multi = new RedisMulti(transport)
      .set('k', 'v')
      .hGet('k', 'f')
      .incr('c')

    const res = await multi.exec()
    assert.equal(transport.batchCalls[0]?.isMulti, true)
    assert.equal(res.kind, 'ok')
    if (res.kind === 'ok') {
      assert.deepEqual(res.results[0], { kind: 'ok', value: true })
      assert.equal(res.results[1]?.kind, 'err')
      if (res.results[1]?.kind === 'err') {
        assert.equal(res.results[1].error instanceof RedisReplyError, true)
        assert.equal(res.results[1].error.code, ERR_WRONGTYPE)
      }
      assert.deepEqual(res.results[2], { kind: 'ok', value: 7 })
    }
  })

  it('returns { kind: "aborted" } when EXEC returns null (WATCH conflict)', async () => {
    const transport = new MockTransport()
    transport.enqueueBatch([
      simple('OK'), // MULTI
      simple('QUEUED'), // INCR
      { kind: 'null' }, // EXEC -> null
    ])

    const multi = new RedisMulti(transport).incr('watched')
    const res = await multi.exec()
    assert.deepEqual(res, { kind: 'aborted' })
  })

  it('throws RedisReplyError (4008) on EXECABORT', async () => {
    const transport = new MockTransport()
    transport.enqueueBatch([
      simple('OK'),
      { kind: 'error', prefix: 'ERR', message: 'syntax error' },
      {
        kind: 'error',
        prefix: 'EXECABORT',
        message: 'Transaction discarded because of previous errors.',
      },
    ])

    const multi = new RedisMulti(transport).raw('BADCMD')
    await assert.rejects(
      () => multi.exec(),
      (err: unknown) =>
        err instanceof RedisReplyError && err.code === ERR_EXECABORT,
    )
  })

  it('rejects blocking specs immediately with ERR_BLOCKING_ON_MULTIPLEXED (1008)', () => {
    const transport = new MockTransport()
    const multi = new RedisMulti(transport)
    assert.throws(
      () => multi.add(bZPopMinSpec(['z'], 5)),
      (err: unknown) =>
        err instanceof RedisConnectionError &&
        err.code === ERR_BLOCKING_ON_MULTIPLEXED,
    )
  })
})

describe('RedisCommandsBase scanIter async generators', () => {
  it('iterates SCAN pages until cursor returns "0"', async () => {
    const transport = new MockTransport()
    const client = new MockClient(transport)

    transport.enqueueRaw({
      kind: 'array',
      items: [bulk('42'), { kind: 'array', items: [bulk('k1'), bulk('k2')] }],
    })
    transport.enqueueRaw({
      kind: 'array',
      items: [bulk('99'), { kind: 'array', items: [] }],
    })
    transport.enqueueRaw({
      kind: 'array',
      items: [bulk('0'), { kind: 'array', items: [bulk('k3')] }],
    })

    const collected: string[] = []
    for await (const key of client.scanIter({ match: 'k*', count: 2 })) {
      collected.push(key)
    }

    assert.deepEqual(collected, ['k1', 'k2', 'k3'])
    assert.deepEqual(transport.rawCalls, [
      ['SCAN', '0', 'MATCH', 'k*', 'COUNT', 2],
      ['SCAN', '42', 'MATCH', 'k*', 'COUNT', 2],
      ['SCAN', '99', 'MATCH', 'k*', 'COUNT', 2],
    ])
  })
})
