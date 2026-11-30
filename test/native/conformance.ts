import { readFileSync } from '@hyperts/sys/fs'
import { env, exit } from '@hyperts/sys/process'

import {
  CLUSTER_SLOTS,
  ERR_CONNECT_TIMEOUT,
  ERR_HANDSHAKE_FAILED,
  ERR_INVALID_CONFIG,
  ERR_INVALID_PREFIX,
  ERR_INVALID_PROTOCOL,
  ERR_LIMIT_EXCEEDED,
  RedisClient,
  RedisConnectionError,
  RedisProtocolError,
  RedisTimeoutError,
  RespDecoder,
  crc16Ccitt,
  extractCommandSlot,
  keySlot,
  parseRedisUrl,
  resolveRedisConfig,
  type RespMapEntry,
  type RespReply,
  type RespValue,
  type Utf8Encoder,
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
  actual: Uint8Array,
  expected: Uint8Array,
  message: string,
): void {
  assertEq(actual.byteLength, expected.byteLength, `${message} byteLength`)
  for (let i = 0; i < expected.byteLength; i += 1) {
    assertEq(actual[i], expected[i], `${message}[${i}]`)
  }
}

function assertRespValueEq(
  actual: RespValue,
  expected: RespValue,
  path: string,
): void {
  assertEq(actual.kind, expected.kind, `${path}.kind`)
  switch (expected.kind) {
    case 'simple':
      if (actual.kind === 'simple') {
        assertEq(actual.value, expected.value, `${path}.value`)
      }
      return
    case 'error':
      if (actual.kind === 'error') {
        assertEq(actual.prefix, expected.prefix, `${path}.prefix`)
        assertEq(actual.message, expected.message, `${path}.message`)
      }
      return
    case 'integer':
      if (actual.kind === 'integer') {
        assertEq(actual.value, expected.value, `${path}.value`)
      }
      return
    case 'bigint':
      if (actual.kind === 'bigint') {
        assertEq(actual.value, expected.value, `${path}.value`)
      }
      return
    case 'bulk':
      if (actual.kind === 'bulk') {
        assertBytesEq(actual.bytes, expected.bytes, `${path}.bytes`)
      }
      return
    case 'null':
      return
    case 'boolean':
      if (actual.kind === 'boolean') {
        assertEq(actual.value, expected.value, `${path}.value`)
      }
      return
    case 'double':
      if (actual.kind === 'double') {
        if (Number.isNaN(expected.value)) {
          assertTrue(Number.isNaN(actual.value), `${path} expected NaN`)
        } else {
          assertEq(actual.value, expected.value, `${path}.value`)
        }
      }
      return
    case 'verbatim':
      if (actual.kind === 'verbatim') {
        assertEq(actual.format, expected.format, `${path}.format`)
        assertBytesEq(actual.bytes, expected.bytes, `${path}.bytes`)
      }
      return
    case 'array':
      if (actual.kind === 'array') {
        assertEq(actual.items.length, expected.items.length, `${path}.items.length`)
        for (let i = 0; i < expected.items.length; i += 1) {
          const a = actual.items[i]
          const e = expected.items[i]
          assertTrue(a !== undefined && e !== undefined, `${path}.items[${i}]`)
          if (a !== undefined && e !== undefined) {
            assertRespValueEq(a, e, `${path}.items[${i}]`)
          }
        }
      }
      return
    case 'set':
      if (actual.kind === 'set') {
        assertEq(actual.items.length, expected.items.length, `${path}.items.length`)
        for (let i = 0; i < expected.items.length; i += 1) {
          const a = actual.items[i]
          const e = expected.items[i]
          assertTrue(a !== undefined && e !== undefined, `${path}.items[${i}]`)
          if (a !== undefined && e !== undefined) {
            assertRespValueEq(a, e, `${path}.items[${i}]`)
          }
        }
      }
      return
    case 'push':
      if (actual.kind === 'push') {
        assertEq(actual.items.length, expected.items.length, `${path}.items.length`)
        for (let i = 0; i < expected.items.length; i += 1) {
          const a = actual.items[i]
          const e = expected.items[i]
          assertTrue(a !== undefined && e !== undefined, `${path}.items[${i}]`)
          if (a !== undefined && e !== undefined) {
            assertRespValueEq(a, e, `${path}.items[${i}]`)
          }
        }
      }
      return
    case 'map':
      if (actual.kind === 'map') {
        assertMapEntriesEq(actual.entries, expected.entries, `${path}.entries`)
      }
      return
  }
}

function assertMapEntriesEq(
  actual: readonly RespMapEntry[],
  expected: readonly RespMapEntry[],
  path: string,
): void {
  assertEq(actual.length, expected.length, `${path}.length`)
  for (let i = 0; i < expected.length; i += 1) {
    const a = actual[i]
    const e = expected[i]
    assertTrue(a !== undefined && e !== undefined, `${path}[${i}]`)
    if (a !== undefined && e !== undefined) {
      assertRespValueEq(a.key, e.key, `${path}[${i}].key`)
      assertRespValueEq(a.value, e.value, `${path}[${i}].value`)
    }
  }
}

function assertRepliesEq(
  actual: readonly RespReply[],
  expected: readonly RespReply[],
  label: string,
): void {
  assertEq(actual.length, expected.length, `${label} count`)
  for (let i = 0; i < expected.length; i += 1) {
    const a = actual[i]
    const e = expected[i]
    assertTrue(a !== undefined && e !== undefined, `${label}[${i}]`)
    if (a !== undefined && e !== undefined) {
      assertRespValueEq(a.value, e.value, `${label}[${i}].value`)
      if (e.attrs === null) {
        assertEq(a.attrs, null, `${label}[${i}].attrs null`)
      } else {
        assertTrue(a.attrs !== null, `${label}[${i}].attrs non-null`)
        if (a.attrs !== null) {
          assertMapEntriesEq(a.attrs, e.attrs, `${label}[${i}].attrs`)
        }
      }
    }
  }
}

class XorShift32 {
  private state: number

  constructor(seed: number) {
    this.state = seed >>> 0
    if (this.state === 0) {
      this.state = 0x6d2b79f5
    }
  }

  nextU32(): number {
    let x = this.state
    x ^= (x << 13) >>> 0
    x ^= x >>> 17
    x ^= (x << 5) >>> 0
    this.state = x >>> 0
    return this.state
  }

  nextInt(maxExclusive: number): number {
    return this.nextU32() % maxExclusive
  }

  nextRange(minInclusive: number, maxInclusive: number): number {
    return minInclusive + this.nextInt(maxInclusive - minInclusive + 1)
  }
}

function concatBytes(chunks: readonly Uint8Array[]): Uint8Array {
  let total = 0
  for (let i = 0; i < chunks.length; i += 1) {
    const c = chunks[i]
    if (c !== undefined) {
      total += c.byteLength
    }
  }
  const out = new Uint8Array(total)
  let offset = 0
  for (let i = 0; i < chunks.length; i += 1) {
    const c = chunks[i]
    if (c !== undefined) {
      out.set(c, offset)
      offset += c.byteLength
    }
  }
  return out
}

function randomSimpleString(rng: XorShift32): string {
  const alphabet =
    'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-:./'
  const len = rng.nextRange(0, 16)
  let out = ''
  for (let i = 0; i < len; i += 1) {
    out += alphabet.charAt(rng.nextInt(alphabet.length))
  }
  return out
}

function randomBinaryPayload(rng: XorShift32, enc: Utf8Encoder): Uint8Array {
  const mode = rng.nextInt(4)
  if (mode === 0) {
    return new Uint8Array([
      0x00,
      0x0d,
      0x0a,
      0x24,
      0x35,
      0x0d,
      0x0a,
      0x00,
      rng.nextInt(256),
      0xff,
      0x0d,
      0x0a,
    ])
  }
  if (mode === 1) {
    const samples: readonly string[] = [
      'héllo wörld',
      '日本語テスト',
      '🚀🔥✨🎉',
      'Ελληνικά',
      'Кириллица',
    ]
    const sample = samples[rng.nextInt(samples.length)] ?? 'utf8'
    return enc.encode(sample)
  }
  if (mode === 2) {
    return new Uint8Array(0)
  }
  const len = rng.nextRange(1, 32)
  const out = new Uint8Array(len)
  for (let i = 0; i < len; i += 1) {
    out[i] = rng.nextInt(256)
  }
  return out
}

function encodeValueWire(value: RespValue, enc: Utf8Encoder): Uint8Array {
  switch (value.kind) {
    case 'simple':
      return enc.encode(`+${value.value}\r\n`)
    case 'error':
      return enc.encode(`-${value.prefix} ${value.message}\r\n`)
    case 'integer':
      return enc.encode(`:${value.value}\r\n`)
    case 'bigint':
      return enc.encode(`(${value.value.toString()}\r\n`)
    case 'bulk':
      return concatBytes([
        enc.encode(`$${value.bytes.byteLength}\r\n`),
        value.bytes,
        enc.encode('\r\n'),
      ])
    case 'null':
      return enc.encode('_\r\n')
    case 'boolean':
      return enc.encode(value.value ? '#t\r\n' : '#f\r\n')
    case 'double': {
      if (Number.isNaN(value.value)) {
        return enc.encode(',nan\r\n')
      }
      if (value.value === Number.POSITIVE_INFINITY) {
        return enc.encode(',inf\r\n')
      }
      if (value.value === Number.NEGATIVE_INFINITY) {
        return enc.encode(',-inf\r\n')
      }
      return enc.encode(`,${value.value}\r\n`)
    }
    case 'verbatim': {
      const prefix = enc.encode(`${value.format}:`)
      const totalLen = prefix.byteLength + value.bytes.byteLength
      return concatBytes([
        enc.encode(`=${totalLen}\r\n`),
        prefix,
        value.bytes,
        enc.encode('\r\n'),
      ])
    }
    case 'array': {
      const parts: Uint8Array[] = [enc.encode(`*${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item, enc))
        }
      }
      return concatBytes(parts)
    }
    case 'set': {
      const parts: Uint8Array[] = [enc.encode(`~${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item, enc))
        }
      }
      return concatBytes(parts)
    }
    case 'push': {
      const parts: Uint8Array[] = [enc.encode(`>${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item, enc))
        }
      }
      return concatBytes(parts)
    }
    case 'map': {
      const parts: Uint8Array[] = [enc.encode(`%${value.entries.length}\r\n`)]
      for (let i = 0; i < value.entries.length; i += 1) {
        const entry = value.entries[i]
        if (entry !== undefined) {
          parts.push(encodeValueWire(entry.key, enc))
          parts.push(encodeValueWire(entry.value, enc))
        }
      }
      return concatBytes(parts)
    }
  }
}

function generateRandomValue(
  rng: XorShift32,
  depth: number,
  enc: Utf8Encoder,
): RespValue {
  const maxKind = depth >= 3 ? 9 : 13
  const pick = rng.nextInt(maxKind)
  switch (pick) {
    case 0:
      return { kind: 'simple', value: randomSimpleString(rng) }
    case 1:
      return {
        kind: 'error',
        prefix: rng.nextInt(2) === 0 ? 'ERR' : 'WRONGTYPE',
        message: randomSimpleString(rng) || 'msg',
      }
    case 2: {
      const sign = rng.nextInt(2) === 0 ? 1 : -1
      return { kind: 'integer', value: sign * rng.nextInt(1_000_000) }
    }
    case 3: {
      const base = 9007199254740993n + BigInt(rng.nextInt(100_000))
      return { kind: 'bigint', value: rng.nextInt(2) === 0 ? base : -base }
    }
    case 4:
      return { kind: 'bulk', bytes: randomBinaryPayload(rng, enc) }
    case 5:
      return { kind: 'null' }
    case 6:
      return { kind: 'boolean', value: rng.nextInt(2) === 0 }
    case 7: {
      const special = rng.nextInt(5)
      if (special === 0) {
        return { kind: 'double', value: Number.POSITIVE_INFINITY }
      }
      if (special === 1) {
        return { kind: 'double', value: Number.NEGATIVE_INFINITY }
      }
      if (special === 2) {
        return { kind: 'double', value: Number.NaN }
      }
      return { kind: 'double', value: (rng.nextInt(200_000) - 100_000) / 100 }
    }
    case 8:
      return {
        kind: 'verbatim',
        format: rng.nextInt(2) === 0 ? 'txt' : 'mkd',
        bytes: randomBinaryPayload(rng, enc),
      }
    case 9: {
      const len = rng.nextRange(0, 4)
      const items: RespValue[] = []
      for (let i = 0; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1, enc))
      }
      return { kind: 'array', items }
    }
    case 10: {
      const len = rng.nextRange(0, 3)
      const entries: RespMapEntry[] = []
      for (let i = 0; i < len; i += 1) {
        entries.push({
          key: { kind: 'simple', value: `k${i}_${rng.nextInt(100)}` },
          value: generateRandomValue(rng, depth + 1, enc),
        })
      }
      return { kind: 'map', entries }
    }
    case 11: {
      const len = rng.nextRange(0, 3)
      const items: RespValue[] = []
      for (let i = 0; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1, enc))
      }
      return { kind: 'set', items }
    }
    default: {
      const len = rng.nextRange(1, 3)
      const items: RespValue[] = [{ kind: 'simple', value: 'pubsub' }]
      for (let i = 1; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1, enc))
      }
      return { kind: 'push', items }
    }
  }
}

function encodeAttrsWire(
  entries: readonly RespMapEntry[],
  enc: Utf8Encoder,
): Uint8Array {
  const parts: Uint8Array[] = [enc.encode(`|${entries.length}\r\n`)]
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i]
    if (entry !== undefined) {
      parts.push(encodeValueWire(entry.key, enc))
      parts.push(encodeValueWire(entry.value, enc))
    }
  }
  return concatBytes(parts)
}

function assertProtocolError(
  fn: () => void,
  expectedCode: number,
  label: string,
): void {
  let caught: unknown = undefined
  try {
    fn()
  } catch (err: unknown) {
    caught = err
  }
  assertTrue(
    caught instanceof RedisProtocolError,
    `${label}: expected RedisProtocolError, got ${String(caught)}`,
  )
  if (caught instanceof RedisProtocolError) {
    assertEq(caught.code, expectedCode, `${label} code`)
  }
}

function assertInvalidConfig(fn: () => void, label: string): void {
  let caught: unknown = undefined
  try {
    fn()
  } catch (err: unknown) {
    caught = err
  }
  assertTrue(
    caught instanceof RedisConnectionError,
    `${label}: expected RedisConnectionError, got ${String(caught)}`,
  )
  if (caught instanceof RedisConnectionError) {
    assertEq(caught.code, ERR_INVALID_CONFIG, `${label} code`)
  }
}

function runOfflineConformance(): void {
  const enc = new TextEncoder()

  // 1. 1-byte fragmentation fuzzing of RESP2 & RESP3 nested replies (all 16 prefixes)
  const rng = new XorShift32(0x13579bdf)
  const expected: RespReply[] = []
  const wireChunks: Uint8Array[] = []
  for (let i = 0; i < 200; i += 1) {
    if (i % 17 === 0) {
      wireChunks.push(enc.encode('$-1\r\n'))
      expected.push({ value: { kind: 'null' }, attrs: null })
    } else if (i % 19 === 0) {
      wireChunks.push(enc.encode('*-1\r\n'))
      expected.push({ value: { kind: 'null' }, attrs: null })
    } else if (i % 23 === 0) {
      const body = `SYNTAX err_${i}`
      wireChunks.push(enc.encode(`!${body.length}\r\n${body}\r\n`))
      expected.push({
        value: { kind: 'error', prefix: 'SYNTAX', message: `err_${i}` },
        attrs: null,
      })
    } else {
      const value = generateRandomValue(rng, 0, enc)
      const valueWire = encodeValueWire(value, enc)
      if (i % 5 === 0) {
        const attrs: RespMapEntry[] = [
          { key: { kind: 'simple', value: 'seq' }, value: { kind: 'integer', value: i } },
          { key: { kind: 'simple', value: 'tag' }, value: { kind: 'bulk', bytes: enc.encode(`attr_${i}`) } },
        ]
        wireChunks.push(concatBytes([encodeAttrsWire(attrs, enc), valueWire]))
        expected.push({ value, attrs })
      } else {
        wireChunks.push(valueWire)
        expected.push({ value, attrs: null })
      }
    }
  }
  const streamWire = concatBytes(wireChunks)

  const singleShot = new RespDecoder().decodeAll(streamWire)
  assertRepliesEq(singleShot, expected, 'single-shot RESP')

  const dec1 = new RespDecoder()
  const split1: RespReply[] = []
  for (let offset = 0; offset < streamWire.byteLength; offset += 1) {
    dec1.feed(streamWire.subarray(offset, offset + 1), (r) => {
      split1.push(r)
    })
  }
  assertRepliesEq(split1, expected, '1-byte split RESP')

  // 2. Adversarial malformed wire frames (2001, 2002, 2003)
  const badPrefixes: readonly string[] = ['?hello\r\n', '@foo\r\n', 'x\r\n', '\x00\r\n']
  for (let i = 0; i < badPrefixes.length; i += 1) {
    const frame = badPrefixes[i]
    if (frame !== undefined) {
      assertProtocolError(
        () => {
          new RespDecoder().decodeAll(enc.encode(frame))
        },
        ERR_INVALID_PREFIX,
        `badPrefix[${i}]`,
      )
    }
  }

  const badProtocol: readonly string[] = [
    '+OK\n',
    ':123\n',
    '$3\r\nabc\n',
    '$-2\r\n',
    '*-2\r\n',
    ',12abc\r\n',
    ',abc\r\n',
    ',1.2e\r\n',
    '(123x\r\n',
    '(-\r\n',
    '#x\r\n',
    '_x\r\n',
    '=3\r\nabc\r\n',
    '=5\r\ntxt!a\r\n',
  ]
  for (let i = 0; i < badProtocol.length; i += 1) {
    const frame = badProtocol[i]
    if (frame !== undefined) {
      assertProtocolError(
        () => {
          new RespDecoder().decodeAll(enc.encode(frame))
        },
        ERR_INVALID_PROTOCOL,
        `badProtocol[${i}]`,
      )
    }
  }

  assertProtocolError(
    () => {
      new RespDecoder().decodeAll(enc.encode('*2000000000\r\n'))
    },
    ERR_LIMIT_EXCEEDED,
    'oversized array',
  )
  assertProtocolError(
    () => {
      new RespDecoder().decodeAll(enc.encode('$600000000\r\n'))
    },
    ERR_LIMIT_EXCEEDED,
    'oversized bulk',
  )
  const depth64 = '*1\r\n'.repeat(64) + ':1\r\n'
  assertEq(new RespDecoder().decodeAll(enc.encode(depth64)).length, 1, 'depth 64 ok')
  const depth65 = '*1\r\n'.repeat(65) + ':1\r\n'
  assertProtocolError(
    () => {
      new RespDecoder().decodeAll(enc.encode(depth65))
    },
    ERR_LIMIT_EXCEEDED,
    'depth 65',
  )

  // 3. Oversized >64 KiB buffer shrinking to <= 16384 on 3-byte trailing partial and 0 when drained
  const payloadSize = 96_000
  const header = enc.encode(`$${payloadSize}\r\n`)
  const body = new Uint8Array(payloadSize)
  body.fill(0x78)
  const crlf = enc.encode('\r\n')

  const decTail = new RespDecoder()
  const tailReplies: RespReply[] = []
  decTail.feed(header, (r) => tailReplies.push(r))
  decTail.feed(body, (r) => tailReplies.push(r))
  assertTrue(decTail.bufferByteLength > 65_536, 'oversized buffer allocated')

  decTail.feed(concatBytes([crlf, enc.encode('+OK')]), (r) => tailReplies.push(r))
  assertEq(tailReplies.length, 1, 'tailReplies count after large bulk')
  assertTrue(
    decTail.bufferByteLength <= 16_384,
    `shrunk buffer <= 16384 (got ${decTail.bufferByteLength})`,
  )

  decTail.feed(enc.encode('\r\n'), (r) => tailReplies.push(r))
  assertEq(tailReplies.length, 2, 'tailReplies count after +OK')
  assertTrue(
    tailReplies[1]?.value.kind === 'simple' && tailReplies[1].value.value === 'OK',
    'trailing partial +OK decoded',
  )
  assertTrue(
    decTail.bufferByteLength <= 16_384,
    `buffer stays <= 16384 after tail drain (got ${decTail.bufferByteLength})`,
  )

  const decDrain = new RespDecoder()
  const drainedReplies: RespReply[] = []
  decDrain.feed(header, (r) => drainedReplies.push(r))
  decDrain.feed(body, (r) => drainedReplies.push(r))
  decDrain.feed(crlf, (r) => drainedReplies.push(r))
  assertEq(drainedReplies.length, 1, 'drainedReplies count')
  assertEq(decDrain.bufferByteLength, 0, 'full drain resets buffer to 0')

  // 4. URI conformance
  const plain = parseRedisUrl('redis://127.0.0.1:6380/4')
  assertEq(plain.endpoint.kind, 'tcp', 'plain scheme')
  if (plain.endpoint.kind === 'tcp') {
    assertEq(plain.endpoint.host, '127.0.0.1', 'plain host')
    assertEq(plain.endpoint.port, 6380, 'plain port')
  }
  assertEq(plain.db, 4, 'plain db')

  const tlsUrl = parseRedisUrl('rediss://[2001:db8::1]')
  assertEq(tlsUrl.endpoint.kind, 'tls', 'rediss IPv6 kind')
  if (tlsUrl.endpoint.kind === 'tls') {
    assertEq(tlsUrl.endpoint.host, '2001:db8::1', 'rediss IPv6 host')
    assertEq(tlsUrl.endpoint.port, 6379, 'rediss IPv6 default port')
  }

  const unixUrl = parseRedisUrl('redis+unix://admin:s%40cret@/tmp/redis%20main.sock?db=3')
  assertEq(unixUrl.endpoint.kind, 'unix', 'unix kind')
  if (unixUrl.endpoint.kind === 'unix') {
    assertEq(unixUrl.endpoint.path, '/tmp/redis main.sock', 'unix path')
  }
  assertEq(unixUrl.username, 'admin', 'unix username')
  assertEq(unixUrl.password, 's@cret', 'unix password')
  assertEq(unixUrl.db, 3, 'unix db')

  const encoded = parseRedisUrl('redis://u%40ser%3A1:p%40ss%3A%2F%3F%23word@127.0.0.1:6379/0')
  assertEq(encoded.username, 'u@ser:1', 'percent username')
  assertEq(encoded.password, 'p@ss:/?#word', 'percent password')

  const resolved = resolveRedisConfig({
    url: 'redis://localhost:6379/1?protocol=2&readOnly=true',
    db: 9,
    protocol: 3,
    readOnly: false,
  })
  assertEq(resolved.db, 9, 'resolved db override')
  assertEq(resolved.protocol, 3, 'resolved protocol override')
  assertEq(resolved.readOnly, false, 'resolved readOnly override')

  const badUrls: readonly string[] = [
    '',
    'http://localhost:6379',
    'redis://localhost:0',
    'redis://localhost:65536',
    'redis://user:%ZZ@localhost:6379',
    'redis://[::1',
    'redis+unix://',
    'redis://localhost:6379/notadb',
    'redis://localhost:6379?protocol=4',
  ]
  for (let i = 0; i < badUrls.length; i += 1) {
    const u = badUrls[i]
    if (u !== undefined) {
      assertInvalidConfig(() => {
        parseRedisUrl(u)
      }, `badUrl[${i}]`)
    }
  }

  // 5. UTF-8 CRC16-CCITT & {hashTag} slot conformance
  assertEq(crc16Ccitt(enc.encode('123456789')), 0x31c3, 'CRC16-CCITT vector')
  assertEq(keySlot('123456789'), 0x31c3 & (CLUSTER_SLOTS - 1), 'keySlot 123456789')
  assertEq(keySlot('{user1000}.following'), keySlot('{user1000}.followers'), 'hashTag match')
  assertEq(keySlot('{user1000}.following'), keySlot('user1000'), 'hashTag inner')
  assertEq(
    keySlot('foo{}{bar}'),
    crc16Ccitt(enc.encode('foo{}{bar}')) & 0x3fff,
    'empty hashTag hashes full key',
  )
  assertEq(
    keySlot('foo{{bar}}zap'),
    crc16Ccitt(enc.encode('{bar')) & 0x3fff,
    'nested brace hashTag',
  )
  assertEq(keySlot('prefix:{🚀}:a'), keySlot('other:{🚀}:b'), 'UTF-8 emoji hashTag')
  assertEq(keySlot('ユーザー:{東京}:1'), keySlot('別キー:{東京}:2'), 'UTF-8 CJK hashTag')

  const sameSlot = extractCommandSlot(
    { kind: 'multi', keys: ['{same}:a', enc.encode('{same}:b')] },
    enc,
  )
  assertTrue(
    sameSlot.kind === 'slot' && sameSlot.slot === keySlot('same', enc),
    'extractCommandSlot same-slot',
  )
  const crossSlot = extractCommandSlot(
    { kind: 'multi', keys: ['{slot-a}:1', '{slot-b}:2'] },
    enc,
  )
  assertEq(crossSlot.kind, 'cross-slot', 'extractCommandSlot cross-slot')
}

function parsePort(raw: string | undefined, fallback: number): number {
  if (raw === undefined) {
    return fallback
  }
  const n = Number(raw)
  return Number.isInteger(n) && n > 0 ? n : fallback
}

async function assertHandshakeFailure(
  client: RedisClient,
  label: string,
): Promise<void> {
  let caught: unknown = undefined
  try {
    await client.connect()
  } catch (err: unknown) {
    caught = err
  } finally {
    await client.close()
  }
  assertTrue(
    caught instanceof RedisConnectionError,
    `${label}: expected RedisConnectionError, got ${String(caught)}`,
  )
  if (caught instanceof RedisConnectionError) {
    assertEq(caught.code, ERR_HANDSHAKE_FAILED, `${label} code 1003`)
  }
}

async function runLiveTlsConformance(): Promise<void> {
  const host = env['REDIS_TLS_HOST']
  if (host === undefined) {
    return
  }

  const plainPort = parsePort(env['REDIS_PLAIN_PORT'], 16381)
  const mtlsPort = parsePort(env['REDIS_MTLS_PORT'], 16382)
  const wrongHostPort = parsePort(env['REDIS_WRONGHOST_PORT'], 16383)
  const untrustedPort = parsePort(env['REDIS_UNTRUSTED_PORT'], 16384)
  const expiredPort = parsePort(env['REDIS_EXPIRED_PORT'], 16385)
  const caFile = env['REDIS_CA_FILE'] ?? ''
  const clientCertFile = env['REDIS_CLIENT_CERT_FILE'] ?? ''
  const clientKeyFile = env['REDIS_CLIENT_KEY_FILE'] ?? ''

  const ca = readFileSync(caFile)
  const cert = readFileSync(clientCertFile)
  const key = readFileSync(clientKeyFile)

  // 1. Valid CA + mTLS cert -> PING == 'PONG'
  const validMtls = new RedisClient({
    host,
    port: mtlsPort,
    tls: { ca, cert, key, rejectUnauthorized: true },
    connectTimeoutMs: 5_000,
    reconnect: false,
  })
  try {
    await validMtls.connect()
    assertEq(await validMtls.ping(), 'PONG', 'valid mTLS PING')
  } finally {
    await validMtls.close()
  }

  // 2. Missing client cert -> 1003
  await assertHandshakeFailure(
    new RedisClient({
      host,
      port: mtlsPort,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    }),
    'missing client cert',
  )

  // 3. Wrong-host cert (verify-full -> 1003; verify-ca -> PONG)
  await assertHandshakeFailure(
    new RedisClient({
      host,
      port: wrongHostPort,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    }),
    'wrong-host verify-full',
  )

  const verifyCa = new RedisClient({
    host,
    port: wrongHostPort,
    tls: {
      ca,
      rejectUnauthorized: true,
      checkServerIdentity: () => undefined,
    },
    connectTimeoutMs: 5_000,
    reconnect: false,
  })
  try {
    await verifyCa.connect()
    assertEq(await verifyCa.ping(), 'PONG', 'wrong-host verify-ca PING')
  } finally {
    await verifyCa.close()
  }

  // 4. Untrusted CA (rejectUnauthorized: true -> 1003; false -> PONG)
  await assertHandshakeFailure(
    new RedisClient({
      host,
      port: untrustedPort,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    }),
    'untrusted CA strict',
  )

  const insecure = new RedisClient({
    host,
    port: untrustedPort,
    tls: { rejectUnauthorized: false },
    connectTimeoutMs: 5_000,
    reconnect: false,
  })
  try {
    await insecure.connect()
    assertEq(await insecure.ping(), 'PONG', 'untrusted CA insecure PING')
  } finally {
    await insecure.close()
  }

  // 5. Expired cert -> 1003
  await assertHandshakeFailure(
    new RedisClient({
      host,
      port: expiredPort,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    }),
    'expired cert',
  )

  // 6. TLS vs plaintext -> 1003 or 3001
  const tlsVsPlain = new RedisClient({
    host,
    port: plainPort,
    tls: { ca, rejectUnauthorized: true },
    connectTimeoutMs: 1_000,
    reconnect: false,
  })
  let plainCaught: unknown = undefined
  try {
    await tlsVsPlain.connect()
  } catch (err: unknown) {
    plainCaught = err
  } finally {
    await tlsVsPlain.close()
  }
  const okPlainErr =
    (plainCaught instanceof RedisConnectionError &&
      plainCaught.code === ERR_HANDSHAKE_FAILED) ||
    (plainCaught instanceof RedisTimeoutError &&
      plainCaught.code === ERR_CONNECT_TIMEOUT)
  assertTrue(
    okPlainErr,
    `TLS vs plaintext expected 1003 or 3001, got ${String(plainCaught)}`,
  )
}

async function main(): Promise<void> {
  runOfflineConformance()
  await runLiveTlsConformance()
  console.log('hyper-redis native conformance: ALL PASS')
  exit(0)
}

main().catch((err: unknown) => {
  console.error(err)
  exit(1)
})
