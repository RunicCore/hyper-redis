import assert from 'node:assert/strict'
import net from 'node:net'
import type { AddressInfo } from 'node:net'
import { describe, it } from 'node:test'

import { RedisClient } from '../../src/client/index.ts'
import {
  ERR_INT_OVERFLOW,
  ERR_INVALID_PREFIX,
  ERR_INVALID_PROTOCOL,
  ERR_LIMIT_EXCEEDED,
  ERR_UNEXPECTED_REPLY,
  RedisProtocolError,
} from '../../src/errors.ts'
import { RespDecoder } from '../../src/resp/index.ts'
import type {
  RespMapEntry,
  RespReply,
  RespValue,
} from '../../src/resp/index.ts'

// ============================================================================
// Deterministic PRNG (xorshift32 — zero Math.random())
// ============================================================================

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

// ============================================================================
// Wire-frame helpers
// ============================================================================

const UTF8_ENC = new TextEncoder()

function utf8(text: string): Uint8Array {
  return UTF8_ENC.encode(text)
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

const ASCII_ALPHABET =
  'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-:./'

const UTF8_SAMPLES: readonly string[] = [
  'héllo wörld',
  '日本語テスト',
  '🚀🔥✨🎉',
  'Ελληνικά',
  'Кириллица',
  'emoji-mix-🧪-αβγ-中文',
]

function randomSimpleString(rng: XorShift32): string {
  const len = rng.nextRange(0, 16)
  let out = ''
  for (let i = 0; i < len; i += 1) {
    const idx = rng.nextInt(ASCII_ALPHABET.length)
    out += ASCII_ALPHABET.charAt(idx)
  }
  return out
}

function randomBinaryPayload(rng: XorShift32): Uint8Array {
  const mode = rng.nextInt(4)
  if (mode === 0) {
    // Embedded \r\n and \0 bytes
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
    const sample = UTF8_SAMPLES[rng.nextInt(UTF8_SAMPLES.length)] ?? 'utf8'
    return utf8(sample)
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

function encodeValueWire(value: RespValue): Uint8Array {
  switch (value.kind) {
    case 'simple':
      return utf8(`+${value.value}\r\n`)
    case 'error':
      return utf8(`-${value.prefix} ${value.message}\r\n`)
    case 'integer':
      return utf8(`:${value.value}\r\n`)
    case 'bigint':
      return utf8(`(${value.value.toString()}\r\n`)
    case 'bulk':
      return concatBytes([
        utf8(`$${value.bytes.byteLength}\r\n`),
        value.bytes,
        utf8('\r\n'),
      ])
    case 'null':
      return utf8('_\r\n')
    case 'boolean':
      return utf8(value.value ? '#t\r\n' : '#f\r\n')
    case 'double': {
      if (Number.isNaN(value.value)) {
        return utf8(',nan\r\n')
      }
      if (value.value === Number.POSITIVE_INFINITY) {
        return utf8(',inf\r\n')
      }
      if (value.value === Number.NEGATIVE_INFINITY) {
        return utf8(',-inf\r\n')
      }
      return utf8(`,${value.value}\r\n`)
    }
    case 'verbatim': {
      const prefix = utf8(`${value.format}:`)
      const totalLen = prefix.byteLength + value.bytes.byteLength
      return concatBytes([
        utf8(`=${totalLen}\r\n`),
        prefix,
        value.bytes,
        utf8('\r\n'),
      ])
    }
    case 'array': {
      const parts: Uint8Array[] = [utf8(`*${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item))
        }
      }
      return concatBytes(parts)
    }
    case 'set': {
      const parts: Uint8Array[] = [utf8(`~${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item))
        }
      }
      return concatBytes(parts)
    }
    case 'push': {
      const parts: Uint8Array[] = [utf8(`>${value.items.length}\r\n`)]
      for (let i = 0; i < value.items.length; i += 1) {
        const item = value.items[i]
        if (item !== undefined) {
          parts.push(encodeValueWire(item))
        }
      }
      return concatBytes(parts)
    }
    case 'map': {
      const parts: Uint8Array[] = [utf8(`%${value.entries.length}\r\n`)]
      for (let i = 0; i < value.entries.length; i += 1) {
        const entry = value.entries[i]
        if (entry !== undefined) {
          parts.push(encodeValueWire(entry.key))
          parts.push(encodeValueWire(entry.value))
        }
      }
      return concatBytes(parts)
    }
  }
}

interface GeneratedFrame {
  readonly wire: Uint8Array
  readonly expected: RespReply
}

function generateRandomValue(rng: XorShift32, depth: number): RespValue {
  // Choose from all 13 RespValue variants; restrict containers at depth >= 3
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
      return {
        kind: 'bigint',
        value: rng.nextInt(2) === 0 ? base : -base,
      }
    }
    case 4:
      return { kind: 'bulk', bytes: randomBinaryPayload(rng) }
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
      const num = (rng.nextInt(200_000) - 100_000) / 100
      return { kind: 'double', value: num }
    }
    case 8:
      return {
        kind: 'verbatim',
        format: rng.nextInt(2) === 0 ? 'txt' : 'mkd',
        bytes: randomBinaryPayload(rng),
      }
    case 9: {
      const len = rng.nextRange(0, 4)
      const items: RespValue[] = []
      for (let i = 0; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1))
      }
      return { kind: 'array', items }
    }
    case 10: {
      const len = rng.nextRange(0, 3)
      const entries: RespMapEntry[] = []
      for (let i = 0; i < len; i += 1) {
        entries.push({
          key: { kind: 'simple', value: `k${i}_${rng.nextInt(100)}` },
          value: generateRandomValue(rng, depth + 1),
        })
      }
      return { kind: 'map', entries }
    }
    case 11: {
      const len = rng.nextRange(0, 3)
      const items: RespValue[] = []
      for (let i = 0; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1))
      }
      return { kind: 'set', items }
    }
    default: {
      const len = rng.nextRange(1, 3)
      const items: RespValue[] = [{ kind: 'simple', value: 'pubsub' }]
      for (let i = 1; i < len; i += 1) {
        items.push(generateRandomValue(rng, depth + 1))
      }
      return { kind: 'push', items }
    }
  }
}

function encodeAttrsWire(entries: readonly RespMapEntry[]): Uint8Array {
  const parts: Uint8Array[] = [utf8(`|${entries.length}\r\n`)]
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i]
    if (entry !== undefined) {
      parts.push(encodeValueWire(entry.key))
      parts.push(encodeValueWire(entry.value))
    }
  }
  return concatBytes(parts)
}

function generateFrameStrict(rng: XorShift32, index: number): GeneratedFrame {
  if (index % 17 === 0) {
    return {
      wire: utf8('$-1\r\n'),
      expected: { value: { kind: 'null' }, attrs: null },
    }
  }
  if (index % 19 === 0) {
    return {
      wire: utf8('*-1\r\n'),
      expected: { value: { kind: 'null' }, attrs: null },
    }
  }
  if (index % 23 === 0) {
    const body = `SYNTAX err_${index}`
    return {
      wire: utf8(`!${body.length}\r\n${body}\r\n`),
      expected: {
        value: { kind: 'error', prefix: 'SYNTAX', message: `err_${index}` },
        attrs: null,
      },
    }
  }

  const value = generateRandomValue(rng, 0)
  const valueWire = encodeValueWire(value)

  if (index % 5 === 0) {
    const attrEntries: RespMapEntry[] = [
      {
        key: { kind: 'simple', value: 'seq' },
        value: { kind: 'integer', value: index },
      },
      {
        key: { kind: 'simple', value: 'tag' },
        value: { kind: 'bulk', bytes: utf8(`attr_${index}`) },
      },
    ]
    return {
      wire: concatBytes([encodeAttrsWire(attrEntries), valueWire]),
      expected: { value, attrs: attrEntries },
    }
  }

  return {
    wire: valueWire,
    expected: { value, attrs: null },
  }
}

function assertProtocolErrorCode(fn: () => void, expectedCode: number): void {
  assert.throws(fn, (err: unknown) => {
    assert.equal(err instanceof RedisProtocolError, true)
    if (err instanceof RedisProtocolError) {
      assert.equal(err.code, expectedCode)
    }
    return true
  })
}

function feedByFixedStep(wire: Uint8Array, step: number): RespReply[] {
  const dec = new RespDecoder()
  const replies: RespReply[] = []
  for (let offset = 0; offset < wire.byteLength; offset += step) {
    const end = Math.min(wire.byteLength, offset + step)
    dec.feed(wire.subarray(offset, end), (reply) => {
      replies.push(reply)
    })
  }
  return replies
}

function feedByRandomChunks(wire: Uint8Array, rng: XorShift32): RespReply[] {
  const dec = new RespDecoder()
  const replies: RespReply[] = []
  let offset = 0
  while (offset < wire.byteLength) {
    const chunkLen = rng.nextRange(1, 17)
    const end = Math.min(wire.byteLength, offset + chunkLen)
    dec.feed(wire.subarray(offset, end), (reply) => {
      replies.push(reply)
    })
    offset = end
  }
  return replies
}

// ============================================================================
// Live Loopback TCP Mock Server Helpers
// ============================================================================

interface LoopbackServer {
  readonly port: number
  close(): Promise<void>
}

async function startLoopbackServer(
  onConnection: (socket: net.Socket) => void,
): Promise<LoopbackServer> {
  const server = net.createServer(onConnection)
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => {
      server.removeListener('error', reject)
      resolve()
    })
  })
  const addr: string | AddressInfo | null = server.address()
  if (addr === null || typeof addr === 'string') {
    server.close()
    throw new Error('Expected TCP AddressInfo from loopback server')
  }
  return {
    port: addr.port,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => {
          resolve()
        })
      }),
  }
}

function writeOneByteAtATime(socket: net.Socket, payload: Uint8Array): void {
  let idx = 0
  const sendNext = (): void => {
    if (socket.destroyed || idx >= payload.byteLength) {
      return
    }
    const byte = payload.subarray(idx, idx + 1)
    idx += 1
    socket.write(byte, () => {
      if (idx < payload.byteLength && !socket.destroyed) {
        setImmediate(sendNext)
      }
    })
  }
  sendNext()
}

// ============================================================================
// Conformance Tests
// ============================================================================

describe('RESP2/RESP3 Fuzzing & Fragmentation Conformance', () => {
  it('decodes 240 deterministic nested RESP2/RESP3 frames across 1-byte, 2-byte, and random (1..17B) splits', () => {
    const rng = new XorShift32(0x13579bdf)
    const frames: GeneratedFrame[] = []
    for (let i = 0; i < 240; i += 1) {
      frames.push(generateFrameStrict(rng, i))
    }

    const expected: RespReply[] = []
    const wireChunks: Uint8Array[] = []
    for (let i = 0; i < frames.length; i += 1) {
      const f = frames[i]
      if (f !== undefined) {
        expected.push(f.expected)
        wireChunks.push(f.wire)
      }
    }
    const streamWire = concatBytes(wireChunks)

    // Reference single-shot decode
    const singleShot = new RespDecoder().decodeAll(streamWire)
    assert.equal(singleShot.length, frames.length)
    assert.deepEqual(singleShot, expected)

    // 1-byte boundary split
    const split1 = feedByFixedStep(streamWire, 1)
    assert.equal(split1.length, frames.length)
    assert.deepEqual(split1, expected)

    // 2-byte boundary split
    const split2 = feedByFixedStep(streamWire, 2)
    assert.equal(split2.length, frames.length)
    assert.deepEqual(split2, expected)

    // Random 1..17 byte chunk splits (3 different seeds)
    for (let run = 0; run < 3; run += 1) {
      const chunkRng = new XorShift32(0x9e3779b9 ^ (run + 1) * 0x85ebca6b)
      const splitRand = feedByRandomChunks(streamWire, chunkRng)
      assert.equal(splitRand.length, frames.length)
      assert.deepEqual(splitRand, expected)
    }
  })

  it('decodes live 1-byte-per-write loopback TCP stream in RedisClient synchronous hot path', async () => {
    const binaryPayload = new Uint8Array([
      0x00, 0x0d, 0x0a, 0x24, 0x39, 0x0d, 0x0a, 0x00, 0xf0, 0x9f, 0x9a, 0x80,
    ])
    const helloReply = utf8('%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n')
    const pingReply = utf8('+PONG\r\n')
    const bulkReply = concatBytes([
      utf8(`$${binaryPayload.byteLength}\r\n`),
      binaryPayload,
      utf8('\r\n'),
    ])
    const mapReply = utf8(
      '%2\r\n$5\r\nalpha\r\n$9\r\n日本語\r\n$4\r\nbeta\r\n$4\r\n🚀\r\n',
    )
    const intReply = utf8(':42\r\n')

    const scriptedReplies: readonly Uint8Array[] = [
      helloReply,
      pingReply,
      bulkReply,
      mapReply,
      intReply,
    ]

    const sockets: net.Socket[] = []
    const server = await startLoopbackServer((socket) => {
      sockets.push(socket)
      const reqDecoder = new RespDecoder()
      let replyIndex = 0
      socket.on('data', (chunk: Buffer) => {
        const bytes = new Uint8Array(
          chunk.buffer,
          chunk.byteOffset,
          chunk.byteLength,
        )
        reqDecoder.feed(bytes, () => {
          const reply = scriptedReplies[replyIndex]
          replyIndex += 1
          if (reply !== undefined) {
            writeOneByteAtATime(socket, reply)
          }
        })
      })
    })

    const client = new RedisClient({
      host: '127.0.0.1',
      port: server.port,
      protocol: 3,
      reconnect: false,
    })

    try {
      await client.connect()
      assert.equal(client.negotiatedProtocol, 3)

      const pong = await client.ping()
      assert.equal(pong, 'PONG')

      const gotBytes = await client.getBytes('bin:key')
      assert.deepEqual(gotBytes, binaryPayload)

      const gotMap = await client.hGetAll('utf8:hash')
      assert.equal(gotMap.get('alpha'), '日本語')
      assert.equal(gotMap.get('beta'), '🚀')

      const gotInt = await client.incr('counter')
      assert.equal(gotInt, 42)
    } finally {
      await client.close()
      for (let i = 0; i < sockets.length; i += 1) {
        sockets[i]?.destroy()
      }
      await server.close()
    }
  })

  it('rejects all adversarial malformed wire frames with exact protocol error codes', () => {
    // 2001: invalid prefix byte
    const badPrefixes = ['?hello\r\n', '@foo\r\n', 'x\r\n', '\x00\r\n']
    for (let i = 0; i < badPrefixes.length; i += 1) {
      const frame = badPrefixes[i]
      if (frame !== undefined) {
        assertProtocolErrorCode(() => {
          new RespDecoder().decodeAll(utf8(frame))
        }, ERR_INVALID_PREFIX)
      }
    }

    // 2002: invalid framing / lengths / scalars / verbatim
    const badProtocolFrames = [
      '+OK\n', // missing \r before \n
      ':123\n', // missing \r before \n
      '$3\r\nabc\n', // missing \r after bulk payload
      '$-2\r\n', // negative bulk length
      '$-99\r\n', // negative bulk length
      '*-2\r\n', // negative array length
      '*-10\r\n', // negative array length
      ',12abc\r\n', // malformed double
      ',abc\r\n', // malformed double
      ',1.2e\r\n', // malformed double exponent
      '(123x\r\n', // malformed bigint
      '(-\r\n', // empty negative bigint
      '#x\r\n', // malformed boolean
      '#true\r\n', // malformed boolean
      '_x\r\n', // non-empty RESP3 null
      '=3\r\nabc\r\n', // verbatim shorter than 4 bytes
      '=5\r\ntxt!a\r\n', // verbatim missing ':' at index 3
    ]
    for (let i = 0; i < badProtocolFrames.length; i += 1) {
      const frame = badProtocolFrames[i]
      if (frame !== undefined) {
        assertProtocolErrorCode(() => {
          new RespDecoder().decodeAll(utf8(frame))
        }, ERR_INVALID_PROTOCOL)
      }
    }

    // 2003: oversized lengths rejected BEFORE allocation + nesting depth 65 rejected
    assertProtocolErrorCode(() => {
      new RespDecoder().decodeAll(utf8('*2000000000\r\n'))
    }, ERR_LIMIT_EXCEEDED)

    assertProtocolErrorCode(() => {
      new RespDecoder().decodeAll(utf8('$600000000\r\n'))
    }, ERR_LIMIT_EXCEEDED)

    // Nesting depth 64 succeeds, 65 fails with 2003
    const depth64 = '*1\r\n'.repeat(64) + ':1\r\n'
    const okReplies = new RespDecoder().decodeAll(utf8(depth64))
    assert.equal(okReplies.length, 1)

    const depth65 = '*1\r\n'.repeat(65) + ':1\r\n'
    assertProtocolErrorCode(() => {
      new RespDecoder().decodeAll(utf8(depth65))
    }, ERR_LIMIT_EXCEEDED)
  })

  it('separates per-command decode errors (2004/2005) from fatal framing errors (2001) over live TCP', async () => {
    const helloReply = utf8('%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n')
    const scriptedReplies: readonly Uint8Array[] = [
      helloReply,
      // 1. Triggers 2004 ERR_INT_OVERFLOW on incr()
      utf8(':9007199254740992\r\n'),
      // 2. Subsequent command proves connection stayed synchronized
      utf8('+PONG\r\n'),
      // 3. Triggers 2005 ERR_UNEXPECTED_REPLY on incr()
      utf8('+NOT_AN_INTEGER\r\n'),
      // 4. Connection STILL synchronized
      utf8('+STILL_SYNCED\r\n'),
      // 5. Malformed wire frame triggers fatal 2001 and closes socket
      utf8('?CORRUPT_FRAME\r\n'),
    ]

    const sockets: net.Socket[] = []
    let socketClosedCount = 0
    const server = await startLoopbackServer((socket) => {
      sockets.push(socket)
      socket.on('close', () => {
        socketClosedCount += 1
      })
      const reqDecoder = new RespDecoder()
      let replyIndex = 0
      socket.on('data', (chunk: Buffer) => {
        const bytes = new Uint8Array(
          chunk.buffer,
          chunk.byteOffset,
          chunk.byteLength,
        )
        reqDecoder.feed(bytes, () => {
          const reply = scriptedReplies[replyIndex]
          replyIndex += 1
          if (reply !== undefined) {
            socket.write(reply)
          }
        })
      })
    })

    const client = new RedisClient({
      host: '127.0.0.1',
      port: server.port,
      protocol: 3,
      reconnect: false,
    })

    try {
      await client.connect()

      // 2004 overflow decode error leaves connection healthy
      await assert.rejects(
        () => client.incr('overflow-key'),
        (err: unknown) =>
          err instanceof RedisProtocolError && err.code === ERR_INT_OVERFLOW,
      )
      assert.equal(client.status, 'ready')
      assert.equal(await client.ping(), 'PONG')

      // 2005 unexpected reply shape leaves connection healthy
      await assert.rejects(
        () => client.incr('bad-shape-key'),
        (err: unknown) =>
          err instanceof RedisProtocolError &&
          err.code === ERR_UNEXPECTED_REPLY,
      )
      assert.equal(client.status, 'ready')
      assert.equal(await client.ping(), 'STILL_SYNCED')

      // Fatal wire framing corruption fails with 2001 and closes socket
      await assert.rejects(
        () => client.ping(),
        (err: unknown) =>
          err instanceof RedisProtocolError && err.code === ERR_INVALID_PREFIX,
      )

      // Allow socket close event to propagate
      await new Promise<void>((resolve) => {
        setTimeout(resolve, 30)
      })
      assert.equal(client.status === 'ready', false)
      assert.equal(socketClosedCount >= 1, true)
    } finally {
      await client.close()
      for (let i = 0; i < sockets.length; i += 1) {
        sockets[i]?.destroy()
      }
      await server.close()
    }
  })

  it('shrinks oversized decoder buffer to <= 16384 bytes on 3-byte trailing partial packet and to 0 when drained', () => {
    const payloadSize = 96_000
    const header = utf8(`$${payloadSize}\r\n`)
    const body = new Uint8Array(payloadSize)
    body.fill(0x78)
    const crlf = utf8('\r\n')

    // Trailing 3-byte partial packet ("+OK") must not pin the >64 KiB backing buffer
    const decTail = new RespDecoder()
    const replies: RespReply[] = []
    decTail.feed(header, (r) => replies.push(r))
    decTail.feed(body, (r) => replies.push(r))
    assert.equal(decTail.bufferByteLength > 65_536, true)

    const endPlusPartial = concatBytes([crlf, utf8('+OK')])
    decTail.feed(endPlusPartial, (r) => replies.push(r))
    assert.equal(replies.length, 1)
    assert.equal(
      decTail.bufferByteLength <= 16_384,
      true,
      `Expected shrunk buffer <= 16384, got ${decTail.bufferByteLength}`,
    )

    // Finishing the trailing partial packet drains cleanly
    decTail.feed(utf8('\r\n'), (r) => replies.push(r))
    assert.equal(replies.length, 2)
    assert.deepEqual(replies[1], {
      value: { kind: 'simple', value: 'OK' },
      attrs: null,
    })

    // Full drain after >64 KiB payload resets buffer to 0 bytes
    const decDrain = new RespDecoder()
    const drainedReplies: RespReply[] = []
    decDrain.feed(header, (r) => drainedReplies.push(r))
    decDrain.feed(body, (r) => drainedReplies.push(r))
    assert.equal(decDrain.bufferByteLength > 65_536, true)
    decDrain.feed(crlf, (r) => drainedReplies.push(r))
    assert.equal(drainedReplies.length, 1)
    assert.equal(decDrain.bufferByteLength, 0)
  })
})
