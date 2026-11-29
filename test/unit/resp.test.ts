import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import {
  ERR_INVALID_PREFIX,
  ERR_INVALID_PROTOCOL,
  ERR_LIMIT_EXCEEDED,
  RedisProtocolError,
} from '../../src/errors.ts'
import { RespDecoder, RespEncoder } from '../../src/resp/index.ts'
import type { RespReply } from '../../src/resp/index.ts'

function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text)
}

function asText(bytes: Uint8Array): string {
  return new TextDecoder('utf-8').decode(bytes)
}

function assertProtocolCode(fn: () => void, expectedCode: number): void {
  assert.throws(fn, (err: unknown) => {
    assert.equal(err instanceof RedisProtocolError, true)
    if (err instanceof RedisProtocolError) {
      assert.equal(err.code, expectedCode)
    }
    return true
  })
}

describe('RespEncoder', () => {
  it('encodes commands with strings, numbers, bigints, and owned Uint8Array copies', () => {
    const enc = new RespEncoder()
    const payload = new Uint8Array([0x61, 0x62, 0x63])
    const wire = enc.encodeCommand([
      'SET',
      'k',
      payload,
      42,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      Number.NaN,
      9007199254740993n,
    ])

    // Mutate caller buffer after encoding; wire bytes must be isolated.
    payload[0] = 0x7a
    payload[1] = 0x7a
    payload[2] = 0x7a

    assert.equal(
      asText(wire),
      '*8\r\n' +
        '$3\r\nSET\r\n' +
        '$1\r\nk\r\n' +
        '$3\r\nabc\r\n' +
        '$2\r\n42\r\n' +
        '$4\r\n+inf\r\n' +
        '$4\r\n-inf\r\n' +
        '$3\r\nnan\r\n' +
        '$16\r\n9007199254740993\r\n',
    )
  })

  it('packs multiple commands in a single encodeBatch allocation', () => {
    const enc = new RespEncoder()
    const batch = enc.encodeBatch([
      ['PING'],
      ['GET', 'hello'],
      ['INCR', 'counter'],
    ])
    assert.equal(
      asText(batch),
      '*1\r\n$4\r\nPING\r\n' +
        '*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n' +
        '*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n',
    )
  })
})

describe('RespDecoder', () => {
  it('decodes all 16 RESP2 and RESP3 wire prefixes', () => {
    const dec = new RespDecoder()
    const wire =
      '+OK\r\n' +
      '-WRONGTYPE wrong kind\r\n' +
      ':12345\r\n' +
      '$5\r\nhello\r\n' +
      '$-1\r\n' +
      '*2\r\n+a\r\n:1\r\n' +
      '*-1\r\n' +
      '_\r\n' +
      '#t\r\n' +
      '#f\r\n' +
      ',3.14\r\n' +
      ',inf\r\n' +
      ',+inf\r\n' +
      ',-inf\r\n' +
      ',nan\r\n' +
      '(123456789012345678901234567890\r\n' +
      '!21\r\nSYNTAX invalid syntax\r\n' +
      '=15\r\ntxt:Some string\r\n' +
      '%1\r\n+k\r\n:7\r\n' +
      '~2\r\n+x\r\n+y\r\n' +
      '>2\r\n+message\r\n$4\r\nnews\r\n' +
      '|1\r\n+ttl\r\n:60\r\n+VALUE\r\n'

    const replies = dec.decodeAll(utf8(wire))
    assert.equal(replies.length, 22)

    assert.deepEqual(replies[0], {
      value: { kind: 'simple', value: 'OK' },
      attrs: null,
    })
    assert.deepEqual(replies[1], {
      value: { kind: 'error', prefix: 'WRONGTYPE', message: 'wrong kind' },
      attrs: null,
    })
    assert.deepEqual(replies[2], {
      value: { kind: 'integer', value: 12345 },
      attrs: null,
    })
    assert.deepEqual(replies[3], {
      value: { kind: 'bulk', bytes: utf8('hello') },
      attrs: null,
    })
    assert.deepEqual(replies[4], { value: { kind: 'null' }, attrs: null })
    assert.deepEqual(replies[5], {
      value: {
        kind: 'array',
        items: [
          { kind: 'simple', value: 'a' },
          { kind: 'integer', value: 1 },
        ],
      },
      attrs: null,
    })
    assert.deepEqual(replies[6], { value: { kind: 'null' }, attrs: null })
    assert.deepEqual(replies[7], { value: { kind: 'null' }, attrs: null })
    assert.deepEqual(replies[8], {
      value: { kind: 'boolean', value: true },
      attrs: null,
    })
    assert.deepEqual(replies[9], {
      value: { kind: 'boolean', value: false },
      attrs: null,
    })
    assert.deepEqual(replies[10], {
      value: { kind: 'double', value: 3.14 },
      attrs: null,
    })
    assert.deepEqual(replies[11], {
      value: { kind: 'double', value: Number.POSITIVE_INFINITY },
      attrs: null,
    })
    assert.deepEqual(replies[12], {
      value: { kind: 'double', value: Number.POSITIVE_INFINITY },
      attrs: null,
    })
    assert.deepEqual(replies[13], {
      value: { kind: 'double', value: Number.NEGATIVE_INFINITY },
      attrs: null,
    })
    const nanReply = replies[14]
    assert.notEqual(nanReply, undefined)
    if (nanReply !== undefined && nanReply.value.kind === 'double') {
      assert.equal(Number.isNaN(nanReply.value.value), true)
    } else {
      assert.fail('Expected double NaN reply')
    }
    assert.deepEqual(replies[15], {
      value: { kind: 'bigint', value: 123456789012345678901234567890n },
      attrs: null,
    })
    assert.deepEqual(replies[16], {
      value: { kind: 'error', prefix: 'SYNTAX', message: 'invalid syntax' },
      attrs: null,
    })
    assert.deepEqual(replies[17], {
      value: { kind: 'verbatim', format: 'txt', bytes: utf8('Some string') },
      attrs: null,
    })
    assert.deepEqual(replies[18], {
      value: {
        kind: 'map',
        entries: [
          {
            key: { kind: 'simple', value: 'k' },
            value: { kind: 'integer', value: 7 },
          },
        ],
      },
      attrs: null,
    })
    assert.deepEqual(replies[19], {
      value: {
        kind: 'set',
        items: [
          { kind: 'simple', value: 'x' },
          { kind: 'simple', value: 'y' },
        ],
      },
      attrs: null,
    })
    assert.deepEqual(replies[20], {
      value: {
        kind: 'push',
        items: [
          { kind: 'simple', value: 'message' },
          { kind: 'bulk', bytes: utf8('news') },
        ],
      },
      attrs: null,
    })
    assert.deepEqual(replies[21], {
      value: { kind: 'simple', value: 'VALUE' },
      attrs: [
        {
          key: { kind: 'simple', value: 'ttl' },
          value: { kind: 'integer', value: 60 },
        },
      ],
    })
  })

  it('respects 64-bit safe integer boundaries', () => {
    const dec = new RespDecoder()
    const replies = dec.decodeAll(
      utf8(
        ':9007199254740991\r\n' +
          ':9007199254740992\r\n' +
          ':-9007199254740991\r\n' +
          ':-9007199254740992\r\n',
      ),
    )
    assert.deepEqual(replies[0]?.value, {
      kind: 'integer',
      value: Number.MAX_SAFE_INTEGER,
    })
    assert.deepEqual(replies[1]?.value, {
      kind: 'bigint',
      value: 9007199254740992n,
    })
    assert.deepEqual(replies[2]?.value, {
      kind: 'integer',
      value: Number.MIN_SAFE_INTEGER,
    })
    assert.deepEqual(replies[3]?.value, {
      kind: 'bigint',
      value: -9007199254740992n,
    })
  })

  it('binds attributes inside arrays without consuming array slots', () => {
    const dec = new RespDecoder()
    const replies = dec.decodeAll(
      utf8('*2\r\n|1\r\n+meta\r\n:1\r\n+first\r\n+second\r\n'),
    )
    assert.equal(replies.length, 1)
    assert.deepEqual(replies[0], {
      value: {
        kind: 'array',
        items: [
          { kind: 'simple', value: 'first' },
          { kind: 'simple', value: 'second' },
        ],
      },
      attrs: null,
    })
  })

  it('rejects malformed scalars, verbatim headers, CRLF, and unknown prefixes', () => {
    const invalidFrames = [
      ',abc\r\n',
      ',12px\r\n',
      ',\r\n',
      ',1e\r\n',
      '(abc\r\n',
      '(-\r\n',
      '(\r\n',
      '#x\r\n',
      '#true\r\n',
      '_extra\r\n',
      '=3\r\ntxt\r\n',
      '=5\r\ntxtX1\r\n',
      ':\r\n',
      ':-\r\n',
      ':12a\r\n',
      '+OK\n',
      '$3\r\nabcXX',
    ]

    for (const frame of invalidFrames) {
      const dec = new RespDecoder()
      assertProtocolCode(() => {
        dec.decodeAll(utf8(frame))
      }, ERR_INVALID_PROTOCOL)
    }

    const unknownDec = new RespDecoder()
    assertProtocolCode(() => {
      unknownDec.decodeAll(utf8('?hello\r\n'))
    }, ERR_INVALID_PREFIX)
  })

  it('enforces collection, bulk, and nesting limits before allocation', () => {
    const dec1 = new RespDecoder()
    assertProtocolCode(() => {
      dec1.decodeAll(utf8('*2000000000\r\n'))
    }, ERR_LIMIT_EXCEEDED)

    const dec2 = new RespDecoder()
    assertProtocolCode(() => {
      dec2.decodeAll(utf8('$600000000\r\n'))
    }, ERR_LIMIT_EXCEEDED)

    // 64 nested arrays allowed, 65 rejected
    const okNesting = '*1\r\n'.repeat(64) + '+leaf\r\n'
    const decOk = new RespDecoder()
    const okReplies = decOk.decodeAll(utf8(okNesting))
    assert.equal(okReplies.length, 1)

    const badNesting = '*1\r\n'.repeat(65) + '+leaf\r\n'
    const decBad = new RespDecoder()
    assertProtocolCode(() => {
      decBad.decodeAll(utf8(badNesting))
    }, ERR_LIMIT_EXCEEDED)

    // Attribute frames count toward nesting depth
    const attrNesting = '*1\r\n'.repeat(64) + '|1\r\n+k\r\n+v\r\n+leaf\r\n'
    const decAttr = new RespDecoder()
    assertProtocolCode(() => {
      decAttr.decodeAll(utf8(attrNesting))
    }, ERR_LIMIT_EXCEEDED)
  })

  it('decodes complex nested RESP3 payload split across 1-byte TCP chunks', () => {
    const wire = utf8(
      '|1\r\n+trace\r\n$3\r\nabc\r\n' +
        '%2\r\n' +
        '+items\r\n' +
        '*3\r\n$5\r\nhe\r\n!\r\n,1.25e2\r\n#t\r\n' +
        '+set\r\n' +
        '~2\r\n=8\r\nmkd:*hi*\r\n(-99999999999999999999\r\n' +
        '>2\r\n+invalidate\r\n*1\r\n$3\r\nfoo\r\n',
    )

    const wholeDec = new RespDecoder()
    const expected = wholeDec.decodeAll(wire)

    const fragDec = new RespDecoder()
    const actual: RespReply[] = []
    for (let i = 0; i < wire.byteLength; i += 1) {
      fragDec.feed(wire.subarray(i, i + 1), (r) => {
        actual.push(r)
      })
    }

    assert.equal(actual.length, 2)
    assert.deepEqual(actual, expected)
  })

  it('shrinks oversized buffers when drained and with a 3-byte trailing partial packet', () => {
    const bigLen = 80_000
    const header = utf8(`$${bigLen}\r\n`)
    const body = new Uint8Array(bigLen)
    body.fill(0x61)
    const crlf = utf8('\r\n')

    // Case 1: Drained after >64 KiB buffered payload
    const decDrained = new RespDecoder()
    const replies1: RespReply[] = []
    decDrained.feed(header, (r) => replies1.push(r))
    decDrained.feed(body.subarray(0, 40_000), (r) => replies1.push(r))
    assert.equal(decDrained.bufferByteLength > 0, true)
    decDrained.feed(body.subarray(40_000), (r) => replies1.push(r))
    assert.equal(decDrained.bufferByteLength > 65_536, true)
    decDrained.feed(crlf, (r) => replies1.push(r))
    assert.equal(replies1.length, 1)
    assert.equal(decDrained.bufferByteLength, 0)

    // Case 2: 3-byte trailing partial packet ("+OK") after >64 KiB buffered payload
    const decTail = new RespDecoder()
    const replies2: RespReply[] = []
    decTail.feed(header, (r) => replies2.push(r))
    decTail.feed(body, (r) => replies2.push(r))
    assert.equal(decTail.bufferByteLength > 65_536, true)
    const tailChunk = new Uint8Array(crlf.byteLength + 3)
    tailChunk.set(crlf, 0)
    tailChunk.set(utf8('+OK'), crlf.byteLength)
    decTail.feed(tailChunk, (r) => replies2.push(r))
    assert.equal(replies2.length, 1)
    assert.equal(decTail.bufferByteLength <= 16_384, true)

    // Complete the trailing "+OK"
    decTail.feed(utf8('\r\n'), (r) => replies2.push(r))
    assert.equal(replies2.length, 2)
    assert.deepEqual(replies2[1], {
      value: { kind: 'simple', value: 'OK' },
      attrs: null,
    })
  })

  it('separates framing corruption from onReply callback exceptions', () => {
    // Framing error marks decoder permanently corrupted until reset()
    const badDec = new RespDecoder()
    assertProtocolCode(() => {
      badDec.decodeAll(utf8('?bad\r\n'))
    }, ERR_INVALID_PREFIX)
    assertProtocolCode(() => {
      badDec.decodeAll(utf8('+OK\r\n'))
    }, ERR_INVALID_PROTOCOL)

    badDec.reset()
    assert.deepEqual(badDec.decodeAll(utf8('+OK\r\n')), [
      { value: { kind: 'simple', value: 'OK' }, attrs: null },
    ])

    // onReply error must NOT corrupt decoder or lose subsequent replies
    const okDec = new RespDecoder()
    const seen: RespReply[] = []
    let threw = false
    assert.throws(
      () => {
        okDec.feed(utf8('+FIRST\r\n+SECOND\r\n'), (reply) => {
          seen.push(reply)
          if (!threw) {
            threw = true
            throw new Error('handler boom')
          }
        })
      },
      { message: 'handler boom' },
    )
    assert.equal(seen.length, 1)
    assert.deepEqual(seen[0], {
      value: { kind: 'simple', value: 'FIRST' },
      attrs: null,
    })

    // Subsequent feed continues synchronized from "+SECOND\r\n"
    okDec.feed(utf8('+THIRD\r\n'), (reply) => {
      seen.push(reply)
    })
    assert.equal(seen.length, 3)
    assert.deepEqual(seen[1], {
      value: { kind: 'simple', value: 'SECOND' },
      attrs: null,
    })
    assert.deepEqual(seen[2], {
      value: { kind: 'simple', value: 'THIRD' },
      attrs: null,
    })
  })
})
