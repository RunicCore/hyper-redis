import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import {
  CLUSTER_SLOTS,
  crc16Ccitt,
  extractCommandSlot,
  keySlot,
} from '../../src/cluster/crc16.ts'
import { parseRedisUrl, resolveRedisConfig } from '../../src/config.ts'
import { ERR_INVALID_CONFIG, RedisConnectionError } from '../../src/errors.ts'

function assertInvalidConfig(fn: () => void): void {
  assert.throws(fn, (err: unknown) => {
    assert.equal(err instanceof RedisConnectionError, true)
    if (err instanceof RedisConnectionError) {
      assert.equal(err.code, ERR_INVALID_CONFIG)
    }
    return true
  })
}

describe('Redis URI Conformance Matrix', () => {
  it('parses redis://, rediss://, and redis+unix:// schemes with defaults and IPv6 hosts', () => {
    const plain = parseRedisUrl('redis://127.0.0.1:6380/4')
    assert.deepEqual(plain.endpoint, {
      kind: 'tcp',
      host: '127.0.0.1',
      port: 6380,
    })
    assert.equal(plain.db, 4)

    const tlsDefault = parseRedisUrl('rediss://redis.internal')
    assert.deepEqual(tlsDefault.endpoint, {
      kind: 'tls',
      host: 'redis.internal',
      port: 6379,
      tls: {},
    })
    assert.equal(tlsDefault.db, undefined)

    const ipv6WithPort = parseRedisUrl('redis://[::1]:6379/2')
    assert.deepEqual(ipv6WithPort.endpoint, {
      kind: 'tcp',
      host: '::1',
      port: 6379,
    })
    assert.equal(ipv6WithPort.db, 2)

    const ipv6DefaultPort = parseRedisUrl('rediss://[2001:db8::1]')
    assert.deepEqual(ipv6DefaultPort.endpoint, {
      kind: 'tls',
      host: '2001:db8::1',
      port: 6379,
      tls: {},
    })

    const unix = parseRedisUrl('redis+unix:///var/run/redis/redis-server.sock')
    assert.deepEqual(unix.endpoint, {
      kind: 'unix',
      path: '/var/run/redis/redis-server.sock',
    })

    const unixAuth = parseRedisUrl(
      'redis+unix://admin:s%40cret@/tmp/redis%20main.sock?db=3',
    )
    assert.deepEqual(unixAuth.endpoint, {
      kind: 'unix',
      path: '/tmp/redis main.sock',
    })
    assert.equal(unixAuth.username, 'admin')
    assert.equal(unixAuth.password, 's@cret')
    assert.equal(unixAuth.db, 3)
  })

  it('parses :pass@, user:pass@, and percent-encoded @:/?# in username and password', () => {
    const passOnly = parseRedisUrl('redis://:onlypass@127.0.0.1:6379')
    assert.equal(passOnly.username, undefined)
    assert.equal(passOnly.password, 'onlypass')

    const userPass = parseRedisUrl('redis://appuser:apppass@127.0.0.1:6379')
    assert.equal(userPass.username, 'appuser')
    assert.equal(userPass.password, 'apppass')

    const encoded = parseRedisUrl(
      'redis://u%40ser%3A1:p%40ss%3A%2F%3F%23word@127.0.0.1:6379/0',
    )
    assert.equal(encoded.username, 'u@ser:1')
    assert.equal(encoded.password, 'p@ss:/?#word')
    assert.equal(encoded.db, 0)
  })

  it('parses database indices /0 through /15 and query overrides', () => {
    for (let db = 0; db <= 15; db += 1) {
      const parsed = parseRedisUrl(`redis://localhost:6379/${db}`)
      assert.equal(parsed.db, db)
    }

    const withQuery = parseRedisUrl(
      'redis://localhost:6379/1?db=7&username=qUser&password=q%23Pass&clientName=svc-1&protocol=2&family=6&connectTimeoutMs=2500&commandTimeoutMs=4000&readOnly=true',
    )
    assert.equal(withQuery.db, 7)
    assert.equal(withQuery.username, 'qUser')
    assert.equal(withQuery.password, 'q#Pass')
    assert.equal(withQuery.clientName, 'svc-1')
    assert.equal(withQuery.protocol, 2)
    assert.equal(withQuery.family, 6)
    assert.equal(withQuery.connectTimeoutMs, 2500)
    assert.equal(withQuery.commandTimeoutMs, 4000)
    assert.equal(withQuery.readOnly, true)

    // Explicit config options override URL query parameters
    const resolved = resolveRedisConfig({
      url: 'redis://localhost:6379/1?protocol=2&readOnly=true',
      db: 9,
      protocol: 3,
      readOnly: false,
    })
    assert.equal(resolved.db, 9)
    assert.equal(resolved.protocol, 3)
    assert.equal(resolved.readOnly, false)
  })

  it('rejects malformed URIs, bad schemes, invalid ports, bad percent encoding, unclosed IPv6, and empty unix paths with ERR_INVALID_CONFIG (1007)', () => {
    const invalidUrls: readonly string[] = [
      '',
      'localhost:6379',
      'http://localhost:6379',
      'https://localhost:6379',
      'tcp://localhost:6379',
      'redis://localhost:0',
      'redis://localhost:65536',
      'redis://localhost:99999',
      'redis://localhost:abc',
      'redis://localhost:',
      'redis://user:%ZZ@localhost:6379',
      'redis://user%2@localhost:6379',
      'redis://[::1',
      'redis://[::1]:0',
      'redis://[::1]:65536',
      'redis://[]',
      'redis://::1:6379',
      'redis+unix://',
      'redis+unix://?db=0',
      'redis://localhost:6379/notadb',
      'redis://localhost:6379?protocol=4',
      'redis://localhost:6379?family=5',
      'redis://localhost:6379?readOnly=maybe',
    ]

    for (let i = 0; i < invalidUrls.length; i += 1) {
      const url = invalidUrls[i]
      if (url !== undefined) {
        assertInvalidConfig(() => {
          parseRedisUrl(url)
        })
      }
    }
  })
})

describe('UTF-8 CRC16-CCITT & Redis Cluster Hash-Tag Conformance', () => {
  it('matches standard CRC16-CCITT (XMODEM) check vectors', () => {
    const enc = new TextEncoder()
    assert.equal(crc16Ccitt(enc.encode('123456789')), 0x31c3)
    assert.equal(crc16Ccitt(new Uint8Array(0)), 0x0000)
    assert.equal(crc16Ccitt(enc.encode('123456789'), 0, 9), 0x31c3)
    assert.equal(keySlot('123456789'), 0x31c3 & (CLUSTER_SLOTS - 1))
    assert.equal(keySlot(''), 0)
  })

  it('matches official Redis Cluster hash-tag specification vectors', () => {
    // {user1000}.following == {user1000}.followers == user1000
    assert.equal(keySlot('{user1000}.following'), keySlot('{user1000}.followers'))
    assert.equal(keySlot('{user1000}.following'), keySlot('user1000'))

    // Empty tag {} before {bar} -> hashes FULL key "foo{}{bar}"
    const enc = new TextEncoder()
    assert.equal(
      keySlot('foo{}{bar}'),
      crc16Ccitt(enc.encode('foo{}{bar}')) & 0x3fff,
    )
    assert.notEqual(keySlot('foo{}{bar}'), keySlot('bar'))

    // Nested opening brace: foo{{bar}}zap -> tag is "{bar"
    assert.equal(
      keySlot('foo{{bar}}zap'),
      crc16Ccitt(enc.encode('{bar')) & 0x3fff,
    )

    // Multiple tags: foo{bar}{zap} -> first non-empty tag "bar"
    assert.equal(keySlot('foo{bar}{zap}'), keySlot('bar'))

    // Leading empty tag: {}foo -> hashes full key "{}foo"
    assert.equal(keySlot('{}foo'), crc16Ccitt(enc.encode('{}foo')) & 0x3fff)
    assert.notEqual(keySlot('{}foo'), keySlot('foo'))

    // Unclosed brace: foo{bar -> hashes full key
    assert.equal(keySlot('foo{bar'), crc16Ccitt(enc.encode('foo{bar')) & 0x3fff)
  })

  it('hashes multi-byte UTF-8 emojis and CJK identically inside and outside hash tags', () => {
    const enc = new TextEncoder()

    assert.equal(keySlot('prefix:{🚀}:a'), keySlot('other:{🚀}:b'))
    assert.equal(keySlot('prefix:{🚀}:a'), crc16Ccitt(enc.encode('🚀')) & 0x3fff)

    assert.equal(keySlot('ユーザー:{東京}:1'), keySlot('別キー:{東京}:2'))
    assert.equal(
      keySlot('ユーザー:{東京}:1'),
      crc16Ccitt(enc.encode('東京')) & 0x3fff,
    )

    assert.equal(
      keySlot('日本語🔥キー'),
      crc16Ccitt(enc.encode('日本語🔥キー')) & 0x3fff,
    )
  })

  it('produces identical slots for string and Uint8Array keys across 100 diverse keys', () => {
    const enc = new TextEncoder()
    const keys: string[] = []
    for (let i = 0; i < 100; i += 1) {
      if (i % 5 === 0) {
        keys.push(`user:{tenant-${i % 7}}:profile:${i}`)
      } else if (i % 5 === 1) {
        keys.push(`emoji:{🔥-${i}}:🚀:${i}`)
      } else if (i % 5 === 2) {
        keys.push(`cjk:{東京-${i % 4}}:データ:${i}`)
      } else if (i % 5 === 3) {
        keys.push(`empty{}{tag-${i}}`)
      } else {
        keys.push(`plain-key-${i}-αβγ`)
      }
    }

    assert.equal(keys.length, 100)
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined) {
        const bytes = enc.encode(k)
        const sSlot = keySlot(k, enc)
        const bSlot = keySlot(bytes, enc)
        assert.equal(sSlot, bSlot, `Slot mismatch for key "${k}"`)
        assert.equal(sSlot >= 0 && sSlot < CLUSTER_SLOTS, true)
      }
    }

    // extractCommandSlot verifies same-slot vs cross-slot across mixed string/Uint8Array keys
    const sameSlot = extractCommandSlot(
      {
        kind: 'multi',
        keys: ['{same-slot}:a', enc.encode('{same-slot}:b')],
      },
      enc,
    )
    assert.deepEqual(sameSlot, {
      kind: 'slot',
      slot: keySlot('same-slot', enc),
    })

    const crossSlot = extractCommandSlot(
      {
        kind: 'multi',
        keys: ['{slot-a}:1', '{slot-b}:2'],
      },
      enc,
    )
    assert.deepEqual(crossSlot, { kind: 'cross-slot' })
  })
})
