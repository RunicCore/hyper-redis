import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import { U8x16 } from '#simd'
import {
  ERR_CLIENT_CLOSED,
  ERR_CONNECT_FAILED,
  RedisConnection,
  RedisConnectionError,
  RespDecoder,
  RespEncoder,
  connectTransport,
  crc16Ccitt,
  createClient,
  createCluster,
  createDedicatedClient,
  createPool,
  createSentinelClient,
  createSubscriber,
  extractCommandSlot,
  formatEndpoint,
  keySlot,
  type RespReply,
  type RespValue,
  type TransportConnector,
} from '../../src/index.ts'

function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text)
}

function asText(bytes: Uint8Array): string {
  return new TextDecoder('utf-8').decode(bytes)
}

function respSimple(s: string): string {
  return `+${s}\r\n`
}

function respError(s: string): string {
  return `-${s}\r\n`
}

function respBulk(s: string): string {
  const bytes = utf8(s)
  return `$${bytes.byteLength}\r\n${s}\r\n`
}

function respInt(n: number): string {
  return `:${n}\r\n`
}

function respArray(items: readonly string[]): string {
  return `*${items.length}\r\n${items.join('')}`
}

function respMap(pairs: readonly (readonly [string, string])[]): string {
  let body = `%${pairs.length}\r\n`
  for (let i = 0; i < pairs.length; i += 1) {
    const pair = pairs[i]
    if (pair !== undefined) {
      body += pair[0] + pair[1]
    }
  }
  return body
}

function respMasterRole(): string {
  return respArray([respBulk('master'), respInt(100), respArray([])])
}

function respReplicaRole(masterHost: string, masterPort: number): string {
  return respArray([
    respBulk('slave'),
    respBulk(masterHost),
    respInt(masterPort),
    respBulk('connected'),
    respInt(100),
  ])
}

/**
 * Deterministic xorshift32 PRNG (seeded, zero Math.random).
 */
class DeterministicRng {
  private state: number

  constructor(seed: number) {
    this.state = seed === 0 ? 0x9e3779b9 : seed >>> 0
  }

  nextUint32(): number {
    let x = this.state
    x ^= (x << 13) >>> 0
    x ^= x >>> 17
    x ^= (x << 5) >>> 0
    this.state = x >>> 0
    return this.state
  }

  nextInt(bound: number): number {
    return this.nextUint32() % bound
  }
}

interface MockServer {
  readonly port: number
  readonly close: () => Promise<void>
}

function decodeCommandArgs(value: RespValue): readonly string[] {
  if (value.kind !== 'array') {
    throw new Error(`Expected array command, got ${value.kind}`)
  }
  const dec = new TextDecoder('utf-8')
  const out: string[] = []
  for (let i = 0; i < value.items.length; i += 1) {
    const item = value.items[i]
    if (item === undefined) {
      continue
    }
    if (item.kind === 'bulk') {
      out.push(dec.decode(item.bytes))
    } else if (item.kind === 'simple') {
      out.push(item.value)
    } else {
      throw new Error(`Unexpected arg kind: ${item.kind}`)
    }
  }
  return out
}

function startMockServer(
  onCommand: (args: readonly string[], socket: Socket) => void,
): Promise<MockServer> {
  return new Promise<MockServer>((resolve, reject) => {
    const sockets = new Set<Socket>()

    const server: Server = createServer((socket: Socket) => {
      sockets.add(socket)
      const decoder = new RespDecoder()

      socket.on('data', (chunk: Buffer) => {
        decoder.feed(chunk, (reply) => {
          onCommand(decodeCommandArgs(reply.value), socket)
        })
      })
      socket.on('close', () => {
        sockets.delete(socket)
      })
      socket.on('error', () => {
        sockets.delete(socket)
      })
    })

    server.on('error', reject)
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address()
      if (addr === null || typeof addr === 'string') {
        reject(new Error('Expected TCP AddressInfo'))
        return
      }
      resolve({
        port: addr.port,
        close: (): Promise<void> =>
          new Promise<void>((res) => {
            for (const s of sockets) {
              s.destroy()
            }
            sockets.clear()
            server.close(() => {
              res()
            })
          }),
      })
    })
  })
}

function makeShardReply(
  shards: readonly {
    readonly slots: readonly number[]
    readonly id: string
    readonly port: number
  }[],
): string {
  const items: string[] = []
  for (let i = 0; i < shards.length; i += 1) {
    const s = shards[i]
    if (s === undefined) {
      continue
    }
    const slotItems: string[] = []
    for (let j = 0; j < s.slots.length; j += 1) {
      const n = s.slots[j]
      if (n !== undefined) {
        slotItems.push(respInt(n))
      }
    }
    const nodeMap = respMap([
      [respBulk('id'), respBulk(s.id)],
      [respBulk('endpoint'), respBulk('127.0.0.1')],
      [respBulk('port'), respInt(s.port)],
      [respBulk('role'), respBulk('master')],
      [respBulk('health'), respBulk('online')],
    ])
    items.push(
      respMap([
        [respBulk('slots'), respArray(slotItems)],
        [respBulk('nodes'), respArray([nodeMap])],
      ]),
    )
  }
  return respArray(items)
}

function findKeyInSlotRange(
  minSlot: number,
  maxSlot: number,
  prefix: string,
): string {
  for (let i = 0; i < 100_000; i += 1) {
    const candidate = `${prefix}-${i}`
    const slot = keySlot(candidate)
    if (slot >= minSlot && slot <= maxSlot) {
      return candidate
    }
  }
  throw new Error(`No key found in slot range [${minSlot}, ${maxSlot}]`)
}

describe('#simd U8x16.findByte & RespDecoder zero-copy / pooled bulk reads', () => {
  it('scans 15/16/17-byte SIMD lane boundaries and multi-KB bulk strings across chunk splits', () => {
    // Direct U8x16.findByte boundary checks at offsets 0, 15, 16, 17, 31, 32, 33
    const lengths = [1, 15, 16, 17, 31, 32, 33, 64]
    for (let i = 0; i < lengths.length; i += 1) {
      const len = lengths[i]
      if (len === undefined) {
        continue
      }
      const buf = new Uint8Array(len)
      buf.fill(0x41)
      buf[len - 1] = 0x0a
      assert.equal(U8x16.findByte(buf, 0, 0x0a), len - 1)
      assert.equal(U8x16.findByte(buf, len - 1, 0x0a), len - 1)
      assert.equal(U8x16.findByte(buf, len, 0x0a), -1)
      assert.equal(U8x16.findByte(buf, 0, 0x0d), -1)
    }

    // Build RESP payload spanning 1-byte, 15/16/17-byte lines, and an 18 KiB bulk string
    const s15 = 'a'.repeat(13) // +<13>\r\n = 16 bytes
    const s16 = 'b'.repeat(14) // +<14>\r\n = 17 bytes
    const s17 = 'c'.repeat(15) // +<15>\r\n = 18 bytes
    const bigBulk = 'x'.repeat(18_465) // > 16 KiB + 33 bytes
    const wire = utf8(
      `+${s15}\r\n+${s16}\r\n+${s17}\r\n$${bigBulk.length}\r\n${bigBulk}\r\n$0\r\n\r\n`,
    )

    const chunkSizes = [1, 15, 16, 17, 4096]
    for (let c = 0; c < chunkSizes.length; c += 1) {
      const step = chunkSizes[c]
      if (step === undefined) {
        continue
      }
      const dec = new RespDecoder()
      const replies: RespReply[] = []
      for (let off = 0; off < wire.byteLength; off += step) {
        const end = Math.min(off + step, wire.byteLength)
        dec.feed(wire.subarray(off, end), (r) => {
          replies.push(r)
        })
      }
      assert.equal(replies.length, 5)
      assert.deepEqual(replies[0]?.value, { kind: 'simple', value: s15 })
      assert.deepEqual(replies[1]?.value, { kind: 'simple', value: s16 })
      assert.deepEqual(replies[2]?.value, { kind: 'simple', value: s17 })
      const bigReply = replies[3]?.value
      assert.equal(bigReply?.kind, 'bulk')
      if (bigReply?.kind === 'bulk') {
        assert.equal(bigReply.bytes.byteLength, bigBulk.length)
        assert.equal(asText(bigReply.bytes), bigBulk)
      }
      assert.deepEqual(replies[4]?.value, {
        kind: 'bulk',
        bytes: new Uint8Array(0),
      })
    }
  })

  it('supports zero-copy UTF-8 bulk decoding (returnBuffers: false) and isolated pooled slabs (returnBuffers: true)', () => {
    const wire = utf8('$5\r\nhello\r\n$5\r\ncaf\u00e9\r\n$0\r\n\r\n')

    // Zero-copy UTF-8 bulk decode
    const textDec = new RespDecoder({ returnBuffers: false })
    const textReplies = textDec.decodeAll(wire)
    assert.deepEqual(textReplies, [
      { value: { kind: 'simple', value: 'hello' }, attrs: null },
      { value: { kind: 'simple', value: 'café' }, attrs: null },
      { value: { kind: 'simple', value: '' }, attrs: null },
    ])

    // Pooled slab isolation: mutating one bulk result must not affect adjacent replies
    const bufDec = new RespDecoder({ returnBuffers: true })
    const bufReplies = bufDec.decodeAll(utf8('$4\r\naaaa\r\n$4\r\nbbbb\r\n'))
    const first = bufReplies[0]?.value
    const second = bufReplies[1]?.value
    assert.equal(first?.kind, 'bulk')
    assert.equal(second?.kind, 'bulk')
    if (first?.kind === 'bulk' && second?.kind === 'bulk') {
      first.bytes.fill(0x5a)
      assert.equal(asText(second.bytes), 'bbbb')
    }
    bufDec.reset()
  })
})

describe('RespEncoder (encodeInto) & CRC16 ASCII fast-path / UTF-8 parity', () => {
  it('encodes ASCII, UTF-8, emojis, empty strings, numbers, and >64KiB payloads via reusable scratch', () => {
    const enc = new RespEncoder()
    const raw = new Uint8Array([0x00, 0xff, 0x41])

    // Exercise maxDigits > actualDigits copyWithin boundaries (len 4..9 and 34..99)
    const len5 = 'hello'
    const len40 = 'k'.repeat(40)
    const wire = enc.encodeCommand([
      'SET',
      '',
      len5,
      len40,
      'café-🚀-日本語',
      raw,
      -42,
      0,
      12345678901234567890n,
    ])

    // Mutate caller Uint8Array after encoding to verify isolation
    raw[0] = 0x99

    const dec = new RespDecoder()
    const replies = dec.decodeAll(wire)
    assert.equal(replies.length, 1)
    const root = replies[0]?.value
    assert.equal(root?.kind, 'array')
    if (root?.kind === 'array') {
      assert.equal(root.items.length, 9)
      const expectedTexts = [
        'SET',
        '',
        len5,
        len40,
        'café-🚀-日本語',
      ]
      for (let i = 0; i < expectedTexts.length; i += 1) {
        const item: RespValue | undefined = root.items[i]
        assert.equal(item?.kind, 'bulk')
        if (item?.kind === 'bulk') {
          assert.equal(asText(item.bytes), expectedTexts[i])
        }
      }
      const rawItem = root.items[5]
      assert.equal(rawItem?.kind, 'bulk')
      if (rawItem?.kind === 'bulk') {
        assert.deepEqual(rawItem.bytes, new Uint8Array([0x00, 0xff, 0x41]))
      }
    }

    // Large payload (> 64 KiB) grows scratch and shrinks cleanly afterwards
    const huge = 'Z'.repeat(70_000)
    const hugeWire = enc.encodeCommand(['SET', 'big', huge])
    const hugeDecoded = dec.decodeAll(hugeWire)
    assert.equal(hugeDecoded.length, 1)

    // Subsequent small batch still encodes cleanly after shrink
    const batch = enc.encodeBatch([
      ['PING'],
      ['GET', 'café'],
    ])
    assert.equal(
      asText(batch),
      '*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$5\r\ncafé\r\n',
    )
  })

  it('matches ASCII fast-path and non-ASCII UTF-8 CRC16 slots with and without scratch buffer', () => {
    const enc = new TextEncoder()
    const bigScratch = new Uint8Array(256)
    const tinyScratch = new Uint8Array(2)

    const keys = [
      'simple-ascii-key',
      '{user:42}:profile',
      'prefix{{nested}}suffix',
      'empty{}tag',
      'user:{café}:session',
      '日本語:key',
      'emoji:{🚀🎉}:slot',
    ]

    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k === undefined) {
        continue
      }
      const fromBytes = keySlot(utf8(k))
      assert.equal(keySlot(k), fromBytes)
      assert.equal(keySlot(k, enc, bigScratch), fromBytes)
      assert.equal(keySlot(k, enc, tinyScratch), fromBytes)
    }

    assert.equal(crc16Ccitt(utf8('123456789')), 0x31c3)
    assert.deepEqual(
      extractCommandSlot(
        { kind: 'multi', keys: ['a:{café}', 'b:{café}'] },
        enc,
        bigScratch,
      ),
      { kind: 'slot', slot: keySlot('café', enc, bigScratch) },
    )
    assert.deepEqual(
      extractCommandSlot(
        { kind: 'multi', keys: ['a:{café}', 'b:{other}'] },
        enc,
        bigScratch,
      ),
      { kind: 'cross-slot' },
    )
  })
})

describe('Universal [Symbol.asyncDispose]() idempotency & await using', () => {
  it('supports await using and idempotent double asyncDispose across all handles', async () => {
    // 1. await using blocks
    {
      await using conn = new RedisConnection({ host: '127.0.0.1', port: 6379, reconnect: false })
      await using client = createClient({ host: '127.0.0.1', port: 6379, reconnect: false })
      await using dedicated = createDedicatedClient({ host: '127.0.0.1', port: 6379, reconnect: false })
      await using pool = createPool({ host: '127.0.0.1', port: 6379, max: 2, reconnect: false })
      await using sub = createSubscriber({ host: '127.0.0.1', port: 6379, reconnect: false })
      await using cluster = createCluster({ rootNodes: [{ host: '127.0.0.1', port: 7000 }] })
      await using sentinel = createSentinelClient({
        sentinels: [{ host: '127.0.0.1', port: 26379 }],
        masterName: 'mymaster',
        watchEvents: false,
        pollIntervalMs: 0,
      })
      assert.equal(conn.status, 'idle')
      assert.equal(client.status, 'idle')
      assert.equal(dedicated.status, 'idle')
      assert.equal(pool.size, 0)
      assert.equal(sub.status, 'idle')
      assert.equal(cluster.nodes().length, 0)
      assert.equal(sentinel.getMasterAddress(), undefined)
    }

    // 2. Explicit double [Symbol.asyncDispose]() idempotency & closed-state enforcement
    const conn = new RedisConnection({ host: '127.0.0.1', port: 6379, reconnect: false })
    const client = createClient({ host: '127.0.0.1', port: 6379, reconnect: false })
    const dedicated = createDedicatedClient({ host: '127.0.0.1', port: 6379, reconnect: false })
    const pool = createPool({ host: '127.0.0.1', port: 6379, max: 2, reconnect: false })
    const sub = createSubscriber({ host: '127.0.0.1', port: 6379, reconnect: false })
    const cluster = createCluster({ rootNodes: [{ host: '127.0.0.1', port: 7000 }] })
    const sentinel = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: 26379 }],
      masterName: 'mymaster',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    await conn[Symbol.asyncDispose]()
    await conn[Symbol.asyncDispose]()
    assert.equal(conn.status, 'closed')

    await client[Symbol.asyncDispose]()
    await client[Symbol.asyncDispose]()
    assert.equal(client.status, 'closed')

    await dedicated[Symbol.asyncDispose]()
    await dedicated[Symbol.asyncDispose]()
    assert.equal(dedicated.status, 'closed')

    await pool[Symbol.asyncDispose]()
    await pool[Symbol.asyncDispose]()
    await assert.rejects(
      () => pool.acquire(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )

    await sub[Symbol.asyncDispose]()
    await sub[Symbol.asyncDispose]()
    assert.equal(sub.status, 'closed')

    await cluster[Symbol.asyncDispose]()
    await cluster[Symbol.asyncDispose]()
    await assert.rejects(
      () => cluster.connect(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )

    await sentinel[Symbol.asyncDispose]()
    await sentinel[Symbol.asyncDispose]()
    await assert.rejects(
      () => sentinel.connect(),
      (err: unknown) =>
        err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
    )
  })
})

describe('Deterministic seeded Sentinel & Cluster failover chaos', () => {
  async function runSentinelChaosScenario(seed: number): Promise<readonly string[]> {
    const rng = new DeterministicRng(seed)
    const trace: string[] = []
    const store = new Map<string, string>()

    let activeMasterIdx = 0
    const ports: number[] = []
    const servers: MockServer[] = []

    for (let idx = 0; idx < 3; idx += 1) {
      const nodeIdx = idx
      const srv = await startMockServer((args, socket) => {
        const op = args[0]?.toUpperCase() ?? ''
        if (op === 'HELLO') {
          socket.write('%1\r\n+proto\r\n:3\r\n')
          return
        }
        if (op === 'ROLE') {
          if (nodeIdx === activeMasterIdx) {
            socket.write(respMasterRole())
          } else {
            socket.write(respReplicaRole('127.0.0.1', ports[activeMasterIdx] ?? 6379))
          }
          return
        }
        if (op === 'SET') {
          if (nodeIdx !== activeMasterIdx) {
            trace.push(`readonly:n${nodeIdx}`)
            socket.write(respError("READONLY You can't write against a read only replica."))
            return
          }
          const k = args[1] ?? ''
          const v = args[2] ?? ''
          store.set(k, v)
          trace.push(`set:n${nodeIdx}:${k}`)
          socket.write(respSimple('OK'))
          return
        }
        if (op === 'GET') {
          const val = store.get(args[1] ?? '')
          socket.write(val !== undefined ? respBulk(val) : '$-1\r\n')
          return
        }
        socket.write(respSimple('OK'))
      })
      servers.push(srv)
      ports.push(srv.port)
    }

    const sentinel = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (
        op === 'SENTINEL' &&
        args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        const p = ports[activeMasterIdx] ?? 6379
        socket.write(respArray([respBulk('127.0.0.1'), respBulk(String(p))]))
        return
      }
      if (op === 'SENTINEL' && args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    // Seeded virtual fault-injecting connector (deterministic transient connect drop)
    let injectedConnectFault = false
    const chaosConnector: TransportConnector = async (cfg, signal) => {
      const isDataNode =
        cfg.endpoint.kind === 'tcp' && cfg.endpoint.port !== sentinel.port
      if (isDataNode && !injectedConnectFault && rng.nextInt(4) === 0) {
        injectedConnectFault = true
        trace.push('connect-fault')
        throw new RedisConnectionError(
          ERR_CONNECT_FAILED,
          'Deterministic simulated connect fault',
          formatEndpoint(cfg.endpoint),
        )
      }
      return connectTransport(cfg, signal)
    }

    const client = createSentinelClient({
      sentinels: [
        { host: '127.0.0.1', port: sentinel.port },
        { host: '127.0.0.1', port: sentinel.port },
      ],
      masterName: 'chaos-master',
      watchEvents: false,
      pollIntervalMs: 0,
      failoverRetryAttempts: 4,
      failoverRetryDelayMs: 5,
      connector: chaosConnector,
    })

    try {
      await client.connect()
      for (let step = 0; step < 6; step += 1) {
        if (rng.nextInt(2) === 0) {
          activeMasterIdx = (activeMasterIdx + 1) % 3
          trace.push(`failover:n${activeMasterIdx}`)
        }
        const ok = await client.set(`k${step}`, `v${step}`)
        assert.equal(ok, true)
        assert.equal(await client.get(`k${step}`), `v${step}`)
      }
      return trace
    } finally {
      await client.close()
      await sentinel.close()
      for (let i = 0; i < servers.length; i += 1) {
        const s = servers[i]
        if (s !== undefined) {
          await s.close()
        }
      }
    }
  }

  it('recovers deterministically across seeded Sentinel master failovers and connect faults', async () => {
    const trace1 = await runSentinelChaosScenario(0x5eed1234)
    const trace2 = await runSentinelChaosScenario(0x5eed1234)
    assert.deepEqual(trace1, trace2)
    assert.equal(trace1.some((e) => e.startsWith('failover:')), true)
  })

  async function runClusterChaosScenario(seed: number): Promise<readonly string[]> {
    const rng = new DeterministicRng(seed)
    const trace: string[] = []
    const store = new Map<string, string>()

    const kLow = findKeyInSlotRange(0, 8191, 'chaos-low')
    const kHigh = findKeyInSlotRange(8192, 16383, 'chaos-high')
    const lowSlot = keySlot(kLow)

    let migratedToNode2 = false
    let askPending = true
    let dropOnceOnNode1 = true
    let node1Port = 0
    let node2Port = 0

    const node2 = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply(
            migratedToNode2
              ? [{ slots: [0, 16383], id: 'n2', port: node2Port }]
              : [
                  { slots: [0, 8191], id: 'n1', port: node1Port },
                  { slots: [8192, 16383], id: 'n2', port: node2Port },
                ],
          ),
        )
        return
      }
      if (op === 'ASKING') {
        trace.push('n2:ASKING')
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'SET') {
        store.set(args[1] ?? '', args[2] ?? '')
        trace.push(`n2:SET:${args[1] ?? ''}`)
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'GET') {
        const val = store.get(args[1] ?? '')
        trace.push(`n2:GET:${args[1] ?? ''}`)
        socket.write(val !== undefined ? respBulk(val) : '$-1\r\n')
        return
      }
      socket.write(respSimple('OK'))
    })
    node2Port = node2.port

    const node1 = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply(
            migratedToNode2
              ? [{ slots: [0, 16383], id: 'n2', port: node2Port }]
              : [
                  { slots: [0, 8191], id: 'n1', port: node1Port },
                  { slots: [8192, 16383], id: 'n2', port: node2Port },
                ],
          ),
        )
        return
      }
      if (op === 'SET' || op === 'GET') {
        const key = args[1] ?? ''
        if (key === kLow) {
          if (askPending) {
            askPending = false
            trace.push(`n1:ASK:${lowSlot}`)
            socket.write(respError(`ASK ${lowSlot} 127.0.0.1:${node2Port}`))
            return
          }
          if (dropOnceOnNode1 && rng.nextInt(2) === 0) {
            dropOnceOnNode1 = false
            migratedToNode2 = true
            trace.push('n1:DROP')
            socket.destroy()
            return
          }
          if (migratedToNode2) {
            trace.push(`n1:MOVED:${lowSlot}`)
            socket.write(respError(`MOVED ${lowSlot} 127.0.0.1:${node2Port}`))
            return
          }
        }
        if (op === 'SET') {
          store.set(key, args[2] ?? '')
          trace.push(`n1:SET:${key}`)
          socket.write(respSimple('OK'))
          return
        }
        const val = store.get(key)
        trace.push(`n1:GET:${key}`)
        socket.write(val !== undefined ? respBulk(val) : '$-1\r\n')
        return
      }
      socket.write(respSimple('OK'))
    })
    node1Port = node1.port

    const cluster = createCluster({
      rootNodes: [
        { host: '127.0.0.1', port: node1.port },
        { host: '127.0.0.1', port: node2.port },
      ],
      maxRedirections: 6,
      retryDelayMs: 5,
      minRefreshIntervalMs: 0,
      connector: (cfg, signal) => connectTransport(cfg, signal),
    })

    try {
      await cluster.connect()
      // 1. Trigger ASK redirection during migration
      assert.equal(await cluster.set(kLow, 'v-low'), true)
      assert.equal(await cluster.set(kHigh, 'v-high'), true)

      // 2. Trigger seeded drop or MOVED migration on kLow and verify convergence
      migratedToNode2 = true
      const pipe = await cluster.pipeline().get(kLow).get(kHigh).exec()
      assert.deepEqual(pipe, [
        { kind: 'ok', value: 'v-low' },
        { kind: 'ok', value: 'v-high' },
      ])
      return trace
    } finally {
      await cluster.close()
      await node1.close()
      await node2.close()
    }
  }

  it('recovers deterministically across seeded Cluster ASK, MOVED, slot-migration, and disconnect chaos', async () => {
    const trace1 = await runClusterChaosScenario(0xcafe5678)
    const trace2 = await runClusterChaosScenario(0xcafe5678)
    assert.deepEqual(trace1, trace2)
    assert.equal(trace1.includes('n2:ASKING'), true)
  })
})
