import assert from 'node:assert/strict'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { createServer, type Server, type Socket } from 'node:net'
import { join, relative } from 'node:path'
import { describe, it } from 'node:test'

import {
  ERR_CLUSTER_DOWN,
  ERR_CROSSSLOT_LOCAL,
  ERR_MAX_REDIRECTIONS,
  RedisClusterError,
  RespDecoder,
  crc16Ccitt,
  createCluster,
  keySlot,
  parseClusterRedirection,
  parseClusterShards,
  type PubSubMessage,
  type RespValue,
} from '../../src/index.ts'

interface MockServer {
  readonly port: number
  readonly close: () => Promise<void>
}

interface ParsedCommand {
  readonly args: readonly string[]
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
  onCommand: (cmd: ParsedCommand, socket: Socket) => void,
): Promise<MockServer> {
  return new Promise<MockServer>((resolve, reject) => {
    const sockets = new Set<Socket>()

    const server: Server = createServer((socket: Socket) => {
      sockets.add(socket)
      const decoder = new RespDecoder()

      socket.on('data', (chunk: Buffer) => {
        decoder.feed(chunk, (reply) => {
          const args = decodeCommandArgs(reply.value)
          onCommand({ args }, socket)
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

function respSimple(s: string): string {
  return `+${s}\r\n`
}

function respError(s: string): string {
  return `-${s}\r\n`
}

function respBulk(s: string): string {
  const bytes = new TextEncoder().encode(s)
  return `$${bytes.byteLength}\r\n${s}\r\n`
}

function respInt(n: number): string {
  return `:${n}\r\n`
}

function respArray(items: readonly string[]): string {
  return `*${items.length}\r\n${items.join('')}`
}

function respPush(items: readonly string[]): string {
  return `>${items.length}\r\n${items.join('')}`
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

function makeShardReply(
  shards: readonly {
    readonly slots: readonly number[]
    readonly nodes: readonly {
      readonly id: string
      readonly endpoint: string
      readonly port: number
      readonly tlsPort?: number
      readonly role: 'master' | 'replica'
      readonly health: string
    }[]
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
    const nodeItems: string[] = []
    for (let j = 0; j < s.nodes.length; j += 1) {
      const n = s.nodes[j]
      if (n === undefined) {
        continue
      }
      const pairs: (readonly [string, string])[] = [
        [respBulk('id'), respBulk(n.id)],
        [respBulk('endpoint'), respBulk(n.endpoint)],
        [respBulk('port'), respInt(n.port)],
        [respBulk('role'), respBulk(n.role)],
        [respBulk('health'), respBulk(n.health)],
      ]
      if (n.tlsPort !== undefined) {
        pairs.push([respBulk('tls-port'), respInt(n.tlsPort)])
      }
      nodeItems.push(respMap(pairs))
    }
    items.push(
      respMap([
        [respBulk('slots'), respArray(slotItems)],
        [respBulk('nodes'), respArray(nodeItems)],
      ]),
    )
  }
  return respArray(items)
}

function findKeyInSlotRange(
  minSlot: number,
  maxSlot: number,
  prefix = 'key',
): string {
  for (let i = 0; i < 100000; i += 1) {
    const candidate = `${prefix}-${i}`
    const slot = keySlot(candidate)
    if (slot >= minSlot && slot <= maxSlot) {
      return candidate
    }
  }
  throw new Error(`Could not find key in range [${minSlot}, ${maxSlot}]`)
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('Cluster CRC16, hash tags, and topology parsers', () => {
  it('computes CRC16-CCITT and UTF-8 hash tag slots accurately', () => {
    const checkBytes = new TextEncoder().encode('123456789')
    assert.equal(crc16Ccitt(checkBytes), 0x31c3)

    // Standard hash tags
    assert.equal(
      keySlot('{user1000}.following'),
      keySlot('{user1000}.followers'),
    )
    assert.equal(keySlot('foo{{bar}}zap'), keySlot('{bar'))
    assert.equal(keySlot('foo{bar}{zap}'), keySlot('bar'))

    // Empty {} hashes full key
    const emptyTagBytes = new TextEncoder().encode('foo{}bar')
    assert.equal(keySlot('foo{}bar'), crc16Ccitt(emptyTagBytes) & 0x3fff)

    // Non-ASCII UTF-8 key hashes exact UTF-8 byte sequence
    const utf8Key = 'user:{café}:profile'
    const utf8TagBytes = new TextEncoder().encode('café')
    assert.equal(keySlot(utf8Key), crc16Ccitt(utf8TagBytes) & 0x3fff)
    assert.equal(keySlot(new TextEncoder().encode(utf8Key)), keySlot(utf8Key))
  })

  it('parses MOVED/ASK redirections including IPv6 brackets and empty-host inheritance', () => {
    assert.deepEqual(
      parseClusterRedirection('MOVED', '3999 127.0.0.1:7001', '10.0.0.1'),
      { kind: 'moved', slot: 3999, host: '127.0.0.1', port: 7001 },
    )
    assert.deepEqual(
      parseClusterRedirection('MOVED', '12182 [::1]:7002', '10.0.0.1'),
      { kind: 'moved', slot: 12182, host: '::1', port: 7002 },
    )
    assert.deepEqual(
      parseClusterRedirection('ASK', '3999 :7003', '10.0.0.9'),
      { kind: 'ask', slot: 3999, host: '10.0.0.9', port: 7003 },
    )
    assert.equal(parseClusterRedirection('ERR', '3999 127.0.0.1:7001', 'x'), undefined)
    assert.equal(parseClusterRedirection('MOVED', '16384 127.0.0.1:7001', 'x'), undefined)
  })

  it('parses CLUSTER SHARDS with tls-port selection and skips unhealthy nodes', () => {
    const reply: RespValue = {
      kind: 'array',
      items: [
        {
          kind: 'map',
          entries: [
            {
              key: { kind: 'bulk', bytes: new TextEncoder().encode('slots') },
              value: {
                kind: 'array',
                items: [
                  { kind: 'integer', value: 0 },
                  { kind: 'integer', value: 16383 },
                ],
              },
            },
            {
              key: { kind: 'bulk', bytes: new TextEncoder().encode('nodes') },
              value: {
                kind: 'array',
                items: [
                  {
                    kind: 'map',
                    entries: [
                      { key: { kind: 'simple', value: 'id' }, value: { kind: 'simple', value: 'm1' } },
                      { key: { kind: 'simple', value: 'endpoint' }, value: { kind: 'simple', value: '10.0.0.1' } },
                      { key: { kind: 'simple', value: 'port' }, value: { kind: 'integer', value: 6379 } },
                      { key: { kind: 'simple', value: 'tls-port' }, value: { kind: 'integer', value: 6380 } },
                      { key: { kind: 'simple', value: 'role' }, value: { kind: 'simple', value: 'master' } },
                      { key: { kind: 'simple', value: 'health' }, value: { kind: 'simple', value: 'online' } },
                    ],
                  },
                  {
                    kind: 'map',
                    entries: [
                      { key: { kind: 'simple', value: 'id' }, value: { kind: 'simple', value: 'r-bad' } },
                      { key: { kind: 'simple', value: 'endpoint' }, value: { kind: 'simple', value: '10.0.0.2' } },
                      { key: { kind: 'simple', value: 'port' }, value: { kind: 'integer', value: 6379 } },
                      { key: { kind: 'simple', value: 'tls-port' }, value: { kind: 'integer', value: 6380 } },
                      { key: { kind: 'simple', value: 'role' }, value: { kind: 'simple', value: 'replica' } },
                      { key: { kind: 'simple', value: 'health' }, value: { kind: 'simple', value: 'failed' } },
                    ],
                  },
                ],
              },
            },
          ],
        },
      ],
    }

    const tlsShards = parseClusterShards(reply, true, undefined)
    assert.equal(tlsShards.length, 1)
    assert.equal(tlsShards[0]?.master.port, 6380)
    assert.equal(tlsShards[0]?.replicas.length, 0)

    const plainShards = parseClusterShards(reply, false, undefined)
    assert.equal(plainShards[0]?.master.port, 6379)
  })
})

describe('RedisCluster runtime behavior', () => {
  it('falls back to CLUSTER SLOTS when CLUSTER SHARDS is unknown', async () => {
    let slotsQueried = false
    const node = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(respError("ERR unknown subcommand 'SHARDS'"))
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SLOTS') {
        slotsQueried = true
        socket.write(
          respArray([
            respArray([
              respInt(0),
              respInt(16383),
              respArray([respBulk('127.0.0.1'), respInt(node.port), respBulk('n1')]),
            ]),
          ]),
        )
        return
      }
      if (op === 'GET') {
        socket.write(respBulk('legacy-ok'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: node.port }],
    })
    try {
      await cluster.connect()
      assert.equal(slotsQueried, true)
      assert.equal(await cluster.get('hello'), 'legacy-ok')
    } finally {
      await cluster.close()
      await node.close()
    }
  })

  it('handles MOVED (empty-host inheritance), atomic ASKING without mutating slots, TRYAGAIN/CLUSTERDOWN (5003), and maxRedirections (5002)', async () => {
    const kMoved = findKeyInSlotRange(0, 8191, 'moved')
    const kAsk = findKeyInSlotRange(0, 8191, 'ask')
    const kLoop = findKeyInSlotRange(0, 8191, 'loop')
    const kDown = findKeyInSlotRange(0, 8191, 'down')

    const node2Cmds: string[] = []
    let node1AskHits = 0
    let node1MovedHits = 0
    let node1Port = 0
    let node2Port = 0

    const node2 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply([
            {
              slots: [0, 8191],
              nodes: [{ id: 'm1', endpoint: '127.0.0.1', port: node1Port, role: 'master', health: 'online' }],
            },
            {
              slots: [8192, 16383],
              nodes: [{ id: 'm2', endpoint: '127.0.0.1', port: node2Port, role: 'master', health: 'online' }],
            },
          ]),
        )
        return
      }
      node2Cmds.push(`${op}:${cmd.args[1] ?? ''}`)
      if (op === 'ASKING') {
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'GET') {
        const key = cmd.args[1]
        if (key === kMoved) {
          socket.write(respBulk('moved-val'))
          return
        }
        if (key === kAsk) {
          socket.write(respBulk('ask-val'))
          return
        }
        if (key === kLoop) {
          socket.write(respError(`MOVED ${keySlot(kLoop)} 127.0.0.1:${node1Port}`))
          return
        }
      }
      socket.write(respSimple('OK'))
    })
    node2Port = node2.port

    const node1 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply([
            {
              slots: [0, 8191],
              nodes: [{ id: 'm1', endpoint: '127.0.0.1', port: node1.port, role: 'master', health: 'online' }],
            },
            {
              slots: [8192, 16383],
              nodes: [{ id: 'm2', endpoint: '127.0.0.1', port: node2.port, role: 'master', health: 'online' }],
            },
          ]),
        )
        return
      }
      if (op === 'GET') {
        const key = cmd.args[1]
        if (key === kMoved) {
          node1MovedHits += 1
          // Empty-host MOVED -> inherits 127.0.0.1
          socket.write(respError(`MOVED ${keySlot(kMoved)} :${node2.port}`))
          return
        }
        if (key === kAsk) {
          node1AskHits += 1
          socket.write(respError(`ASK ${keySlot(kAsk)} 127.0.0.1:${node2.port}`))
          return
        }
        if (key === kLoop) {
          socket.write(respError(`MOVED ${keySlot(kLoop)} 127.0.0.1:${node2.port}`))
          return
        }
        if (key === kDown) {
          socket.write(respError('CLUSTERDOWN Hash slot not served'))
          return
        }
      }
      socket.write(respSimple('OK'))
    })
    node1Port = node1.port

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: node1.port }],
      maxRedirections: 2,
      retryDelayMs: 5,
      minRefreshIntervalMs: 60_000,
    })

    try {
      await cluster.connect()

      // 1. MOVED with empty host updates slot table immediately
      assert.equal(await cluster.get(kMoved), 'moved-val')
      assert.equal(node1MovedHits, 1)
      // Second GET goes straight to node2 without hitting node1 again
      assert.equal(await cluster.get(kMoved), 'moved-val')
      assert.equal(node1MovedHits, 1)

      // 2. ASK sends atomic [ASKING, GET] and does NOT mutate slot table
      const beforeAskIdx = node2Cmds.length
      assert.equal(await cluster.get(kAsk), 'ask-val')
      assert.equal(node2Cmds[beforeAskIdx], 'ASKING:')
      assert.equal(node2Cmds[beforeAskIdx + 1], `GET:${kAsk}`)
      // Next GET for kAsk still goes to node1 first because slot was not mutated
      assert.equal(await cluster.get(kAsk), 'ask-val')
      assert.equal(node1AskHits, 2)

      // 3. Infinite MOVED loop hits ERR_MAX_REDIRECTIONS (5002)
      await assert.rejects(
        () => cluster.get(kLoop),
        (err: unknown) =>
          err instanceof RedisClusterError &&
          err.code === ERR_MAX_REDIRECTIONS,
      )

      // 4. CLUSTERDOWN exhausts retries -> ERR_CLUSTER_DOWN (5003)
      await assert.rejects(
        () => cluster.get(kDown),
        (err: unknown) =>
          err instanceof RedisClusterError && err.code === ERR_CLUSTER_DOWN,
      )
    } finally {
      await cluster.close()
      await node1.close()
      await node2.close()
    }
  })

  it('fast-fails cross-slot (5004) on multi-key commands and cluster.multi(), and reassembles cluster.pipeline() across shards with MOVED/ASK retry', async () => {
    const keyShard1 = findKeyInSlotRange(0, 8191, 's1')
    const keyShard2 = findKeyInSlotRange(8192, 16383, 's2')
    const keyMoved = findKeyInSlotRange(0, 8191, 's1moved')
    assert.notEqual(keySlot(keyShard1), keySlot(keyShard2))

    let shard1Port = 0
    let shard2Port = 0
    const shard2 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply([
            {
              slots: [0, 8191],
              nodes: [{ id: 's1', endpoint: '127.0.0.1', port: shard1Port, role: 'master', health: 'online' }],
            },
            {
              slots: [8192, 16383],
              nodes: [{ id: 's2', endpoint: '127.0.0.1', port: shard2Port, role: 'master', health: 'online' }],
            },
          ]),
        )
        return
      }
      if (op === 'GET') {
        socket.write(respBulk(`s2:${cmd.args[1] ?? ''}`))
        return
      }
      if (op === 'MULTI') {
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'SET' || op === 'INCR') {
        socket.write(respSimple('QUEUED'))
        return
      }
      if (op === 'EXEC') {
        socket.write(respArray([respSimple('OK'), respInt(1)]))
        return
      }
      socket.write(respSimple('OK'))
    })
    shard2Port = shard2.port

    const shard1 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply([
            {
              slots: [0, 8191],
              nodes: [{ id: 's1', endpoint: '127.0.0.1', port: shard1.port, role: 'master', health: 'online' }],
            },
            {
              slots: [8192, 16383],
              nodes: [{ id: 's2', endpoint: '127.0.0.1', port: shard2.port, role: 'master', health: 'online' }],
            },
          ]),
        )
        return
      }
      if (op === 'GET') {
        if (cmd.args[1] === keyMoved) {
          socket.write(respError(`MOVED ${keySlot(keyMoved)} 127.0.0.1:${shard2.port}`))
          return
        }
        socket.write(respBulk(`s1:${cmd.args[1] ?? ''}`))
        return
      }
      if (op === 'MULTI') {
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'SET' || op === 'INCR') {
        socket.write(respSimple('QUEUED'))
        return
      }
      if (op === 'EXEC') {
        socket.write(respArray([respSimple('OK'), respInt(1)]))
        return
      }
      socket.write(respSimple('OK'))
    })
    shard1Port = shard1.port

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: shard1.port }],
      minRefreshIntervalMs: 60_000,
    })

    try {
      await cluster.connect()

      // Cross-slot multi-key command fails locally with 5004
      await assert.rejects(
        () => cluster.mGet([keyShard1, keyShard2]),
        (err: unknown) =>
          err instanceof RedisClusterError && err.code === ERR_CROSSSLOT_LOCAL,
      )

      // Cross-slot cluster.multi() throws synchronously on add() with 5004
      const badMulti = cluster.multi()
      badMulti.set(keyShard1, 'a')
      assert.throws(
        () => {
          badMulti.set(keyShard2, 'b')
        },
        (err: unknown) =>
          err instanceof RedisClusterError && err.code === ERR_CROSSSLOT_LOCAL,
      )

      // Same-slot cluster.multi() succeeds
      const goodMulti = cluster
        .multi()
        .set('{tx}:a', '1')
        .incr('{tx}:b')
      const txRes = await goodMulti.exec()
      assert.equal(txRes.kind, 'ok')
      if (txRes.kind === 'ok') {
        assert.equal(txRes.results.length, 2)
        assert.deepEqual(txRes.results[0], { kind: 'ok', value: true })
        assert.deepEqual(txRes.results[1], { kind: 'ok', value: 1 })
      }

      // Pipeline across both shards + MOVED retry + exact caller order reassembly
      const pipe = cluster
        .pipeline()
        .get(keyShard2)
        .get(keyMoved)
        .get(keyShard1)
      const pipeRes = await pipe.exec()
      assert.equal(pipeRes.length, 3)
      assert.deepEqual(pipeRes[0], { kind: 'ok', value: `s2:${keyShard2}` })
      assert.deepEqual(pipeRes[1], { kind: 'ok', value: `s2:${keyMoved}` })
      assert.deepEqual(pipeRes[2], { kind: 'ok', value: `s1:${keyShard1}` })
    } finally {
      await cluster.close()
      await shard1.close()
      await shard2.close()
    }
  })

  it('falls back to master under scaleReads: replica when a shard has 0 healthy replicas', async () => {
    let masterGets = 0
    const master = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply([
            {
              slots: [0, 16383],
              nodes: [
                { id: 'm1', endpoint: '127.0.0.1', port: master.port, role: 'master', health: 'online' },
                { id: 'r1', endpoint: '127.0.0.1', port: 19999, role: 'replica', health: 'failed' },
              ],
            },
          ]),
        )
        return
      }
      if (op === 'GET') {
        masterGets += 1
        socket.write(respBulk('master-fallback'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: master.port }],
      scaleReads: 'replica',
    })

    try {
      await cluster.connect()
      assert.equal(await cluster.get('any-key'), 'master-fallback')
      assert.equal(masterGets, 1)
    } finally {
      await cluster.close()
      await master.close()
    }
  })

  it('routes Sharded Pub/Sub SSUBSCRIBE by slot and auto-resubscribes on server-initiated sunsubscribe migration push', async () => {
    const channel = findKeyInSlotRange(0, 8191)
    const chSlot = keySlot(channel)
    let migrated = false
    let shard1SubSocket: Socket | undefined
    let shard2SubSocket: Socket | undefined
    let shard2Subscribed = false

    let pubShard1Port = 0
    let pubShard2Port = 0
    const shard2 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply(
            migrated
              ? [
                  {
                    slots: [0, 16383],
                    nodes: [{ id: 's2', endpoint: '127.0.0.1', port: pubShard2Port, role: 'master', health: 'online' }],
                  },
                ]
              : [
                  {
                    slots: [0, 8191],
                    nodes: [{ id: 's1', endpoint: '127.0.0.1', port: pubShard1Port, role: 'master', health: 'online' }],
                  },
                  {
                    slots: [8192, 16383],
                    nodes: [{ id: 's2', endpoint: '127.0.0.1', port: pubShard2Port, role: 'master', health: 'online' }],
                  },
                ],
          ),
        )
        return
      }
      if (op === 'SSUBSCRIBE') {
        shard2SubSocket = socket
        shard2Subscribed = true
        const ch = cmd.args[1] ?? ''
        socket.write(respPush([respBulk('ssubscribe'), respBulk(ch), respInt(1)]))
        return
      }
      socket.write(respSimple('OK'))
    })
    pubShard2Port = shard2.port

    const shard1 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && cmd.args[1]?.toUpperCase() === 'SHARDS') {
        socket.write(
          makeShardReply(
            migrated
              ? [
                  {
                    slots: [0, 16383],
                    nodes: [{ id: 's2', endpoint: '127.0.0.1', port: shard2.port, role: 'master', health: 'online' }],
                  },
                ]
              : [
                  {
                    slots: [0, 8191],
                    nodes: [{ id: 's1', endpoint: '127.0.0.1', port: shard1.port, role: 'master', health: 'online' }],
                  },
                  {
                    slots: [8192, 16383],
                    nodes: [{ id: 's2', endpoint: '127.0.0.1', port: shard2.port, role: 'master', health: 'online' }],
                  },
                ],
          ),
        )
        return
      }
      if (op === 'SSUBSCRIBE') {
        shard1SubSocket = socket
        const ch = cmd.args[1] ?? ''
        socket.write(respPush([respBulk('ssubscribe'), respBulk(ch), respInt(1)]))
        return
      }
      socket.write(respSimple('OK'))
    })
    pubShard1Port = shard1.port

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: shard1.port }],
    })
    const sub = cluster.createShardedSubscriber()
    const received: PubSubMessage[] = []
    const unsub = sub.onMessage((msg) => {
      received.push(msg)
    })

    try {
      await cluster.connect()
      assert.equal(chSlot >= 0 && chSlot <= 8191, true)
      await sub.sSubscribe(channel)
      assert.notEqual(shard1SubSocket, undefined)
      assert.equal(shard2Subscribed, false)

      if (shard1SubSocket !== undefined) {
        shard1SubSocket.write(
          respPush([respBulk('smessage'), respBulk(channel), respBulk('before-mig')]),
        )
      }
      await waitMs(25)

      // Migrate slot to shard2 and emit server-initiated sunsubscribe push from shard1
      migrated = true
      if (shard1SubSocket !== undefined) {
        shard1SubSocket.write(
          respPush([respBulk('sunsubscribe'), respBulk(channel), respInt(0)]),
        )
      }

      for (let i = 0; i < 40; i += 1) {
        if (shard2Subscribed && shard2SubSocket !== undefined) {
          break
        }
        await waitMs(15)
      }
      assert.equal(shard2Subscribed, true)
      assert.notEqual(shard2SubSocket, undefined)

      if (shard2SubSocket !== undefined) {
        shard2SubSocket.write(
          respPush([respBulk('smessage'), respBulk(channel), respBulk('after-mig')]),
        )
      }
      await waitMs(25)

      assert.equal(received.length, 2)
      const first = received[0]
      const second = received[1]
      assert.equal(first?.kind, 'smessage')
      if (first?.kind === 'smessage') {
        assert.equal(first.payload, 'before-mig')
      }
      assert.equal(second?.kind, 'smessage')
      if (second?.kind === 'smessage') {
        assert.equal(second.payload, 'after-mig')
      }
    } finally {
      unsub()
      await sub.close()
      await cluster.close()
      await shard1.close()
      await shard2.close()
    }
  })
})

function collectTsFiles(dir: string, out: string[]): void {
  const entries = readdirSync(dir)
  for (let i = 0; i < entries.length; i += 1) {
    const name = entries[i]
    if (name === undefined) {
      continue
    }
    const full = join(dir, name)
    const st = statSync(full)
    if (st.isDirectory()) {
      collectTsFiles(full, out)
    } else if (name.endsWith('.ts')) {
      out.push(full)
    }
  }
}

describe('Core zero-@hyperts/* import boundary', () => {
  it('imports zero @hyperts/threads, @hyperts/di, or @hyperts/schema symbols in core src/', () => {
    const srcDir = join(process.cwd(), 'src')
    const files: string[] = []
    collectTsFiles(srcDir, files)
    assert.equal(files.length > 0, true)

    const forbidden = [
      '@hyperts/threads',
      '@hyperts/di',
      '@hyperts/schema',
    ]
    const excluded = new Set(['realms.ts', 'di.ts', 'schema.ts'])

    for (let i = 0; i < files.length; i += 1) {
      const file = files[i]
      if (file === undefined) {
        continue
      }
      const rel = relative(srcDir, file)
      if (excluded.has(rel)) {
        continue
      }
      const content = readFileSync(file, 'utf-8')
      for (let j = 0; j < forbidden.length; j += 1) {
        const pkg = forbidden[j]
        if (pkg !== undefined) {
          assert.equal(
            content.includes(pkg),
            false,
            `Core file src/${rel} must not reference ${pkg}`,
          )
        }
      }
    }
  })
})
