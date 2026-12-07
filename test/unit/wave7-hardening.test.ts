import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import { createCluster } from '../../src/cluster/index.ts'
import {
  decodeReplyForSpec,
  decodeString,
  defineScript,
  delSpec,
  existsSpec,
  getSpec,
  lPosCountSpec,
  lPosSpec,
  mGetBytesSpec,
  mGetSpec,
  unlinkSpec,
} from '../../src/commands/index.ts'
import { parseRedisUrl } from '../../src/config.ts'
import { RedisConnection } from '../../src/connection/index.ts'
import { ERR_INVALID_CONFIG, RedisConnectionError } from '../../src/errors.ts'
import { createDedicatedClient } from '../../src/pool/index.ts'
import { createSubscriber, type PubSubMessage } from '../../src/pubsub/index.ts'
import {
  realmClusterConfigToClusterConfig,
  realmSentinelConfigToSentinelConfig,
} from '../../src/realms.ts'
import {
  RespDecoder,
  type RespValue,
  type Utf8Decoder,
} from '../../src/resp/index.ts'
import { createSentinelClient } from '../../src/sentinel/index.ts'

interface MockServer {
  readonly port: number
  readonly connectionCount: () => number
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
  onCommand: (args: readonly string[], socket: Socket, connIdx: number) => void,
): Promise<MockServer> {
  return new Promise<MockServer>((resolve, reject) => {
    const sockets = new Set<Socket>()
    let connCounter = 0

    const server: Server = createServer((socket: Socket) => {
      connCounter += 1
      const connIdx = connCounter
      sockets.add(socket)
      const decoder = new RespDecoder()

      socket.on('data', (chunk: Buffer) => {
        decoder.feed(chunk, (reply) => {
          onCommand(decodeCommandArgs(reply.value), socket, connIdx)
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
        connectionCount: (): number => connCounter,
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

function respBulk(s: string): string {
  const bytes = new TextEncoder().encode(s)
  return `$${bytes.byteLength}\r\n${s}\r\n`
}

function respInt(n: number): string {
  return `:${n}\r\n`
}

function respPush(items: readonly string[]): string {
  return `>${items.length}\r\n${items.join('')}`
}

function respArray(items: readonly string[]): string {
  return `*${items.length}\r\n${items.join('')}`
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('Wave 7 Hardening Regressions', () => {
  it('B-4: non-subscriber RedisConnection never shifts inFlight on unhandled RESP3 push frames', async () => {
    const server = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'GET') {
        // Send an unsolicited RESP3 push BEFORE the actual GET reply
        socket.write(
          respPush([respBulk('server-notice'), respBulk('maintenance')]),
        )
        socket.write(respBulk('actual-value'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const pushes: number[] = []
    const conn = new RedisConnection(
      { host: '127.0.0.1', port: server.port, reconnect: false },
      {
        onPush: (items): boolean => {
          pushes.push(items.length)
          return false // even returning false must NOT shift inFlight
        },
      },
    )

    try {
      await conn.connect()
      const reply = await conn.sendRaw(['GET', 'k'])
      assert.equal(reply.value.kind, 'bulk')
      if (reply.value.kind === 'bulk') {
        assert.equal(new TextDecoder().decode(reply.value.bytes), 'actual-value')
      }
      assert.deepEqual(pushes, [2])
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('B-4 & I-2: RedisSubscriber ignores unknown pushes and tracks sunsubscribe per-channel', async () => {
    const server = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SSUBSCRIBE') {
        socket.write(
          respPush([respBulk('ssubscribe'), respBulk(args[1] ?? ''), respInt(1)]),
        )
        return
      }
      if (op === 'PING') {
        // Interleave an unknown RESP3 push (invalidate) before the pong push
        socket.write(
          respPush([respBulk('invalidate'), respArray([respBulk('k1')])]),
        )
        socket.write(respPush([respBulk('pong'), respBulk(args[1] ?? '')]))
        return
      }
      if (op === 'SUNSUBSCRIBE') {
        const ch = args[1] ?? ''
        // Send an unsolicited sunsubscribe for chB while chA's SUNSUBSCRIBE is in-flight
        socket.write(
          respPush([respBulk('sunsubscribe'), respBulk('chB'), respInt(1)]),
        )
        socket.write(
          respPush([respBulk('sunsubscribe'), respBulk(ch), respInt(0)]),
        )
        return
      }
      socket.write(respSimple('OK'))
    })

    const sub = createSubscriber({
      host: '127.0.0.1',
      port: server.port,
      reconnect: false,
    })
    const events: PubSubMessage[] = []
    sub.onMessage((msg) => {
      events.push(msg)
    })

    try {
      await sub.connect()
      await sub.sSubscribe('chA', 'chB')
      const pong = await sub.ping('still-aligned')
      assert.equal(pong, 'still-aligned')

      await sub.sUnsubscribe('chA')
      assert.equal(sub.activeShardedChannels.has('chA'), false)
      assert.equal(sub.activeShardedChannels.has('chB'), false)
      assert.equal(events.length, 1)
      assert.deepEqual(events[0], {
        kind: 'sunsubscribe',
        channel: 'chB',
        count: 1,
      })
    } finally {
      await sub.close()
      await server.close()
    }
  })

  it('I-1: decodeReplyForSpec threads caller-provided Utf8Decoder instance', () => {
    let decodeCalls = 0
    const innerDec = new TextDecoder('utf-8')
    const customDec: Utf8Decoder = {
      encoding: innerDec.encoding,
      fatal: innerDec.fatal,
      ignoreBOM: innerDec.ignoreBOM,
      decode(input?: Uint8Array): string {
        decodeCalls += 1
        return innerDec.decode(input)
      },
    }
    const spec = getSpec('k')
    const val = decodeReplyForSpec(
      spec,
      { kind: 'bulk', bytes: new TextEncoder().encode('hello') },
      customDec,
    )
    assert.equal(val, 'hello')
    assert.equal(decodeCalls, 1)
  })

  it('I-3: RedisConnection tracks raw MULTI/EXEC/DISCARD and DedicatedRedisClient.watch cleans up with DISCARD', async () => {
    const seenCmds: string[] = []
    const server = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      seenCmds.push(op)
      if (op === 'SET') {
        socket.write(respSimple('QUEUED'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = createDedicatedClient({
      host: '127.0.0.1',
      port: server.port,
      reconnect: false,
    })

    try {
      await client.connect()
      await client.watch(['k1'], async (c) => {
        await c.raw('MULTI')
        assert.equal(c.connection.isInMulti, true)
        await c.raw('SET', 'k1', 'v1')
        // Return without calling EXEC -> watch() must send DISCARD then UNWATCH
      })
      assert.equal(client.connection.isInMulti, false)
      assert.deepEqual(seenCmds, ['WATCH', 'MULTI', 'SET', 'DISCARD', 'UNWATCH'])
    } finally {
      await client.close()
      await server.close()
    }
  })

  it('I-4: parseRedisUrl strips #fragment and redacts credentials from thrown errors', () => {
    const p1 = parseRedisUrl('redis://127.0.0.1:6380/2#section-heading')
    assert.deepEqual(p1.endpoint, { kind: 'tcp', host: '127.0.0.1', port: 6380 })
    assert.equal(p1.db, 2)

    const p2 = parseRedisUrl('redis://127.0.0.1:6379?db=4&clientName=app#frag')
    assert.equal(p2.db, 4)
    assert.equal(p2.clientName, 'app')

    assert.throws(
      () => parseRedisUrl('alice:supersecret@127.0.0.1:6379?password=othersecret'),
      (err: unknown) => {
        if (!(err instanceof RedisConnectionError)) {
          return false
        }
        assert.equal(err.code, ERR_INVALID_CONFIG)
        assert.equal(err.message.includes('supersecret'), false)
        assert.equal(err.message.includes('othersecret'), false)
        assert.equal(err.message.includes('***'), true)
        return true
      },
    )
  })

  it('I-6: RedisSentinelClient.runScript routes read scripts to replica under readPreference: replica', async () => {
    const masterCmds: string[] = []
    const replicaCmds: string[] = []

    const masterServer = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(
          respArray([respBulk('master'), respInt(100), respArray([])]),
        )
        return
      }
      masterCmds.push(op)
      socket.write(respBulk('from-master'))
    })

    const replicaServer = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      replicaCmds.push(op)
      socket.write(respBulk('from-replica'))
    })

    const sentinelServer = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SENTINEL' && args[1] === 'get-master-addr-by-name') {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(masterServer.port))]),
        )
        return
      }
      if (op === 'SENTINEL' && args[1] === 'replicas') {
        socket.write(
          respArray([
            respArray([
              respBulk('ip'),
              respBulk('127.0.0.1'),
              respBulk('port'),
              respBulk(String(replicaServer.port)),
              respBulk('master-link-status'),
              respBulk('ok'),
              respBulk('flags'),
              respBulk('slave'),
            ]),
          ]),
        )
        return
      }
      socket.write(respSimple('OK'))
    })

    const sentinel = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinelServer.port }],
      masterName: 'mymaster',
      readPreference: 'replica',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    const readScript = defineScript({
      source: 'return "ok"',
      access: 'read',
      decode: decodeString,
    })

    try {
      await sentinel.connect()
      const r1 = await sentinel.runScript(readScript, ['k'], [])
      const r2 = await sentinel.runScript(readScript, ['k'], [])
      assert.equal(r1, 'from-replica')
      assert.equal(r2, 'from-replica')
      assert.deepEqual(replicaCmds, ['EVAL_RO', 'EVALSHA_RO'])
      assert.deepEqual(masterCmds, [])
    } finally {
      await sentinel.close()
      await sentinelServer.close()
      await replicaServer.close()
      await masterServer.close()
    }
  })

  it('I-7: RedisCluster closes tracked sharded subscribers and refreshes topology via ready clients first', async () => {
    let clusterShardsCalls = 0
    let nodePort = 0

    const nodeServer = await startMockServer((args, socket) => {
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLUSTER' && args[1]?.toUpperCase() === 'SHARDS') {
        clusterShardsCalls += 1
        socket.write(
          respArray([
            respArray([
              respBulk('slots'),
              respArray([respInt(0), respInt(16383)]),
              respBulk('nodes'),
              respArray([
                respArray([
                  respBulk('id'),
                  respBulk('node-1'),
                  respBulk('endpoint'),
                  respBulk('127.0.0.1'),
                  respBulk('port'),
                  respInt(nodePort),
                  respBulk('role'),
                  respBulk('master'),
                  respBulk('health'),
                  respBulk('online'),
                ]),
              ]),
            ]),
          ]),
        )
        return
      }
      if (op === 'SSUBSCRIBE') {
        socket.write(
          respPush([respBulk('ssubscribe'), respBulk(args[1] ?? ''), respInt(1)]),
        )
        return
      }
      if (op === 'GET') {
        socket.write(respBulk('v'))
        return
      }
      socket.write(respSimple('OK'))
    })
    nodePort = nodeServer.port

    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: nodePort }],
      minRefreshIntervalMs: 0,
    })

    try {
      await cluster.connect()
      assert.equal(await cluster.get('k1'), 'v')
      const connsBeforeRefresh = nodeServer.connectionCount()

      // Refresh topology: should reuse the existing ready client (no new TCP connection!)
      await cluster.refreshTopology(true)
      assert.equal(nodeServer.connectionCount(), connsBeforeRefresh)
      assert.equal(clusterShardsCalls, 2)

      // Tracked sharded subscriber must close when cluster.close() runs
      const sub = cluster.createShardedSubscriber()
      await sub.sSubscribe('chan1')
      assert.equal(sub.activeShardedChannels.has('chan1'), true)

      await cluster.close()
      assert.equal(sub.activeShardedChannels.size, 0)
    } finally {
      await cluster.close()
      await nodeServer.close()
    }
  })

  it('I-8: background reconnect timer unrefs when idle and refs on offline-queued command', async () => {
    let firstSocket: Socket | undefined
    const server = await startMockServer((args, socket, connIdx) => {
      if (connIdx === 1) {
        firstSocket = socket
      }
      const op = args[0]?.toUpperCase() ?? ''
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'PING') {
        socket.write(respSimple('PONG'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      reconnect: true,
      reconnectBaseDelayMs: 40,
      reconnectMaxDelayMs: 60,
    })

    try {
      await conn.connect()
      assert.equal(conn.status, 'ready')
      if (firstSocket !== undefined) {
        firstSocket.destroy()
      }
      await waitMs(10)
      assert.equal(conn.status, 'reconnecting')

      // Queue a command while reconnecting -> timer.ref() and eventually resolves after reconnect
      const reply = await conn.sendRaw(['PING'])
      assert.equal(reply.value.kind, 'simple')
      if (reply.value.kind === 'simple') {
        assert.equal(reply.value.value, 'PONG')
      }
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('I-9: Realm sentinel/cluster configs convert TLS, natMap, and retry/poll/refresh fields; ClusterPipeline/ClusterMulti have full builder parity', () => {
    const sentinelCfg = realmSentinelConfigToSentinelConfig({
      sentinels: [{ host: '10.0.0.1', port: 26379 }],
      masterName: 'mymaster',
      tls: true,
      tlsServername: 'redis.internal',
      sentinelTls: true,
      sentinelTlsRejectUnauthorized: false,
      allowResp2Fallback: false,
      natMap: [['10.0.0.2:6379', '127.0.0.1:16379']],
      failoverRetryAttempts: 5,
      failoverRetryDelayMs: 250,
      pollIntervalMs: 3000,
      watchEvents: false,
    })
    assert.equal(sentinelCfg.allowResp2Fallback, false)
    assert.equal(sentinelCfg.failoverRetryAttempts, 5)
    assert.equal(sentinelCfg.failoverRetryDelayMs, 250)
    assert.equal(sentinelCfg.pollIntervalMs, 3000)
    assert.equal(sentinelCfg.watchEvents, false)
    assert.equal(typeof sentinelCfg.tls, 'object')
    assert.equal(typeof sentinelCfg.sentinelTls, 'object')
    assert.equal(sentinelCfg.natMap instanceof Map, true)

    const clusterCfg = realmClusterConfigToClusterConfig({
      rootNodes: [{ host: '10.0.0.1', port: 7000 }],
      tls: true,
      tlsCa: 'CERT',
      allowResp2Fallback: false,
      natMap: [['10.0.0.1:7000', '127.0.0.1:17000']],
      minRefreshIntervalMs: 500,
      retryDelayMs: 200,
    })
    assert.equal(clusterCfg.allowResp2Fallback, false)
    assert.equal(clusterCfg.minRefreshIntervalMs, 500)
    assert.equal(clusterCfg.retryDelayMs, 200)
    assert.equal(typeof clusterCfg.tls, 'object')
    assert.equal(clusterCfg.natMap instanceof Map, true)

    // Verify ClusterPipeline & ClusterMulti expose the extended builders from CommandBatchBase
    const cluster = createCluster({
      rootNodes: [{ host: '127.0.0.1', port: 7000 }],
    })
    const pipe = cluster
      .pipeline()
      .setGet('{t}:k', 'v')
      .mGet(['{t}:k'])
      .unlink(['{t}:k'])
      .exists(['{t}:k'])
      .decr('{t}:c')
      .decrBy('{t}:c', 2)
      .pExpire('{t}:k', 1000)
      .ttl('{t}:k')
      .pTtl('{t}:k')
      .persist('{t}:k')
      .hGetBytes('{t}:h', 'f')
      .hDel('{t}:h', ['f'])
      .hIncrBy('{t}:h', 'n', 1)
      .lPop('{t}:l')
      .rPop('{t}:l')
      .lLen('{t}:l')
      .sRem('{t}:s', ['a'])
      .sIsMember('{t}:s', 'a')
      .sCard('{t}:s')
      .zRem('{t}:z', ['a'])
      .zScore('{t}:z', 'a')
      .zRank('{t}:z', 'a')
      .zRangeWithScores('{t}:z', 0, -1)
      .zCard('{t}:z')
      .xAdd('{t}:x', [['a', '1']])
      .xRange('{t}:x', '-', '+')
      .xLen('{t}:x')
      .pfAdd('{t}:pf', ['a'])
      .pfCount(['{t}:pf'])
      .echo('hi')
    assert.equal(pipe.length, 30)

    const multi = cluster
      .multi()
      .setGet('{t}:k', 'v')
      .unlink(['{t}:k'])
      .zRangeWithScores('{t}:z', 0, -1)
      .echo('hi')
    assert.equal(multi.length, 4)
    cluster.disconnect()
  })

  it('M-2 & M-3: lPos/lPosCount wire LPosOptions and empty key arrays throw ERR_INVALID_CONFIG (1007)', () => {
    const p1 = lPosSpec('list', 'a', { rank: 2, maxLen: 50 })
    assert.deepEqual(p1.args, ['LPOS', 'list', 'a', 'RANK', 2, 'MAXLEN', 50])

    const p2 = lPosCountSpec('list', 'a', { rank: -1, count: 3, maxLen: 100 })
    assert.deepEqual(p2.args, [
      'LPOS',
      'list',
      'a',
      'RANK',
      -1,
      'COUNT',
      3,
      'MAXLEN',
      100,
    ])

    const p3 = lPosCountSpec('list', 'a')
    assert.deepEqual(p3.args, ['LPOS', 'list', 'a', 'COUNT', 0])

    for (const fn of [
      () => delSpec([]),
      () => unlinkSpec([]),
      () => existsSpec([]),
      () => mGetSpec([]),
      () => mGetBytesSpec([]),
    ]) {
      assert.throws(
        fn,
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_INVALID_CONFIG,
      )
    }
  })
})
