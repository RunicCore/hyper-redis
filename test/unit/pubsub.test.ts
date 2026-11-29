import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import { RedisClient, createClient } from '../../src/client/index.ts'
import { bLPopSpec } from '../../src/commands/index.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_HANDSHAKE_FAILED,
  ERR_OFFLINE_QUEUE_FULL,
  RedisConnectionError,
} from '../../src/errors.ts'
import {
  RedisSubscriber,
  createSubscriber,
  type PubSubMessage,
} from '../../src/pubsub/index.ts'
import { RespDecoder, type RespValue } from '../../src/resp/index.ts'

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
  onCommand: (cmd: ParsedCommand, socket: Socket, connIndex: number) => void,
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
          const args = decodeCommandArgs(reply.value)
          onCommand({ args }, socket, connIdx)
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

function respPush(items: readonly string[]): string {
  return `>${items.length}\r\n${items.join('')}`
}

function respArray(items: readonly string[]): string {
  return `*${items.length}\r\n${items.join('')}`
}

function respInt(n: number): string {
  return `:${n}\r\n`
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('RedisSubscriber', () => {
  it('handles RESP3 SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE pushes, interleaved messages, and server-initiated sunsubscribe', async () => {
    let subSocket: Socket | undefined
    let subCount = 0

    const server = await startMockServer((cmd, socket) => {
      subSocket = socket
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE') {
        subCount += 1
        const ch = cmd.args[1] ?? ''
        // Send an interleaved message before confirmation push to prove out-of-band routing
        socket.write(
          respPush([respBulk('message'), respBulk('news'), respBulk('early')]),
        )
        socket.write(
          respPush([respBulk('subscribe'), respBulk(ch), respInt(subCount)]),
        )
        return
      }
      if (op === 'PSUBSCRIBE') {
        subCount += 1
        const pat = cmd.args[1] ?? ''
        socket.write(
          respPush([respBulk('psubscribe'), respBulk(pat), respInt(subCount)]),
        )
        return
      }
      if (op === 'SSUBSCRIBE') {
        subCount += 1
        const ch = cmd.args[1] ?? ''
        socket.write(
          respPush([respBulk('ssubscribe'), respBulk(ch), respInt(subCount)]),
        )
        return
      }
      if (op === 'SUNSUBSCRIBE') {
        subCount = Math.max(0, subCount - 1)
        const ch = cmd.args[1] ?? ''
        socket.write(
          respPush([respBulk('sunsubscribe'), respBulk(ch), respInt(subCount)]),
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
    const received: PubSubMessage[] = []
    const unsub = sub.onMessage((msg) => {
      received.push(msg)
    })

    try {
      await sub.connect()
      assert.equal(sub.negotiatedProtocol, 3)

      await sub.subscribe('news')
      await sub.pSubscribe('alerts:*')
      await sub.sSubscribe('shard:1', 'shard:2')

      assert.equal(sub.activeChannels.has('news'), true)
      assert.equal(sub.activePatterns.has('alerts:*'), true)
      assert.equal(sub.activeShardedChannels.has('shard:1'), true)
      assert.equal(sub.activeShardedChannels.has('shard:2'), true)

      assert.notEqual(subSocket, undefined)
      if (subSocket !== undefined) {
        subSocket.write(
          respPush([
            respBulk('pmessage'),
            respBulk('alerts:*'),
            respBulk('alerts:cpu'),
            respBulk('high'),
          ]),
        )
        subSocket.write(
          respPush([
            respBulk('smessage'),
            respBulk('shard:1'),
            respBulk('hello-shard'),
          ]),
        )
        // Server-initiated slot-migration sunsubscribe push for shard:1
        subSocket.write(
          respPush([
            respBulk('sunsubscribe'),
            respBulk('shard:1'),
            respInt(1),
          ]),
        )
      }

      await waitMs(30)

      // Solicited sUnsubscribe for shard:2 must resolve waiter and NOT emit sunsubscribe event
      await sub.sUnsubscribe('shard:2')

      assert.equal(sub.activeShardedChannels.has('shard:1'), false)
      assert.equal(sub.activeShardedChannels.has('shard:2'), false)

      assert.equal(received.length, 4)
      const m0 = received[0]
      const m1 = received[1]
      const m2 = received[2]
      const m3 = received[3]
      assert.equal(m0?.kind, 'message')
      if (m0?.kind === 'message') {
        assert.equal(m0.channel, 'news')
        assert.equal(m0.payload, 'early')
        assert.deepEqual(m0.bytes, new TextEncoder().encode('early'))
      }
      assert.equal(m1?.kind, 'pmessage')
      if (m1?.kind === 'pmessage') {
        assert.equal(m1.pattern, 'alerts:*')
        assert.equal(m1.channel, 'alerts:cpu')
        assert.equal(m1.payload, 'high')
      }
      assert.equal(m2?.kind, 'smessage')
      if (m2?.kind === 'smessage') {
        assert.equal(m2.channel, 'shard:1')
        assert.equal(m2.payload, 'hello-shard')
      }
      assert.equal(m3?.kind, 'sunsubscribe')
      if (m3?.kind === 'sunsubscribe') {
        assert.equal(m3.channel, 'shard:1')
        assert.equal(m3.count, 1)
      }
    } finally {
      unsub()
      await sub.close()
      await server.close()
    }
  })

  it('handles RESP2 subscriber state machine including ["pong", payload]', async () => {
    let subSocket: Socket | undefined

    const server = await startMockServer((cmd, socket) => {
      subSocket = socket
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'SUBSCRIBE') {
        const ch = cmd.args[1] ?? ''
        socket.write(
          respArray([respBulk('subscribe'), respBulk(ch), respInt(1)]),
        )
        return
      }
      if (op === 'PING') {
        const payload = cmd.args[1] ?? ''
        socket.write(respArray([respBulk('pong'), respBulk(payload)]))
        return
      }
      socket.write(respSimple('OK'))
    })

    const sub = new RedisSubscriber({
      host: '127.0.0.1',
      port: server.port,
      protocol: 2,
      reconnect: false,
    })

    const received: PubSubMessage[] = []
    sub.onMessage((msg) => {
      received.push(msg)
    })

    try {
      await sub.connect()
      assert.equal(sub.negotiatedProtocol, 2)

      await sub.subscribe('ch2')
      const pongEmpty = await sub.ping()
      assert.equal(pongEmpty, '')

      const pongHello = await sub.ping('hello-resp2')
      assert.equal(pongHello, 'hello-resp2')

      if (subSocket !== undefined) {
        subSocket.write(
          respArray([respBulk('message'), respBulk('ch2'), respBulk('v2-msg')]),
        )
      }
      await waitMs(25)

      assert.equal(received.length, 1)
      const first = received[0]
      assert.equal(first?.kind, 'message')
      if (first?.kind === 'message') {
        assert.equal(first.channel, 'ch2')
        assert.equal(first.payload, 'v2-msg')
      }
    } finally {
      await sub.close()
      await server.close()
    }
  })

  it('automatically resubscribes channels, patterns, and sharded channels on reconnect', async () => {
    const subsByConn = new Map<number, string[]>()
    let firstSocket: Socket | undefined

    const server = await startMockServer((cmd, socket, connIdx) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        if (connIdx === 1) {
          firstSocket = socket
        }
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE' || op === 'PSUBSCRIBE' || op === 'SSUBSCRIBE') {
        const list = subsByConn.get(connIdx) ?? []
        list.push(`${op}:${cmd.args[1] ?? ''}`)
        subsByConn.set(connIdx, list)
        const tag = op.toLowerCase()
        socket.write(
          respPush([respBulk(tag), respBulk(cmd.args[1] ?? ''), respInt(1)]),
        )
        return
      }
      socket.write(respSimple('OK'))
    })

    const sub = createSubscriber({
      host: '127.0.0.1',
      port: server.port,
      reconnect: true,
      reconnectBaseDelayMs: 15,
      reconnectMaxDelayMs: 40,
    })

    try {
      await sub.connect()
      await sub.subscribe('chanA')
      await sub.pSubscribe('pat*')
      await sub.sSubscribe('shardA')

      assert.deepEqual(subsByConn.get(1), [
        'SUBSCRIBE:chanA',
        'PSUBSCRIBE:pat*',
        'SSUBSCRIBE:shardA',
      ])

      // Simulate unexpected TCP drop
      if (firstSocket !== undefined) {
        firstSocket.destroy()
      }

      // Wait until reconnect + onBeforeReady completes
      for (let i = 0; i < 40; i += 1) {
        if (subsByConn.get(2)?.length === 3 && sub.status === 'ready') {
          break
        }
        await waitMs(20)
      }

      assert.equal(sub.status, 'ready')
      assert.deepEqual(subsByConn.get(2), [
        'SUBSCRIBE:chanA',
        'PSUBSCRIBE:pat*',
        'SSUBSCRIBE:shardA',
      ])
    } finally {
      await sub.close()
      await server.close()
    }
  })

  it('supports messages() with drop-oldest, error overflow, and AbortSignal cleanup', async () => {
    let subSocket: Socket | undefined

    const server = await startMockServer((cmd, socket) => {
      subSocket = socket
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE') {
        socket.write(
          respPush([
            respBulk('subscribe'),
            respBulk(cmd.args[1] ?? ''),
            respInt(1),
          ]),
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

    try {
      await sub.connect()
      await sub.subscribe('stream')

      // 1. drop-oldest with maxBuffer: 2
      const ac1 = new AbortController()
      const iterDrop = sub.messages({
        maxBuffer: 2,
        onOverflow: 'drop-oldest',
        signal: ac1.signal,
      })
      // Start the generator so its listener is registered before messages arrive
      const firstPull = iterDrop.next()

      assert.notEqual(subSocket, undefined)
      if (subSocket !== undefined) {
        subSocket.write(
          respPush([respBulk('message'), respBulk('stream'), respBulk('m1')]),
        )
      }
      const r1 = await firstPull
      assert.equal(r1.done, false)
      if (r1.done !== true) {
        assert.equal(r1.value.kind, 'message')
        if (r1.value.kind === 'message') {
          assert.equal(r1.value.payload, 'm1')
        }
      }

      // Push 3 messages while consumer is paused -> m2 dropped, m3 and m4 kept
      if (subSocket !== undefined) {
        subSocket.write(
          respPush([respBulk('message'), respBulk('stream'), respBulk('m2')]) +
            respPush([
              respBulk('message'),
              respBulk('stream'),
              respBulk('m3'),
            ]) +
            respPush([respBulk('message'), respBulk('stream'), respBulk('m4')]),
        )
      }
      await waitMs(25)

      const r2 = await iterDrop.next()
      const r3 = await iterDrop.next()
      assert.equal(r2.done, false)
      if (r2.done !== true) {
        assert.equal(r2.value.kind, 'message')
        if (r2.value.kind === 'message') {
          assert.equal(r2.value.payload, 'm3')
        }
      }
      assert.equal(r3.done, false)
      if (r3.done !== true) {
        assert.equal(r3.value.kind, 'message')
        if (r3.value.kind === 'message') {
          assert.equal(r3.value.payload, 'm4')
        }
      }

      // Abort while waiting -> generator finishes cleanly
      const pendingPull = iterDrop.next()
      ac1.abort()
      const abortedRes = await pendingPull
      assert.equal(abortedRes.done, true)

      // 2. onOverflow: 'error' with maxBuffer: 2
      const iterErr = sub.messages({ maxBuffer: 2, onOverflow: 'error' })
      const primeErr = iterErr.next()
      if (subSocket !== undefined) {
        subSocket.write(
          respPush([respBulk('message'), respBulk('stream'), respBulk('e1')]),
        )
      }
      const e1 = await primeErr
      assert.equal(e1.done, false)

      if (subSocket !== undefined) {
        subSocket.write(
          respPush([respBulk('message'), respBulk('stream'), respBulk('e2')]) +
            respPush([
              respBulk('message'),
              respBulk('stream'),
              respBulk('e3'),
            ]) +
            respPush([respBulk('message'), respBulk('stream'), respBulk('e4')]),
        )
      }
      await waitMs(25)

      await assert.rejects(
        () => iterErr.next(),
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_OFFLINE_QUEUE_FULL,
      )
    } finally {
      await sub.close()
      await server.close()
    }
  })
})

describe('RedisClient', () => {
  it('supports RESP3 enableTracking invalidation pushes and re-enables with onInvalidate(null) on reconnect', async () => {
    const trackingCmds: (readonly string[])[] = []
    let currentSocket: Socket | undefined

    const server = await startMockServer((cmd, socket) => {
      currentSocket = socket
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'CLIENT' && cmd.args[1]?.toUpperCase() === 'TRACKING') {
        trackingCmds.push(cmd.args)
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'GET') {
        socket.write(respBulk('val'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = createClient({
      host: '127.0.0.1',
      port: server.port,
      reconnect: true,
      reconnectBaseDelayMs: 15,
      reconnectMaxDelayMs: 40,
    })

    const invalidations: (readonly string[] | null)[] = []

    try {
      await client.connect()
      await client.enableTracking({
        mode: 'bcast',
        prefixes: ['user:', 'sess:'],
        noloop: true,
        onInvalidate: (keys) => {
          invalidations.push(keys)
        },
      })

      assert.deepEqual(trackingCmds[0], [
        'CLIENT',
        'TRACKING',
        'ON',
        'BCAST',
        'PREFIX',
        'user:',
        'PREFIX',
        'sess:',
        'NOLOOP',
      ])

      // Push key invalidation from server
      if (currentSocket !== undefined) {
        currentSocket.write(
          respPush([
            respBulk('invalidate'),
            respArray([respBulk('user:1'), respBulk('sess:9')]),
          ]),
        )
      }
      await waitMs(25)

      assert.deepEqual(invalidations, [['user:1', 'sess:9']])

      // Drop connection to trigger reconnect -> must call onInvalidate(null) and re-send CLIENT TRACKING ON
      if (currentSocket !== undefined) {
        currentSocket.destroy()
      }

      for (let i = 0; i < 40; i += 1) {
        if (trackingCmds.length >= 2 && client.status === 'ready') {
          break
        }
        await waitMs(20)
      }

      assert.equal(client.status, 'ready')
      assert.equal(trackingCmds.length, 2)
      assert.deepEqual(invalidations, [['user:1', 'sess:9'], null])
      assert.equal(await client.get('user:1'), 'val')
    } finally {
      await client.close()
      await server.close()
    }
  })

  it('rejects enableTracking on RESP2 and rejects blocking CommandSpec on multiplexed RedisClient (1008)', async () => {
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write(respError("ERR unknown command 'HELLO'"))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = new RedisClient({
      host: '127.0.0.1',
      port: server.port,
      protocol: 2,
      reconnect: false,
    })

    try {
      await client.connect()
      assert.equal(client.negotiatedProtocol, 2)

      await assert.rejects(
        () =>
          client.enableTracking({
            mode: 'default',
            onInvalidate: () => {},
          }),
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_HANDSHAKE_FAILED,
      )

      await assert.rejects(
        () => client.exec(bLPopSpec(['q1'], 5)),
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_BLOCKING_ON_MULTIPLEXED,
      )
    } finally {
      await client.close()
      await server.close()
    }
  })
})
