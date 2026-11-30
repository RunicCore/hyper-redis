import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import { RedisConnection, RingQueue } from '../../src/connection/index.ts'
import {
  ERR_CLIENT_CLOSED,
  ERR_COMMAND_TIMEOUT,
  ERR_CONNECTION_CLOSED,
  ERR_INVALID_PREFIX,
  RedisConnectionError,
  RedisProtocolError,
  RedisTimeoutError,
} from '../../src/errors.ts'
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
  onCommand: (
    cmd: ParsedCommand,
    socket: Socket,
    connIndex: number,
  ) => void,
  onRawChunk?: (chunk: Uint8Array, connIndex: number) => void,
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
        if (onRawChunk !== undefined) {
          onRawChunk(chunk, connIdx)
        }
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

function readSimpleOrBulk(val: RespValue): string {
  if (val.kind === 'simple') {
    return val.value
  }
  if (val.kind === 'bulk') {
    return new TextDecoder('utf-8').decode(val.bytes)
  }
  throw new Error(`Expected simple or bulk reply, got ${val.kind}`)
}

describe('RingQueue', () => {
  it('handles wraparound, removeOne, and shrinks after > 4096 items', () => {
    const q = new RingQueue<number>()
    assert.equal(q.length, 0)
    assert.equal(q.peek(), undefined)
    assert.equal(q.shift(), undefined)

    // Exercise wraparound inside initial capacity 16
    for (let i = 0; i < 10; i += 1) {
      q.push(i)
    }
    for (let i = 0; i < 6; i += 1) {
      assert.equal(q.shift(), i)
    }
    for (let i = 10; i < 22; i += 1) {
      q.push(i)
    }
    assert.equal(q.length, 16)
    assert.equal(q.peek(), 6)

    // Remove middle element while wrapped
    const removed = q.removeOne((x) => x === 15)
    assert.equal(removed, 15)
    assert.equal(q.length, 15)

    // Remove head element
    assert.equal(q.removeOne((x) => x === 6), 6)
    assert.equal(q.length, 14)

    // Remove non-existent element
    assert.equal(q.removeOne((x) => x === 999), undefined)

    const remaining = q.drainAll()
    assert.deepEqual(
      remaining,
      [7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20, 21],
    )
    assert.equal(q.length, 0)

    // Grow past 4096 and verify shrink back to 16 when drained
    for (let i = 0; i < 5000; i += 1) {
      q.push(i)
    }
    assert.equal(q.length, 5000)
    assert.equal(q.capacity >= 8192, true)

    for (let i = 0; i < 5000; i += 1) {
      assert.equal(q.shift(), i)
    }
    assert.equal(q.length, 0)
    assert.equal(q.capacity, 16)
  })
})

describe('RedisConnection', () => {
  it('performs RESP3 HELLO 3 handshake with AUTH, SETNAME, SELECT, and READONLY', async () => {
    const received: (readonly string[])[] = []
    const server = await startMockServer((cmd, socket) => {
      received.push(cmd.args)
      const name = cmd.args[0]?.toUpperCase()
      if (name === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
      } else {
        socket.write(respSimple('OK'))
      }
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      username: 'alice',
      password: 'secret',
      clientName: 'my-app',
      db: 3,
      readOnly: true,
      reconnect: false,
    })

    try {
      await conn.connect()
      assert.equal(conn.status, 'ready')
      assert.equal(conn.negotiatedProtocol, 3)
      assert.deepEqual(received, [
        ['HELLO', '3', 'AUTH', 'alice', 'secret', 'SETNAME', 'my-app'],
        ['SELECT', '3'],
        ['READONLY'],
      ])
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('falls back to RESP2 on unknown HELLO with 1-arg AUTH for default user and 2-arg AUTH for ACL user', async () => {
    // 1-arg AUTH (default / no username)
    const cmds1: (readonly string[])[] = []
    const server1 = await startMockServer((cmd, socket) => {
      cmds1.push(cmd.args)
      if (cmd.args[0]?.toUpperCase() === 'HELLO') {
        socket.write(respError("ERR unknown command 'HELLO'"))
      } else {
        socket.write(respSimple('OK'))
      }
    })

    const conn1 = new RedisConnection({
      host: '127.0.0.1',
      port: server1.port,
      password: 'pw1',
      clientName: 'c1',
      reconnect: false,
    })

    try {
      await conn1.connect()
      assert.equal(conn1.negotiatedProtocol, 2)
      assert.deepEqual(cmds1, [
        ['HELLO', '3', 'AUTH', 'default', 'pw1', 'SETNAME', 'c1'],
        ['AUTH', 'pw1'],
        ['CLIENT', 'SETNAME', 'c1'],
      ])
    } finally {
      await conn1.close()
      await server1.close()
    }

    // 2-arg AUTH (named ACL user)
    const cmds2: (readonly string[])[] = []
    const server2 = await startMockServer((cmd, socket) => {
      cmds2.push(cmd.args)
      if (cmd.args[0]?.toUpperCase() === 'HELLO') {
        socket.write(respError("ERR unknown command 'HELLO'"))
      } else {
        socket.write(respSimple('OK'))
      }
    })

    const conn2 = new RedisConnection({
      host: '127.0.0.1',
      port: server2.port,
      username: 'bob',
      password: 'pw2',
      reconnect: false,
    })

    try {
      await conn2.connect()
      assert.equal(conn2.negotiatedProtocol, 2)
      assert.deepEqual(cmds2, [
        ['HELLO', '3', 'AUTH', 'bob', 'pw2'],
        ['AUTH', 'bob', 'pw2'],
      ])
    } finally {
      await conn2.close()
      await server2.close()
    }
  })

  it('auto-pipelines concurrent sendRaw calls in one microtask and dispatches replies in FIFO order', async () => {
    let rawChunkCountAfterHandshake = 0
    let handshakeDone = false
    const server = await startMockServer(
      (cmd, socket) => {
        const op = cmd.args[0]?.toUpperCase()
        if (op === 'HELLO') {
          socket.write('%1\r\n+proto\r\n:3\r\n')
          handshakeDone = true
          return
        }
        if (op === 'ECHO') {
          socket.write(respBulk(cmd.args[1] ?? ''))
          return
        }
        socket.write(respSimple('OK'))
      },
      () => {
        if (handshakeDone) {
          rawChunkCountAfterHandshake += 1
        }
      },
    )

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      autoPipelining: true,
      reconnect: false,
    })

    try {
      await conn.connect()
      const replies = await Promise.all([
        conn.sendRaw(['ECHO', 'one']),
        conn.sendRaw(['ECHO', 'two']),
        conn.sendRaw(['ECHO', 'three']),
        conn.sendRaw(['ECHO', 'four']),
      ])
      assert.deepEqual(
        replies.map((r) => readSimpleOrBulk(r.value)),
        ['one', 'two', 'three', 'four'],
      )
      assert.equal(rawChunkCountAfterHandshake, 1)
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('keeps sendBatch atomic when interleaved with concurrent sendRaw calls', async () => {
    const order: string[] = []
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      const label = cmd.args.join(' ')
      order.push(label)
      socket.write(respSimple(label))
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      autoPipelining: true,
      reconnect: false,
    })

    try {
      await conn.connect()
      const p1 = conn.sendRaw(['BEFORE'])
      const batch = conn.sendBatch([
        ['MULTI'],
        ['INCR', 'k'],
        ['EXEC'],
      ])
      const p2 = conn.sendRaw(['AFTER'])

      const [r1, batchReplies, r2] = await Promise.all([p1, batch, p2])
      assert.equal(readSimpleOrBulk(r1.value), 'BEFORE')
      assert.deepEqual(
        batchReplies.map((r) => readSimpleOrBulk(r.value)),
        ['MULTI', 'INCR k', 'EXEC'],
      )
      assert.equal(readSimpleOrBulk(r2.value), 'AFTER')

      // Verify MULTI, INCR k, EXEC arrived contiguously with zero interleaving
      const multiIdx = order.indexOf('MULTI')
      assert.equal(multiIdx >= 0, true)
      assert.equal(order[multiIdx + 1], 'INCR k')
      assert.equal(order[multiIdx + 2], 'EXEC')
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('enforces close() race guard: rejects new commands with ERR_CLIENT_CLOSED while draining in-flight', async () => {
    let releaseSlow: (() => void) | undefined
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SLOW') {
        releaseSlow = (): void => {
          socket.write(respSimple('SLOW_DONE'))
        }
        return
      }
      socket.write(respSimple('OK'))
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      autoPipelining: false,
      drainTimeoutMs: 2_000,
      reconnect: false,
    })

    try {
      await conn.connect()
      const inFlightPromise = conn.sendRaw(['SLOW'])

      // Wait briefly so SLOW reaches server and is in-flight
      await new Promise<void>((r) => setTimeout(r, 25))
      assert.notEqual(releaseSlow, undefined)

      const closePromise = conn.close()

      // Command issued while close() is draining must fail immediately with 1005
      await assert.rejects(
        () => conn.sendRaw(['PING']),
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_CLIENT_CLOSED,
      )

      // Release in-flight command; it should complete cleanly and close() should resolve
      if (releaseSlow !== undefined) {
        releaseSlow()
      }
      const slowReply = await inFlightPromise
      assert.equal(readSimpleOrBulk(slowReply.value), 'SLOW_DONE')
      await closePromise
      assert.equal(conn.status, 'closed')
    } finally {
      await server.close()
    }
  })

  it('handles AbortSignal for unsent, in-flight normal, and in-flight blocking/multi commands', async () => {
    const receivedCmds: string[] = []
    let releaseHold: (() => void) | undefined
    const deferredAfterHold: (() => void)[] = []

    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      receivedCmds.push(cmd.args.join(' '))
      if (op === 'HOLD') {
        releaseHold = (): void => {
          releaseHold = undefined
          socket.write(respSimple('HELD_REPLY'))
          while (deferredAfterHold.length > 0) {
            const fn = deferredAfterHold.shift()
            if (fn !== undefined) {
              fn()
            }
          }
        }
        return
      }
      if (op === 'BLOCK') {
        // Never replies until disconnect
        return
      }
      const replyLine = respSimple(cmd.args.join(' '))
      if (releaseHold !== undefined) {
        deferredAfterHold.push(() => {
          socket.write(replyLine)
        })
        return
      }
      socket.write(replyLine)
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      autoPipelining: true,
      reconnect: false,
    })

    try {
      await conn.connect()

      // 1. Abort unsent command before microtask flush
      const acUnsent = new AbortController()
      const unsentPromise = conn.sendRaw(['UNSENT_CMD'], {
        signal: acUnsent.signal,
      })
      acUnsent.abort()
      await assert.rejects(
        () => unsentPromise,
        (err: unknown) => err instanceof Error && err.name === 'AbortError',
      )

      // 2. Abort in-flight normal command; framing must remain synchronized
      const acInFlight = new AbortController()
      const holdPromise = conn.sendRaw(['HOLD'], { signal: acInFlight.signal })
      await new Promise<void>((r) => setTimeout(r, 25))
      acInFlight.abort()
      await assert.rejects(
        () => holdPromise,
        (err: unknown) => err instanceof Error && err.name === 'AbortError',
      )

      // Enqueue a follow-up command, then release HOLD's delayed reply
      const afterPromise = conn.sendRaw(['AFTER_ABORT'])
      await new Promise<void>((r) => setTimeout(r, 20))
      if (releaseHold !== undefined) {
        releaseHold()
      }
      const afterReply = await afterPromise
      assert.equal(readSimpleOrBulk(afterReply.value), 'AFTER_ABORT')
      assert.equal(receivedCmds.includes('UNSENT_CMD'), false)

      // 3. Abort in-flight blocking command -> disconnects socket
      const acBlock = new AbortController()
      const blockPromise = conn.sendRaw(['BLOCK'], {
        signal: acBlock.signal,
        isBlocking: true,
      })
      await new Promise<void>((r) => setTimeout(r, 25))
      acBlock.abort()
      await assert.rejects(
        () => blockPromise,
        (err: unknown) => err instanceof Error && err.name === 'AbortError',
      )
      assert.equal(conn.status, 'closed')
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('rejects with RedisTimeoutError (3002) on command timeout and RedisProtocolError on framing corruption', async () => {
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'HANG') {
        // Intentionally never respond so timeout triggers
        return
      }
      if (op === 'CORRUPT') {
        // Send invalid RESP prefix byte '?'
        socket.write('?garbage\r\n')
        return
      }
      socket.write(respSimple('OK'))
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      reconnect: false,
    })

    try {
      await conn.connect()

      // Command timeout -> 3002
      await assert.rejects(
        () => conn.sendRaw(['HANG'], { timeoutMs: 40 }),
        (err: unknown) =>
          err instanceof RedisTimeoutError &&
          err.code === ERR_COMMAND_TIMEOUT &&
          err.command === 'HANG' &&
          err.timeoutMs === 40,
      )

      // Framing protocol error -> closes socket & rejects with RedisProtocolError
      await assert.rejects(
        () => conn.sendRaw(['CORRUPT']),
        (err: unknown) =>
          err instanceof RedisProtocolError &&
          err.code === ERR_INVALID_PREFIX,
      )
      assert.equal(conn.status, 'closed')
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('reconnects after unexpected drop, fails in-flight with 1002, flushes offline queue, and re-runs onBeforeReady', async () => {
    let beforeReadyCount = 0
    let dropNextInFlight = true

    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'BEFORE_READY_PING') {
        socket.write(respSimple('READY_OK'))
        return
      }
      if (op === 'DROP_ME' && dropNextInFlight) {
        dropNextInFlight = false
        socket.destroy()
        return
      }
      socket.write(respSimple(cmd.args.join(' ')))
    })

    const conn = new RedisConnection(
      {
        host: '127.0.0.1',
        port: server.port,
        reconnect: true,
        reconnectBaseDelayMs: 20,
        reconnectMaxDelayMs: 50,
        offlineQueue: true,
      },
      {
        onBeforeReady: async (c) => {
          beforeReadyCount += 1
          const r = await c.sendRaw(['BEFORE_READY_PING'])
          assert.equal(readSimpleOrBulk(r.value), 'READY_OK')
        },
      },
    )

    try {
      await conn.connect()
      assert.equal(beforeReadyCount, 1)

      // In-flight command fails with 1002 when server drops socket
      await assert.rejects(
        () => conn.sendRaw(['DROP_ME']),
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_CONNECTION_CLOSED,
      )

      // Enqueue offline command while reconnecting -> flushes after reconnect & re-handshake
      const offlineReply = await conn.sendRaw(['AFTER_RECONNECT'])
      assert.equal(readSimpleOrBulk(offlineReply.value), 'AFTER_RECONNECT')
      assert.equal(beforeReadyCount, 2)
      assert.equal(conn.status, 'ready')
    } finally {
      await conn.close()
      await server.close()
    }
  })

  it('aborts connect(signal) immediately during stalled HELLO 3 handshake and resets to idle', async () => {
    let helloReceived = false
    const server = await startMockServer((cmd) => {
      if (cmd.args[0]?.toUpperCase() === 'HELLO') {
        helloReceived = true
        // Intentionally stall without replying to HELLO 3
      }
    })

    const conn = new RedisConnection({
      host: '127.0.0.1',
      port: server.port,
      connectTimeoutMs: 5_000,
      reconnect: false,
    })

    const ac = new AbortController()
    try {
      const startedAt = Date.now()
      const connectPromise = conn.connect(ac.signal)

      for (let i = 0; i < 100; i += 1) {
        if (helloReceived) {
          break
        }
        await new Promise<void>((r) => setTimeout(r, 5))
      }
      assert.equal(helloReceived, true)
      assert.equal(conn.status, 'handshaking')

      ac.abort()
      await assert.rejects(
        () => connectPromise,
        (err: unknown) =>
          err instanceof RedisConnectionError &&
          err.code === ERR_CONNECTION_CLOSED,
      )
      const elapsedMs = Date.now() - startedAt
      assert.equal(elapsedMs < 2_000, true)
      assert.equal(conn.status, 'idle')
    } finally {
      await conn.close()
      await server.close()
    }
  })
})
