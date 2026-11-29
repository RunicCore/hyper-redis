import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import {
  ERR_CLIENT_CLOSED,
  ERR_POOL_ACQUIRE_TIMEOUT,
  RedisConnectionError,
  RedisTimeoutError,
} from '../../src/errors.ts'
import {
  DedicatedRedisClient,
  RedisPool,
  createPool,
} from '../../src/pool/index.ts'
import { RespDecoder, type RespValue } from '../../src/resp/index.ts'

interface MockServer {
  readonly port: number
  readonly getConnectionCount: () => number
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
        getConnectionCount: () => connCounter,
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

function respArray(items: readonly string[]): string {
  return `*${items.length}\r\n${items.join('')}`
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('DedicatedRedisClient', () => {
  it('raises blocking timeout to blockMs + blockingTimeoutGraceMs and disables timeout for blockMs === 0', async () => {
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'BLPOP') {
        // Reply after 80ms — longer than client's 30ms commandTimeoutMs, but within 0.05s + 150ms grace
        setTimeout(() => {
          if (!socket.destroyed) {
            socket.write(respArray([respBulk('jobs'), respBulk('task-1')]))
          }
        }, 80)
        return
      }
      if (op === 'XREAD') {
        // Reply after 80ms with unbounded blockMs: 0 (must not hit 30ms commandTimeoutMs)
        setTimeout(() => {
          if (!socket.destroyed) {
            socket.write(
              respArray([
                respArray([
                  respBulk('events'),
                  respArray([
                    respArray([
                      respBulk('1-0'),
                      respArray([respBulk('k'), respBulk('v')]),
                    ]),
                  ]),
                ]),
              ]),
            )
          }
        }, 80)
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = new DedicatedRedisClient(
      {
        host: '127.0.0.1',
        port: server.port,
        commandTimeoutMs: 30,
        reconnect: false,
      },
      { blockingTimeoutGraceMs: 150 },
    )

    try {
      await client.connect()

      // bLPop with timeoutSeconds = 0.05 (50ms) + 150ms grace = 200ms > 80ms delay
      const popped = await client.bLPop(['jobs'], 0.05)
      assert.deepEqual(popped, { key: 'jobs', value: 'task-1' })
      assert.equal(client.isTainted, false)

      // xReadBlock with blockMs = 0 disables client-side command timeout
      const read = await client.xReadBlock(
        [{ key: 'events', id: '0-0' }],
        { blockMs: 0 },
      )
      assert.equal(read.length, 1)
      assert.equal(read[0]?.stream, 'events')
      assert.equal(read[0]?.entries[0]?.id, '1-0')
      assert.equal(read[0]?.entries[0]?.fields.get('k'), 'v')
      assert.equal(client.isTainted, false)
    } finally {
      await client.close()
      await server.close()
    }
  })

  it('watch() sends UNWATCH on early return and destroys/taints socket when fn throws so pool discards it', async () => {
    const cmdsByConn = new Map<number, string[]>()

    const server = await startMockServer((cmd, socket, connIdx) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      const list = cmdsByConn.get(connIdx) ?? []
      list.push(cmd.args.join(' '))
      cmdsByConn.set(connIdx, list)
      if (op === 'GET') {
        socket.write(respBulk('42'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const pool = createPool({
      host: '127.0.0.1',
      port: server.port,
      max: 2,
      reconnect: false,
    })

    try {
      // 1. Return without calling exec() -> sends UNWATCH, socket stays healthy & recycled
      const val = await pool.watch(['acct:1'], async (c) => {
        const cur = await c.get('acct:1')
        return cur
      })
      assert.equal(val, '42')
      assert.deepEqual(cmdsByConn.get(1), [
        'WATCH acct:1',
        'GET acct:1',
        'UNWATCH',
      ])
      assert.equal(pool.idleCount, 1)
      assert.equal(server.getConnectionCount(), 1)

      // 2. Throw inside watch() -> taints and disconnects socket, pool discards it
      let observedClient: DedicatedRedisClient | undefined
      await assert.rejects(
        () =>
          pool.watch(['acct:1'], async (c) => {
            observedClient = c
            throw new Error('boom inside watch')
          }),
        /boom inside watch/,
      )
      assert.equal(observedClient?.isTainted, true)
      assert.equal(observedClient?.status, 'closed')
      assert.equal(pool.idleCount, 0)
      assert.equal(pool.size, 0)

      // Next acquire opens a brand-new connection (connIdx 2)
      await pool.use(async (c) => {
        assert.equal(await c.get('acct:1'), '42')
      })
      assert.equal(server.getConnectionCount(), 2)
    } finally {
      await pool.close()
      await server.close()
    }
  })
})

describe('RedisPool', () => {
  it('enforces max cap, hands off to waiters, times out with 3003, reaps idle above min, and rejects waiters on close (1005)', async () => {
    const server = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      socket.write(respSimple('OK'))
    })

    const pool = new RedisPool({
      host: '127.0.0.1',
      port: server.port,
      min: 1,
      max: 2,
      idleTimeoutMs: 60,
      acquireTimeoutMs: 50,
      reconnect: false,
    })

    try {
      // Acquire up to max (2)
      const c1 = await pool.acquire()
      const c2 = await pool.acquire()
      assert.equal(pool.activeCount, 2)
      assert.equal(pool.idleCount, 0)
      assert.equal(pool.size, 2)

      // 3rd acquire times out with ERR_POOL_ACQUIRE_TIMEOUT (3003)
      await assert.rejects(
        () => pool.acquire({ timeoutMs: 35 }),
        (err: unknown) =>
          err instanceof RedisTimeoutError &&
          err.code === ERR_POOL_ACQUIRE_TIMEOUT,
      )

      // 4th acquire waits and receives c1 upon release
      const waiterPromise = pool.acquire({ timeoutMs: 500 })
      assert.equal(pool.waitingCount, 1)
      pool.release(c1)
      const handedOff = await waiterPromise
      assert.equal(handedOff, c1)
      assert.equal(pool.waitingCount, 0)

      // Release both -> 2 idle connections; reaper should shrink down to min (1) after idleTimeoutMs
      pool.release(handedOff)
      pool.release(c2)
      assert.equal(pool.idleCount, 2)

      await waitMs(120)
      assert.equal(pool.idleCount, 1)
      assert.equal(pool.size, 1)

      // use<T> auto-releases
      const res = await pool.use(async (c) => {
        await c.ping()
        return 'ok'
      })
      assert.equal(res, 'ok')
      assert.equal(pool.activeCount, 0)
      assert.equal(pool.idleCount, 1)

      // close() rejects pending acquire waiters with ERR_CLIENT_CLOSED (1005)
      const held1 = await pool.acquire()
      const held2 = await pool.acquire()
      const pendingWaiter = pool.acquire({ timeoutMs: 5_000 })
      assert.equal(pool.waitingCount, 1)

      const closing = pool.close()
      await assert.rejects(
        () => pendingWaiter,
        (err: unknown) =>
          err instanceof RedisConnectionError && err.code === ERR_CLIENT_CLOSED,
      )
      pool.release(held1)
      pool.release(held2)
      await closing
      assert.equal(pool.size, 0)
    } finally {
      await pool.close()
      await server.close()
    }
  })
})
