import assert from 'node:assert/strict'
import { createServer, type Server, type Socket } from 'node:net'
import { describe, it } from 'node:test'

import {
  ERR_NO_HEALTHY_NODE,
  ERR_SENTINEL_NO_MASTER,
  RedisClusterError,
  RespDecoder,
  createSentinelClient,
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

function respReplicaInfo(
  ip: string,
  port: number,
  flags: string,
  linkStatus: string,
): string {
  return respArray([
    respBulk('ip'),
    respBulk(ip),
    respBulk('port'),
    respBulk(String(port)),
    respBulk('flags'),
    respBulk(flags),
    respBulk('master-link-status'),
    respBulk(linkStatus),
  ])
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('RedisSentinelClient', () => {
  it('skips stale Sentinel returning a demoted replica via ROLE verification and throws 5005 when all Sentinels return replicas', async () => {
    const demotedReplica = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respReplicaRole('127.0.0.1', 9999))
        return
      }
      socket.write(respSimple('OK'))
    })

    const trueMaster = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      if (op === 'GET') {
        socket.write(respBulk('from-true-master'))
        return
      }
      socket.write(respSimple('OK'))
    })

    // Sentinel 1 is partitioned and points to demotedReplica
    const sentinel1 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(demotedReplica.port))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    // Sentinel 2 has the real master
    const sentinel2 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(trueMaster.port))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = createSentinelClient({
      sentinels: [
        { host: '127.0.0.1', port: sentinel1.port },
        { host: '127.0.0.1', port: sentinel2.port },
      ],
      masterName: 'mymaster',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    const allStaleClient = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinel1.port }],
      masterName: 'mymaster',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    try {
      await client.connect()
      assert.deepEqual(client.getMasterAddress(), {
        host: '127.0.0.1',
        port: trueMaster.port,
      })
      assert.equal(await client.get('k'), 'from-true-master')

      await assert.rejects(
        () => allStaleClient.connect(),
        (err: unknown) =>
          err instanceof RedisClusterError &&
          err.code === ERR_SENTINEL_NO_MASTER,
      )
    } finally {
      await client.close()
      await allStaleClient.close()
      await sentinel1.close()
      await sentinel2.close()
      await demotedReplica.close()
      await trueMaster.close()
    }
  })

  it('filters unhealthy replicas and falls back to master under prefer-replica when none are healthy', async () => {
    let masterGets = 0
    let healthyReplicaGets = 0
    let replicaReadOnlySent = false

    const master = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      if (op === 'GET') {
        masterGets += 1
        socket.write(respBulk('master-val'))
        return
      }
      socket.write(respSimple('OK'))
    })

    const healthyReplica = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'READONLY') {
        replicaReadOnlySent = true
        socket.write(respSimple('OK'))
        return
      }
      if (op === 'GET') {
        healthyReplicaGets += 1
        socket.write(respBulk('replica-val'))
        return
      }
      socket.write(respSimple('OK'))
    })

    let includeHealthy = true
    const sentinel = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(master.port))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        const list: string[] = [
          // Excluded: s_down
          respReplicaInfo('127.0.0.1', 19001, 'slave,s_down', 'ok'),
          // Excluded: o_down
          respReplicaInfo('127.0.0.1', 19002, 'slave,o_down', 'ok'),
          // Excluded: disconnected
          respReplicaInfo('127.0.0.1', 19003, 'slave,disconnected', 'ok'),
          // Excluded: master-link-status !== ok
          respReplicaInfo('127.0.0.1', 19004, 'slave', 'err'),
        ]
        if (includeHealthy) {
          list.push(
            respReplicaInfo('127.0.0.1', healthyReplica.port, 'slave', 'ok'),
          )
        }
        socket.write(respArray(list))
        return
      }
      socket.write(respSimple('OK'))
    })

    const preferReplicaClient = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinel.port }],
      masterName: 'mymaster',
      readPreference: 'prefer-replica',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    const strictReplicaClient = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinel.port }],
      masterName: 'mymaster',
      readPreference: 'replica',
      watchEvents: false,
      pollIntervalMs: 0,
    })

    try {
      await preferReplicaClient.connect()
      // Non-cluster Sentinel replicas do NOT accept Cluster-only READONLY
      assert.equal(replicaReadOnlySent, false)
      assert.deepEqual(preferReplicaClient.getReplicaAddresses(), [
        { host: '127.0.0.1', port: healthyReplica.port },
      ])

      const r1 = await preferReplicaClient.get('a')
      assert.equal(r1, 'replica-val')
      assert.equal(healthyReplicaGets, 1)
      assert.equal(masterGets, 0)

      // Now remove the healthy replica and refresh -> prefer-replica falls back to master
      includeHealthy = false
      await preferReplicaClient.refreshTopology()
      assert.deepEqual(preferReplicaClient.getReplicaAddresses(), [])
      const r2 = await preferReplicaClient.get('a')
      assert.equal(r2, 'master-val')
      assert.equal(masterGets, 1)

      // Strict 'replica' preference throws ERR_NO_HEALTHY_NODE (5001)
      await strictReplicaClient.connect()
      await assert.rejects(
        () => strictReplicaClient.get('a'),
        (err: unknown) =>
          err instanceof RedisClusterError && err.code === ERR_NO_HEALTHY_NODE,
      )
    } finally {
      await preferReplicaClient.close()
      await strictReplicaClient.close()
      await sentinel.close()
      await healthyReplica.close()
      await master.close()
    }
  })

  it('triggers master rediscovery and retries cleanly on live -READONLY (4004)', async () => {
    let oldMasterDemoted = false
    let newMasterSets = 0

    const oldMaster = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(
          oldMasterDemoted
            ? respReplicaRole('127.0.0.1', 6380)
            : respMasterRole(),
        )
        return
      }
      if (op === 'SET') {
        if (oldMasterDemoted) {
          socket.write(
            respError("READONLY You can't write against a read only replica."),
          )
        } else {
          socket.write(respSimple('OK'))
        }
        return
      }
      socket.write(respSimple('OK'))
    })

    const newMaster = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      if (op === 'SET') {
        newMasterSets += 1
        socket.write(respSimple('OK'))
        return
      }
      socket.write(respSimple('OK'))
    })

    let activeMasterPort = oldMaster.port
    const sentinel = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(activeMasterPort))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinel.port }],
      masterName: 'mymaster',
      watchEvents: false,
      pollIntervalMs: 0,
      failoverRetryAttempts: 3,
      failoverRetryDelayMs: 10,
    })

    try {
      await client.connect()
      assert.equal(client.getMasterAddress()?.port, oldMaster.port)

      // Demote old master and flip Sentinel pointer
      oldMasterDemoted = true
      activeMasterPort = newMaster.port

      const ok = await client.set('k', 'v')
      assert.equal(ok, true)
      assert.equal(newMasterSets, 1)
      assert.equal(client.getMasterAddress()?.port, newMaster.port)
    } finally {
      await client.close()
      await sentinel.close()
      await oldMaster.close()
      await newMaster.close()
    }
  })

  it('filters +switch-master strictly by masterName and applies natMap translation', async () => {
    let watcherSocket: Socket | undefined
    let queryCount = 0

    const masterA = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      socket.write(respSimple('OK'))
    })

    const masterB = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      socket.write(respSimple('OK'))
    })

    // Sentinel advertises internal Docker IPs mapped via natMap
    let advertisedIp = '10.0.0.10'
    let advertisedPort = 6379

    const sentinel = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE') {
        watcherSocket = socket
        const ch = cmd.args[1] ?? ''
        socket.write(respPush([respBulk('subscribe'), respBulk(ch), respInt(1)]))
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        queryCount += 1
        socket.write(
          respArray([respBulk(advertisedIp), respBulk(String(advertisedPort))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    const client = createSentinelClient({
      sentinels: [{ host: '127.0.0.1', port: sentinel.port }],
      masterName: 'prod-main',
      watchEvents: true,
      pollIntervalMs: 0,
      natMap: {
        '10.0.0.10:6379': { host: '127.0.0.1', port: masterA.port },
        '10.0.0.11:6379': { host: '127.0.0.1', port: masterB.port },
      },
    })

    try {
      await client.connect()
      assert.deepEqual(client.getMasterAddress(), {
        host: '127.0.0.1',
        port: masterA.port,
      })
      assert.equal(queryCount, 1)
      assert.notEqual(watcherSocket, undefined)

      // +switch-master for a DIFFERENT masterName must be ignored
      if (watcherSocket !== undefined) {
        watcherSocket.write(
          respPush([
            respBulk('message'),
            respBulk('+switch-master'),
            respBulk('other-master 10.0.0.10 6379 10.0.0.11 6379'),
          ]),
        )
      }
      await waitMs(30)
      assert.equal(queryCount, 1)
      assert.equal(client.getMasterAddress()?.port, masterA.port)

      // +switch-master for OUR masterName triggers refresh and switches to masterB via natMap
      advertisedIp = '10.0.0.11'
      advertisedPort = 6379
      if (watcherSocket !== undefined) {
        watcherSocket.write(
          respPush([
            respBulk('message'),
            respBulk('+switch-master'),
            respBulk('prod-main 10.0.0.10 6379 10.0.0.11 6379'),
          ]),
        )
      }

      for (let i = 0; i < 40; i += 1) {
        if (client.getMasterAddress()?.port === masterB.port) {
          break
        }
        await waitMs(15)
      }
      assert.equal(client.getMasterAddress()?.port, masterB.port)
      assert.equal(queryCount, 2)
    } finally {
      await client.close()
      await sentinel.close()
      await masterA.close()
      await masterB.close()
    }
  })

  it('re-arms polling and re-establishes event watcher on healthy Sentinel 2 when watched Sentinel 1 drops', async () => {
    const watcherState: {
      s1: Socket | undefined
      s2: Socket | undefined
      s2SubCount: number
    } = { s1: undefined, s2: undefined, s2SubCount: 0 }

    const masterA = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      socket.write(respSimple('OK'))
    })

    const masterB = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'ROLE') {
        socket.write(respMasterRole())
        return
      }
      socket.write(respSimple('OK'))
    })

    let activeMasterPort = masterA.port

    const sentinel1 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE') {
        watcherState.s1 = socket
        const ch = cmd.args[1] ?? ''
        socket.write(respPush([respBulk('subscribe'), respBulk(ch), respInt(1)]))
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(activeMasterPort))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    const sentinel2 = await startMockServer((cmd, socket) => {
      const op = cmd.args[0]?.toUpperCase()
      if (op === 'HELLO') {
        socket.write('%1\r\n+proto\r\n:3\r\n')
        return
      }
      if (op === 'SUBSCRIBE') {
        watcherState.s2 = socket
        watcherState.s2SubCount += 1
        const ch = cmd.args[1] ?? ''
        socket.write(respPush([respBulk('subscribe'), respBulk(ch), respInt(1)]))
        return
      }
      if (
        op === 'SENTINEL' &&
        cmd.args[1]?.toLowerCase() === 'get-master-addr-by-name'
      ) {
        socket.write(
          respArray([respBulk('127.0.0.1'), respBulk(String(activeMasterPort))]),
        )
        return
      }
      if (op === 'SENTINEL' && cmd.args[1]?.toLowerCase() === 'replicas') {
        socket.write(respArray([]))
        return
      }
      socket.write(respSimple('OK'))
    })

    // Initial discoverMaster() queries index 0 (sentinel2) and advances sentinelIdx to 1,
    // so startWatcher() establishes the initial event watcher on sentinel1.
    const client = createSentinelClient({
      sentinels: [
        { host: '127.0.0.1', port: sentinel2.port },
        { host: '127.0.0.1', port: sentinel1.port },
      ],
      masterName: 'mymaster',
      watchEvents: true,
      pollIntervalMs: 30,
    })

    let sentinel1Closed = false
    try {
      await client.connect()
      assert.equal(client.getMasterAddress()?.port, masterA.port)
      assert.equal(watcherState.s1 !== undefined, true)
      assert.equal(watcherState.s2 === undefined, true)

      // Drop watched Sentinel 1's TCP socket and stop accepting new connections on it
      sentinel1Closed = true
      await sentinel1.close()

      // Wait for polling to re-arm and re-establish the event watcher on healthy Sentinel 2
      for (let i = 0; i < 80; i += 1) {
        if (watcherState.s2 !== undefined && watcherState.s2SubCount >= 4) {
          break
        }
        await waitMs(15)
      }
      const s2Socket = watcherState.s2
      assert.notEqual(s2Socket, undefined)
      assert.equal(watcherState.s2SubCount >= 4, true)
      await waitMs(20)

      // Publish +switch-master on Sentinel 2 and verify client reacts and switches to masterB
      activeMasterPort = masterB.port
      if (s2Socket !== undefined) {
        s2Socket.write(
          respPush([
            respBulk('message'),
            respBulk('+switch-master'),
            respBulk(
              `mymaster 127.0.0.1 ${masterA.port} 127.0.0.1 ${masterB.port}`,
            ),
          ]),
        )
      }

      for (let i = 0; i < 60; i += 1) {
        if (client.getMasterAddress()?.port === masterB.port) {
          break
        }
        await waitMs(15)
      }
      assert.equal(client.getMasterAddress()?.port, masterB.port)
    } finally {
      await client.close()
      if (!sentinel1Closed) {
        await sentinel1.close()
      }
      await sentinel2.close()
      await masterA.close()
      await masterB.close()
    }
  })
})
