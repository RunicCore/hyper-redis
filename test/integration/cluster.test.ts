import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import { RedisCluster } from '../../src/cluster/index.ts'
import { ERR_CROSSSLOT_LOCAL, RedisClusterError } from '../../src/errors.ts'
import type { HostPort, NatMap } from '../../src/nat.ts'
import type { PubSubMessage } from '../../src/pubsub/index.ts'

const CLUSTER_ROOTS_RAW = process.env['REDIS_CLUSTER_ROOTS']
const NAT_MAP_RAW = process.env['REDIS_CLUSTER_NAT_MAP']

const SKIP_REASON =
  CLUSTER_ROOTS_RAW === undefined
    ? 'REDIS_CLUSTER_ROOTS not set (run via test/docker/run-cluster.sh)'
    : false

function parseRootNodes(): readonly HostPort[] {
  const raw = CLUSTER_ROOTS_RAW ?? ''
  const parts = raw.split(',')
  const roots: HostPort[] = []
  for (let i = 0; i < parts.length; i += 1) {
    const item = parts[i]?.trim()
    if (item === undefined || item.length === 0) {
      continue
    }
    const colon = item.lastIndexOf(':')
    if (colon <= 0) {
      continue
    }
    const host = item.slice(0, colon)
    const port = Number(item.slice(colon + 1))
    if (Number.isInteger(port) && port >= 1 && port <= 65535) {
      roots.push({ host, port })
    }
  }
  return roots
}

function parseNatMapJson(raw: string | undefined): NatMap | undefined {
  if (raw === undefined || raw.trim().length === 0) {
    return undefined
  }
  const parsed: unknown = JSON.parse(raw)
  if (typeof parsed !== 'object' || parsed === null) {
    return undefined
  }
  const map = new Map<string, HostPort>()
  const entries = Object.entries(parsed)
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i]
    if (entry === undefined) {
      continue
    }
    const key = entry[0]
    const val: unknown = entry[1]
    if (typeof val === 'object' && val !== null) {
      const hostVal = Reflect.get(val, 'host')
      const portVal = Reflect.get(val, 'port')
      if (typeof hostVal === 'string' && typeof portVal === 'number') {
        map.set(key, { host: hostVal, port: portVal })
      }
    }
  }
  return map
}

function waitMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

describe('Live Docker 6-Node Redis Cluster Integration', { skip: SKIP_REASON }, () => {
  it('discovers 3 masters + 3 replicas via CLUSTER SHARDS, routes reads/writes, pipelines, multi, scaleReads, onNode, and sharded Pub/Sub', async () => {
    const rootNodes = parseRootNodes()
    const natMap = parseNatMapJson(NAT_MAP_RAW)
    assert.equal(rootNodes.length >= 1, true)

    const cluster = new RedisCluster({
      rootNodes,
      ...(natMap !== undefined ? { natMap } : {}),
      scaleReads: 'master',
      protocol: 3,
    })

    const runId = Date.now()
    // 12 diverse keys guaranteed to hit all 3 shards
    const keys: string[] = []
    for (let i = 0; i < 12; i += 1) {
      keys.push(`it:cluster:${runId}:k${i}`)
    }

    try {
      await cluster.connect()

      // 1. CLUSTER SHARDS discovery: 3 masters + 3 replicas
      const masters = cluster.nodes('master')
      const replicas = cluster.nodes('replica')
      assert.equal(masters.length, 3, `Expected 3 masters, got ${masters.length}`)
      assert.equal(replicas.length, 3, `Expected 3 replicas, got ${replicas.length}`)
      assert.equal(cluster.nodes('all').length, 6)

      // 2. Direct node access via nodes('master') + onNode()
      for (let i = 0; i < masters.length; i += 1) {
        const m = masters[i]
        if (m !== undefined) {
          const nodeClient = cluster.onNode(m.id)
          assert.equal(await nodeClient.ping(), 'PONG')
          assert.equal((await nodeClient.role()).kind, 'master')
        }
      }

      // 3. Reads & writes across all 3 shards
      for (let i = 0; i < keys.length; i += 1) {
        const k = keys[i]
        if (k !== undefined) {
          assert.equal(await cluster.set(k, `val-${i}`), true)
        }
      }
      for (let i = 0; i < keys.length; i += 1) {
        const k = keys[i]
        if (k !== undefined) {
          assert.equal(await cluster.get(k), `val-${i}`)
        }
      }

      // 4. cluster.pipeline() across all 3 shards with exact caller-order reassembly
      const pipe = cluster.pipeline()
      for (let i = 0; i < keys.length; i += 1) {
        const k = keys[i]
        if (k !== undefined) {
          pipe.get(k)
        }
      }
      const pipeResults = await pipe.exec()
      assert.equal(pipeResults.length, keys.length)
      for (let i = 0; i < keys.length; i += 1) {
        assert.deepEqual(pipeResults[i], { kind: 'ok', value: `val-${i}` })
      }

      // 5. cluster.multi() same-slot success & cross-slot 5004 rejection
      const txKeyA = `{tx-${runId}}:a`
      const txKeyB = `{tx-${runId}}:b`
      const multiRes = await cluster
        .multi()
        .set(txKeyA, 'one')
        .set(txKeyB, 'two')
        .get(txKeyA)
        .get(txKeyB)
        .exec()
      assert.equal(multiRes.kind, 'ok')
      if (multiRes.kind === 'ok') {
        assert.deepEqual(multiRes.results[2], { kind: 'ok', value: 'one' })
        assert.deepEqual(multiRes.results[3], { kind: 'ok', value: 'two' })
      }

      assert.throws(
        () => {
          cluster
            .multi()
            .set(`{slot-alpha-${runId}}:1`, 'a')
            .set(`{slot-beta-${runId}}:2`, 'b')
        },
        (err: unknown) =>
          err instanceof RedisClusterError && err.code === ERR_CROSSSLOT_LOCAL,
      )

      // 6. scaleReads: 'replica'
      const replicaCluster = new RedisCluster({
        rootNodes,
        ...(natMap !== undefined ? { natMap } : {}),
        scaleReads: 'replica',
        protocol: 3,
      })
      try {
        await replicaCluster.connect()
        const k0 = keys[0]
        if (k0 !== undefined) {
          let got: string | null = null
          for (let i = 0; i < 20; i += 1) {
            got = await replicaCluster.get(k0)
            if (got === 'val-0') {
              break
            }
            await waitMs(50)
          }
          assert.equal(got, 'val-0')
        }
      } finally {
        await replicaCluster.close()
      }

      // 7. Sharded Pub/Sub (SSUBSCRIBE / SPUBLISH)
      const shardedSub = cluster.createShardedSubscriber()
      const ch = `{spub-${runId}}:events`
      try {
        await shardedSub.sSubscribe(ch)
        const ac = new AbortController()
        const msgs: PubSubMessage[] = []
        const loop = (async (): Promise<void> => {
          for await (const m of shardedSub.messages({ signal: ac.signal })) {
            msgs.push(m)
            if (msgs.length >= 1) {
              ac.abort()
            }
          }
        })()

        // Publish on owning master for channel slot
        await cluster.exec({
          name: 'SPUBLISH',
          args: ['SPUBLISH', ch, 'hello-sharded'],
          access: 'write',
          blocking: false,
          keys: { kind: 'single', key: ch },
          decode: () => undefined,
        })
        await loop

        assert.equal(msgs.length, 1)
        const first = msgs[0]
        assert.equal(first?.kind, 'smessage')
        if (first?.kind === 'smessage') {
          assert.equal(first.channel, ch)
          assert.equal(first.payload, 'hello-sharded')
        }
      } finally {
        await shardedSub.close()
      }

      // Cleanup keys
      for (let i = 0; i < keys.length; i += 1) {
        const k = keys[i]
        if (k !== undefined) {
          await cluster.del([k])
        }
      }
      await cluster.del([txKeyA, txKeyB])
    } finally {
      await cluster.close()
    }
  })
})
