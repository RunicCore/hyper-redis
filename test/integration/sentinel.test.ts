import assert from 'node:assert/strict'
import { describe, it } from 'node:test'

import { RedisClient } from '../../src/client/index.ts'
import type { HostPort, NatMap } from '../../src/nat.ts'
import {
  RedisSentinelClient,
  type SentinelNodeConfig,
} from '../../src/sentinel/index.ts'

const SENTINEL_HOST = process.env['REDIS_SENTINEL_HOST']
const SENTINEL_PORTS_RAW = process.env['REDIS_SENTINEL_PORTS']
const MASTER_NAME = process.env['REDIS_SENTINEL_MASTER_NAME'] ?? 'mymaster'
const NAT_MAP_RAW = process.env['REDIS_SENTINEL_NAT_MAP']

const SKIP_REASON =
  SENTINEL_HOST === undefined || SENTINEL_PORTS_RAW === undefined
    ? 'REDIS_SENTINEL_HOST / REDIS_SENTINEL_PORTS not set (run via test/docker/run-sentinel.sh)'
    : false

function parseSentinelNodes(): readonly SentinelNodeConfig[] {
  const host = SENTINEL_HOST ?? '127.0.0.1'
  const raw = SENTINEL_PORTS_RAW ?? ''
  const parts = raw.split(',')
  const nodes: SentinelNodeConfig[] = []
  for (let i = 0; i < parts.length; i += 1) {
    const p = Number(parts[i]?.trim())
    if (Number.isInteger(p) && p >= 1 && p <= 65535) {
      nodes.push({ host, port: p })
    }
  }
  return nodes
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

describe('Live Docker Redis Sentinel Failover Integration', { skip: SKIP_REASON }, () => {
  it('discovers master + replicas, serves prefer-replica reads, and recovers from live SENTINEL FAILOVER', async () => {
    const sentinels = parseSentinelNodes()
    const natMap = parseNatMapJson(NAT_MAP_RAW)
    assert.equal(sentinels.length >= 3, true)

    const client = new RedisSentinelClient({
      sentinels,
      masterName: MASTER_NAME,
      readPreference: 'prefer-replica',
      ...(natMap !== undefined ? { natMap } : {}),
      failoverRetryAttempts: 10,
      failoverRetryDelayMs: 250,
      watchEvents: true,
    })

    const key = `it:sentinel:${Date.now()}`
    try {
      await client.connect()

      const initialMaster = client.getMasterAddress()
      assert.notEqual(initialMaster, undefined)

      const replicas = client.getReplicaAddresses()
      assert.equal(
        replicas.length >= 2,
        true,
        `Expected >= 2 healthy replicas, got ${replicas.length}`,
      )

      // Master connection verified with ROLE == master
      const masterClient = await client.ensureMasterClient()
      const role = await masterClient.role()
      assert.equal(role.kind, 'master')

      // Write to master and read (prefer-replica)
      await client.set(key, 'before-failover')
      // Allow brief async replication to replicas
      let readVal: string | null = null
      for (let i = 0; i < 20; i += 1) {
        readVal = await client.get(key)
        if (readVal === 'before-failover') {
          break
        }
        await waitMs(50)
      }
      assert.equal(readVal, 'before-failover')

      // Trigger live SENTINEL FAILOVER mymaster
      const firstSentinel = sentinels[0]
      assert.notEqual(firstSentinel, undefined)
      if (firstSentinel !== undefined) {
        const admin = new RedisClient({
          host: firstSentinel.host,
          port: firstSentinel.port,
          protocol: 2,
          reconnect: false,
        })
        try {
          await admin.connect()
          const res = await admin.raw('SENTINEL', 'FAILOVER', MASTER_NAME)
          assert.equal(res.kind === 'simple' && res.value === 'OK', true)
        } finally {
          await admin.close()
        }
      }

      // Wait for +switch-master / failover promotion onto a different master port
      let switched = false
      for (let i = 0; i < 60; i += 1) {
        const cur = client.getMasterAddress()
        if (
          cur !== undefined &&
          initialMaster !== undefined &&
          (cur.host !== initialMaster.host || cur.port !== initialMaster.port)
        ) {
          switched = true
          break
        }
        await waitMs(250)
      }
      assert.equal(switched, true, 'Expected Sentinel client to switch to newly promoted master')

      // Writes must succeed on the newly promoted master
      await client.set(key, 'after-failover')
      const newMasterClient = await client.ensureMasterClient()
      const newRole = await newMasterClient.role()
      assert.equal(newRole.kind, 'master')
      assert.equal(await newMasterClient.get(key), 'after-failover')

      await client.del([key])
    } finally {
      await client.close()
    }
  })
})
