import {
  applyNatMap,
  formatHostPortKey,
  parseHostPort,
  type NatMap,
} from '../nat.ts'
import type { RespValue, Utf8Decoder } from '../resp/index.ts'
import { CLUSTER_SLOTS } from './crc16.ts'

export interface ClusterNodeInfo {
  readonly id: string
  readonly host: string
  readonly port: number
  readonly addressKey: string
  readonly role: 'master' | 'replica'
  readonly healthy: boolean
}

export interface ClusterShardInfo {
  readonly slotRanges: readonly (readonly [number, number])[]
  readonly master: ClusterNodeInfo
  readonly replicas: readonly ClusterNodeInfo[]
}

export interface ClusterRedirection {
  readonly kind: 'moved' | 'ask'
  readonly slot: number
  readonly host: string
  readonly port: number
}

function isAsciiSpace(ch: number): boolean {
  return ch === 0x20 || ch === 0x09 || ch === 0x0d || ch === 0x0a
}

function parseSlotDigits(raw: string): number | undefined {
  const len = raw.length
  if (len === 0 || len > 5) {
    return undefined
  }
  let value = 0
  for (let i = 0; i < len; i += 1) {
    const ch = raw.charCodeAt(i)
    if (ch < 0x30 || ch > 0x39) {
      return undefined
    }
    value = value * 10 + (ch - 0x30)
  }
  if (value < 0 || value >= CLUSTER_SLOTS) {
    return undefined
  }
  return value
}

export function parseClusterRedirection(
  prefix: string,
  message: string,
  fallbackHost: string,
): ClusterRedirection | undefined {
  if (prefix !== 'MOVED' && prefix !== 'ASK') {
    return undefined
  }

  const len = message.length
  let i = 0
  while (i < len && isAsciiSpace(message.charCodeAt(i))) {
    i += 1
  }
  const slotStart = i
  while (i < len && !isAsciiSpace(message.charCodeAt(i))) {
    i += 1
  }
  const slot = parseSlotDigits(message.slice(slotStart, i))
  if (slot === undefined) {
    return undefined
  }

  while (i < len && isAsciiSpace(message.charCodeAt(i))) {
    i += 1
  }
  const epStart = i
  while (i < len && !isAsciiSpace(message.charCodeAt(i))) {
    i += 1
  }
  const endpoint = message.slice(epStart, i)
  const parsed = parseHostPort(endpoint, fallbackHost)
  if (parsed === undefined) {
    return undefined
  }

  return {
    kind: prefix === 'MOVED' ? 'moved' : 'ask',
    slot,
    host: parsed.host,
    port: parsed.port,
  }
}

function respAsString(val: RespValue | undefined, dec: Utf8Decoder): string | undefined {
  if (val === undefined) {
    return undefined
  }
  if (val.kind === 'bulk' || val.kind === 'verbatim') {
    return dec.decode(val.bytes)
  }
  if (val.kind === 'simple') {
    return val.value
  }
  return undefined
}

function respAsInt(val: RespValue | undefined, dec: Utf8Decoder): number | undefined {
  if (val === undefined) {
    return undefined
  }
  if (val.kind === 'integer') {
    return val.value
  }
  const str = respAsString(val, dec)
  if (str === undefined || str.length === 0) {
    return undefined
  }
  let value = 0
  for (let i = 0; i < str.length; i += 1) {
    const ch = str.charCodeAt(i)
    if (ch < 0x30 || ch > 0x39) {
      return undefined
    }
    value = value * 10 + (ch - 0x30)
    if (!Number.isSafeInteger(value)) {
      return undefined
    }
  }
  return value
}

function respToFieldMap(
  val: RespValue,
  dec: Utf8Decoder,
): Map<string, RespValue> | undefined {
  if (val.kind === 'map') {
    const out = new Map<string, RespValue>()
    for (let i = 0; i < val.entries.length; i += 1) {
      const entry = val.entries[i]
      if (entry === undefined) {
        continue
      }
      const key = respAsString(entry.key, dec)
      if (key !== undefined) {
        out.set(key, entry.value)
      }
    }
    return out
  }
  if (val.kind === 'array' && val.items.length % 2 === 0) {
    const out = new Map<string, RespValue>()
    for (let i = 0; i < val.items.length; i += 2) {
      const k = respAsString(val.items[i], dec)
      const v = val.items[i + 1]
      if (k !== undefined && v !== undefined) {
        out.set(k, v)
      }
    }
    return out
  }
  return undefined
}

function parseSlotRanges(
  val: RespValue | undefined,
  dec: Utf8Decoder,
): readonly (readonly [number, number])[] {
  if (val === undefined || val.kind !== 'array') {
    return []
  }
  const ranges: (readonly [number, number])[] = []
  for (let i = 0; i + 1 < val.items.length; i += 2) {
    const start = respAsInt(val.items[i], dec)
    const end = respAsInt(val.items[i + 1], dec)
    if (
      start !== undefined &&
      end !== undefined &&
      start >= 0 &&
      end >= start &&
      end < CLUSTER_SLOTS
    ) {
      ranges.push([start, end])
    }
  }
  return ranges
}

export function parseClusterShards(
  reply: RespValue,
  useTls: boolean,
  natMap: NatMap | undefined,
  textDec?: Utf8Decoder,
): readonly ClusterShardInfo[] {
  if (reply.kind !== 'array') {
    return []
  }
  const dec = textDec ?? new TextDecoder('utf-8')
  const shards: ClusterShardInfo[] = []

  for (let i = 0; i < reply.items.length; i += 1) {
    const shardVal = reply.items[i]
    if (shardVal === undefined) {
      continue
    }
    const shardFields = respToFieldMap(shardVal, dec)
    if (shardFields === undefined) {
      continue
    }

    const slotRanges = parseSlotRanges(shardFields.get('slots'), dec)
    const nodesVal = shardFields.get('nodes')
    if (nodesVal === undefined || nodesVal.kind !== 'array') {
      continue
    }

    let master: ClusterNodeInfo | undefined
    const replicas: ClusterNodeInfo[] = []

    for (let j = 0; j < nodesVal.items.length; j += 1) {
      const nodeVal = nodesVal.items[j]
      if (nodeVal === undefined) {
        continue
      }
      const nodeFields = respToFieldMap(nodeVal, dec)
      if (nodeFields === undefined) {
        continue
      }

      const healthStr = respAsString(nodeFields.get('health'), dec)
      const healthy = healthStr === undefined || healthStr === 'online'
      if (!healthy) {
        continue
      }

      const rawEndpoint =
        respAsString(nodeFields.get('endpoint'), dec) ??
        respAsString(nodeFields.get('ip'), dec)
      if (rawEndpoint === undefined || rawEndpoint.length === 0) {
        continue
      }

      const rawTlsPort = respAsInt(nodeFields.get('tls-port'), dec)
      const rawPlainPort = respAsInt(nodeFields.get('port'), dec)
      const chosenPort =
        useTls && rawTlsPort !== undefined && rawTlsPort >= 1 && rawTlsPort <= 65535
          ? rawTlsPort
          : rawPlainPort
      if (chosenPort === undefined || chosenPort < 1 || chosenPort > 65535) {
        continue
      }

      const roleRaw = respAsString(nodeFields.get('role'), dec)
      const role: 'master' | 'replica' =
        roleRaw === 'master' ? 'master' : 'replica'

      const mapped = applyNatMap(rawEndpoint, chosenPort, natMap)
      const addressKey = formatHostPortKey(mapped.host, mapped.port)
      const id = respAsString(nodeFields.get('id'), dec) ?? addressKey

      const nodeInfo: ClusterNodeInfo = {
        id,
        host: mapped.host,
        port: mapped.port,
        addressKey,
        role,
        healthy: true,
      }

      if (role === 'master') {
        if (master === undefined) {
          master = nodeInfo
        }
      } else {
        replicas.push(nodeInfo)
      }
    }

    if (master !== undefined) {
      shards.push({
        slotRanges,
        master,
        replicas,
      })
    }
  }

  return shards
}

function parseLegacyNodeTuple(
  val: RespValue | undefined,
  role: 'master' | 'replica',
  natMap: NatMap | undefined,
  dec: Utf8Decoder,
): ClusterNodeInfo | undefined {
  if (val === undefined || val.kind !== 'array' || val.items.length < 2) {
    return undefined
  }
  const rawHost = respAsString(val.items[0], dec)
  const rawPort = respAsInt(val.items[1], dec)
  if (
    rawHost === undefined ||
    rawHost.length === 0 ||
    rawPort === undefined ||
    rawPort < 1 ||
    rawPort > 65535
  ) {
    return undefined
  }
  const mapped = applyNatMap(rawHost, rawPort, natMap)
  const addressKey = formatHostPortKey(mapped.host, mapped.port)
  const id = respAsString(val.items[2], dec) ?? addressKey
  return {
    id,
    host: mapped.host,
    port: mapped.port,
    addressKey,
    role,
    healthy: true,
  }
}

interface MutableShardAcc {
  readonly slotRanges: (readonly [number, number])[]
  readonly master: ClusterNodeInfo
  readonly replicaMap: Map<string, ClusterNodeInfo>
}

export function parseClusterSlots(
  reply: RespValue,
  natMap: NatMap | undefined,
  textDec?: Utf8Decoder,
): readonly ClusterShardInfo[] {
  if (reply.kind !== 'array') {
    return []
  }
  const dec = textDec ?? new TextDecoder('utf-8')
  const byMaster = new Map<string, MutableShardAcc>()
  const order: string[] = []

  for (let i = 0; i < reply.items.length; i += 1) {
    const entry = reply.items[i]
    if (entry === undefined || entry.kind !== 'array' || entry.items.length < 3) {
      continue
    }
    const start = respAsInt(entry.items[0], dec)
    const end = respAsInt(entry.items[1], dec)
    if (
      start === undefined ||
      end === undefined ||
      start < 0 ||
      end < start ||
      end >= CLUSTER_SLOTS
    ) {
      continue
    }

    const master = parseLegacyNodeTuple(entry.items[2], 'master', natMap, dec)
    if (master === undefined) {
      continue
    }

    let acc = byMaster.get(master.addressKey)
    if (acc === undefined) {
      acc = {
        slotRanges: [],
        master,
        replicaMap: new Map<string, ClusterNodeInfo>(),
      }
      byMaster.set(master.addressKey, acc)
      order.push(master.addressKey)
    }
    acc.slotRanges.push([start, end])

    for (let j = 3; j < entry.items.length; j += 1) {
      const replica = parseLegacyNodeTuple(entry.items[j], 'replica', natMap, dec)
      if (replica !== undefined && !acc.replicaMap.has(replica.addressKey)) {
        acc.replicaMap.set(replica.addressKey, replica)
      }
    }
  }

  const out: ClusterShardInfo[] = []
  for (let i = 0; i < order.length; i += 1) {
    const key = order[i]
    if (key === undefined) {
      continue
    }
    const acc = byMaster.get(key)
    if (acc === undefined) {
      continue
    }
    const replicas: ClusterNodeInfo[] = []
    acc.replicaMap.forEach((rep) => {
      replicas.push(rep)
    })
    out.push({
      slotRanges: acc.slotRanges,
      master: acc.master,
      replicas,
    })
  }
  return out
}
