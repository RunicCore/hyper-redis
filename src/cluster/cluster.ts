import { RedisClient } from '../client/client.ts'
import {
  RedisCommandsBase,
  decodeRaw,
  decodeReplyForSpec,
  delSpec,
  expireSpec,
  getBytesSpec,
  getSpec,
  hGetAllSpec,
  hGetSpec,
  hSetSpec,
  incrBySpec,
  incrSpec,
  lPushSpec,
  lRangeSpec,
  pingSpec,
  rPushSpec,
  sAddSpec,
  sMembersSpec,
  setSpec,
  zAddSpec,
  zRangeSpec,
  type CommandAccess,
  type CommandCallOptions,
  type CommandSpec,
  type MultiResult,
  type PipelineResult,
  type RedisKey,
  type RedisScript,
  type ScoredMember,
  type SetOptions,
  type ZAddOptions,
  type ZRangeOptions,
} from '../commands/index.ts'
import type { RedisConfig, RedisTlsOptions } from '../config.ts'
import { RingQueue, type TransportConnector } from '../connection/index.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_CLIENT_CLOSED,
  ERR_CLUSTER_DOWN,
  ERR_CONNECTION_CLOSED,
  ERR_CROSSSLOT_LOCAL,
  ERR_EXECABORT,
  ERR_INVALID_CONFIG,
  ERR_MAX_REDIRECTIONS,
  ERR_NOSCRIPT,
  ERR_NO_HEALTHY_NODE,
  ERR_OFFLINE_QUEUE_FULL,
  ERR_UNEXPECTED_REPLY,
  RedisClusterError,
  RedisConnectionError,
  RedisError,
  RedisProtocolError,
  RedisReplyError,
  makeReplyError,
} from '../errors.ts'
import {
  applyNatMap,
  formatHostPortKey,
  type HostPort,
  type NatMap,
} from '../nat.ts'
import {
  RedisSubscriber,
  type PubSubMessage,
  type PubSubMessagesOptions,
} from '../pubsub/index.ts'
import type {
  RespArg,
  RespReply,
  RespValue,
  Utf8Decoder,
  Utf8Encoder,
} from '../resp/index.ts'
import {
  CLUSTER_SLOTS,
  extractCommandSlot,
  keySlot,
  type CommandSlotResult,
} from './crc16.ts'
import {
  parseClusterRedirection,
  parseClusterShards,
  parseClusterSlots,
  type ClusterNodeInfo,
  type ClusterShardInfo,
} from './topology.ts'

export type ClusterScaleReads = 'master' | 'replica' | 'all'

export interface RedisClusterConfig {
  readonly rootNodes: readonly HostPort[]
  readonly scaleReads?: ClusterScaleReads
  readonly maxRedirections?: number
  readonly minRefreshIntervalMs?: number
  readonly retryDelayMs?: number
  readonly natMap?: NatMap
  readonly username?: string
  readonly password?: string
  readonly clientName?: string
  readonly tls?: boolean | RedisTlsOptions
  readonly protocol?: 2 | 3
  readonly allowResp2Fallback?: boolean
  readonly connectTimeoutMs?: number
  readonly commandTimeoutMs?: number
  readonly connector?: TransportConnector
}

interface TargetNode {
  readonly client: RedisClient
  readonly host: string
  readonly port: number
  readonly addressKey: string
}

interface PipelineGroupItem {
  readonly index: number
  readonly spec: CommandSpec<unknown>
}

interface PipelineNodeGroup {
  readonly target: TargetNode
  readonly items: PipelineGroupItem[]
}

const UNASSIGNED_SLOT = 0xffff
const DEFAULT_MAX_REDIRECTIONS = 16
const DEFAULT_MIN_REFRESH_INTERVAL_MS = 100
const DEFAULT_RETRY_DELAY_MS = 100

function swallowError(): void {
  // Ignore best-effort close or background refresh errors.
}

function waitDelay(ms: number): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve()
  }
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

function isUnknownClusterShardsError(reply: RespValue): boolean {
  if (reply.kind !== 'error') {
    return false
  }
  const msg = reply.message.toLowerCase()
  return (
    msg.includes('unknown command') ||
    msg.includes('unknown subcommand') ||
    msg.includes('shards')
  )
}

function isRetryableClusterPrefix(prefix: string): boolean {
  return (
    prefix === 'MOVED' ||
    prefix === 'ASK' ||
    prefix === 'TRYAGAIN' ||
    prefix === 'CLUSTERDOWN'
  )
}

export class ClusterPipeline {
  private readonly cluster: RedisCluster
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly slotScratch: Uint8Array = new Uint8Array(256)
  private readonly specs: CommandSpec<unknown>[] = []

  constructor(cluster: RedisCluster) {
    this.cluster = cluster
  }

  get length(): number {
    return this.specs.length
  }

  add<T>(spec: CommandSpec<T>): this {
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} cannot be queued in a cluster pipeline`,
      )
    }
    this.specs.push(spec)
    return this
  }

  get(key: RedisKey): this {
    return this.add(getSpec(key))
  }

  getBytes(key: RedisKey): this {
    return this.add(getBytesSpec(key))
  }

  set(key: RedisKey, value: RespArg, opts?: SetOptions): this {
    return this.add(setSpec(key, value, opts))
  }

  del(keys: readonly RedisKey[]): this {
    return this.add(delSpec(keys))
  }

  incr(key: RedisKey): this {
    return this.add(incrSpec(key))
  }

  incrBy(key: RedisKey, increment: number): this {
    return this.add(incrBySpec(key, increment))
  }

  expire(
    key: RedisKey,
    seconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
  ): this {
    return this.add(expireSpec(key, seconds, condition))
  }

  hGet(key: RedisKey, field: RedisKey): this {
    return this.add(hGetSpec(key, field))
  }

  hSet(
    key: RedisKey,
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
  ): this {
    return this.add(hSetSpec(key, entries))
  }

  hGetAll(key: RedisKey): this {
    return this.add(hGetAllSpec(key))
  }

  lPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(lPushSpec(key, values))
  }

  rPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(rPushSpec(key, values))
  }

  lRange(key: RedisKey, start: number, stop: number): this {
    return this.add(lRangeSpec(key, start, stop))
  }

  sAdd(key: RedisKey, members: readonly RespArg[]): this {
    return this.add(sAddSpec(key, members))
  }

  sMembers(key: RedisKey): this {
    return this.add(sMembersSpec(key))
  }

  zAdd(
    key: RedisKey,
    members: readonly ScoredMember[],
    opts?: ZAddOptions,
  ): this {
    return this.add(zAddSpec(key, members, opts))
  }

  zRange(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    opts?: ZRangeOptions,
  ): this {
    return this.add(zRangeSpec(key, start, stop, opts))
  }

  ping(message?: string): this {
    return this.add(pingSpec(message))
  }

  raw(name: string, ...args: RespArg[]): this {
    return this.add({
      name,
      args: [name, ...args],
      access: 'write',
      blocking: false,
      keys: { kind: 'none' },
      decode: decodeRaw,
    })
  }

  async exec(
    opts?: CommandCallOptions,
  ): Promise<readonly PipelineResult<unknown>[]> {
    const count = this.specs.length
    if (count === 0) {
      return []
    }

    await this.cluster.ensureTopologyLoaded(opts?.signal)

    const results = new Array<PipelineResult<unknown> | undefined>(count)
    const groups = new Map<string, PipelineNodeGroup>()

    for (let i = 0; i < count; i += 1) {
      const spec = this.specs[i]
      if (spec === undefined) {
        continue
      }
      const slotRes = extractCommandSlot(
        spec.keys,
        this.textEnc,
        this.slotScratch,
      )
      if (slotRes.kind === 'cross-slot') {
        results[i] = {
          kind: 'err',
          error: new RedisClusterError(
            ERR_CROSSSLOT_LOCAL,
            `Cross-slot keys in cluster pipeline command ${spec.name}`,
          ),
        }
        continue
      }

      const target = this.cluster.selectTargetForCommand(slotRes, spec.access)
      let group = groups.get(target.addressKey)
      if (group === undefined) {
        group = { target, items: [] }
        groups.set(target.addressKey, group)
      }
      group.items.push({ index: i, spec })
    }

    const groupList: PipelineNodeGroup[] = []
    groups.forEach((g) => {
      groupList.push(g)
    })

    const retryItems: PipelineGroupItem[] = []

    await Promise.all(
      groupList.map(async (group: PipelineNodeGroup): Promise<void> => {
        const batchArgs: (readonly RespArg[])[] = []
        for (let i = 0; i < group.items.length; i += 1) {
          const item = group.items[i]
          if (item !== undefined) {
            batchArgs.push(item.spec.args)
          }
        }

        let replies: readonly RespReply[]
        try {
          replies = await group.target.client.connection.sendBatch(
            batchArgs,
            opts,
          )
        } catch (err: unknown) {
          if (err instanceof RedisConnectionError) {
            this.cluster.dropClient(group.target.addressKey, group.target.client)
            for (let i = 0; i < group.items.length; i += 1) {
              const item = group.items[i]
              if (item !== undefined) {
                retryItems.push(item)
              }
            }
            return
          }
          throw err
        }

        for (let i = 0; i < group.items.length; i += 1) {
          const item = group.items[i]
          const reply = replies[i]
          if (item === undefined || reply === undefined) {
            continue
          }
          if (
            reply.value.kind === 'error' &&
            isRetryableClusterPrefix(reply.value.prefix)
          ) {
            if (reply.value.prefix === 'MOVED') {
              const redir = parseClusterRedirection(
                reply.value.prefix,
                reply.value.message,
                group.target.host,
              )
              if (redir !== undefined) {
                this.cluster.applyMovedHint(redir.slot, redir.host, redir.port)
              }
            }
            retryItems.push(item)
            continue
          }

          try {
            const value = decodeReplyForSpec(item.spec, reply.value)
            results[item.index] = { kind: 'ok', value }
          } catch (err: unknown) {
            if (err instanceof RedisError) {
              results[item.index] = { kind: 'err', error: err }
            } else {
              throw err
            }
          }
        }
      }),
    )

    if (retryItems.length > 0) {
      await Promise.all(
        retryItems.map(async (item: PipelineGroupItem): Promise<void> => {
          try {
            const value = await this.cluster.exec(item.spec, opts)
            results[item.index] = { kind: 'ok', value }
          } catch (err: unknown) {
            if (err instanceof RedisError) {
              results[item.index] = { kind: 'err', error: err }
            } else {
              throw err
            }
          }
        }),
      )
    }

    const out: PipelineResult<unknown>[] = []
    for (let i = 0; i < count; i += 1) {
      const r = results[i]
      if (r !== undefined) {
        out.push(r)
      }
    }
    return out
  }
}

export class ClusterMulti {
  private readonly cluster: RedisCluster
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly slotScratch: Uint8Array = new Uint8Array(256)
  private readonly specs: CommandSpec<unknown>[] = []
  private boundSlot: number | undefined = undefined

  constructor(cluster: RedisCluster) {
    this.cluster = cluster
  }

  get length(): number {
    return this.specs.length
  }

  get slot(): number | undefined {
    return this.boundSlot
  }

  add<T>(spec: CommandSpec<T>): this {
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} cannot be queued in cluster MULTI/EXEC`,
      )
    }
    const slotRes = extractCommandSlot(
      spec.keys,
      this.textEnc,
      this.slotScratch,
    )
    if (slotRes.kind === 'cross-slot') {
      throw new RedisClusterError(
        ERR_CROSSSLOT_LOCAL,
        `Cross-slot keys in cluster MULTI command ${spec.name}`,
      )
    }
    if (slotRes.kind === 'slot') {
      if (this.boundSlot !== undefined && this.boundSlot !== slotRes.slot) {
        throw new RedisClusterError(
          ERR_CROSSSLOT_LOCAL,
          `Cluster MULTI cannot span slots ${this.boundSlot} and ${slotRes.slot}`,
          slotRes.slot,
        )
      }
      this.boundSlot = slotRes.slot
    }
    this.specs.push(spec)
    return this
  }

  get(key: RedisKey): this {
    return this.add(getSpec(key))
  }

  getBytes(key: RedisKey): this {
    return this.add(getBytesSpec(key))
  }

  set(key: RedisKey, value: RespArg, opts?: SetOptions): this {
    return this.add(setSpec(key, value, opts))
  }

  del(keys: readonly RedisKey[]): this {
    return this.add(delSpec(keys))
  }

  incr(key: RedisKey): this {
    return this.add(incrSpec(key))
  }

  incrBy(key: RedisKey, increment: number): this {
    return this.add(incrBySpec(key, increment))
  }

  expire(
    key: RedisKey,
    seconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
  ): this {
    return this.add(expireSpec(key, seconds, condition))
  }

  hGet(key: RedisKey, field: RedisKey): this {
    return this.add(hGetSpec(key, field))
  }

  hSet(
    key: RedisKey,
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
  ): this {
    return this.add(hSetSpec(key, entries))
  }

  hGetAll(key: RedisKey): this {
    return this.add(hGetAllSpec(key))
  }

  lPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(lPushSpec(key, values))
  }

  rPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(rPushSpec(key, values))
  }

  lRange(key: RedisKey, start: number, stop: number): this {
    return this.add(lRangeSpec(key, start, stop))
  }

  sAdd(key: RedisKey, members: readonly RespArg[]): this {
    return this.add(sAddSpec(key, members))
  }

  sMembers(key: RedisKey): this {
    return this.add(sMembersSpec(key))
  }

  zAdd(
    key: RedisKey,
    members: readonly ScoredMember[],
    opts?: ZAddOptions,
  ): this {
    return this.add(zAddSpec(key, members, opts))
  }

  zRange(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    opts?: ZRangeOptions,
  ): this {
    return this.add(zRangeSpec(key, start, stop, opts))
  }

  ping(message?: string): this {
    return this.add(pingSpec(message))
  }

  raw(name: string, ...args: RespArg[]): this {
    return this.add({
      name,
      args: [name, ...args],
      access: 'write',
      blocking: false,
      keys: { kind: 'none' },
      decode: decodeRaw,
    })
  }

  exec(opts?: CommandCallOptions): Promise<MultiResult> {
    return this.cluster.executeMultiSpecs(this.specs, this.boundSlot, opts)
  }
}

export class ClusterShardedSubscriber {
  private readonly cluster: RedisCluster
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly slotScratch: Uint8Array = new Uint8Array(256)
  private readonly subs: Map<string, RedisSubscriber> = new Map<
    string,
    RedisSubscriber
  >()
  private readonly subUnsubs: Map<string, () => void> = new Map<
    string,
    () => void
  >()
  private readonly channelToAddr: Map<string, string> = new Map<
    string,
    string
  >()
  private readonly subscribedChannels: Set<string> = new Set<string>()
  private readonly listeners: Set<(msg: PubSubMessage) => void> = new Set<
    (msg: PubSubMessage) => void
  >()
  private readonly closeHooks: Set<() => void> = new Set<() => void>()
  private closing = false
  private closePromise: Promise<void> | undefined = undefined

  constructor(cluster: RedisCluster) {
    this.cluster = cluster
  }

  get activeShardedChannels(): ReadonlySet<string> {
    return this.subscribedChannels
  }

  async sSubscribe(...channels: readonly string[]): Promise<void> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'ClusterShardedSubscriber is closed',
      )
    }
    if (channels.length === 0) {
      return
    }
    await this.cluster.ensureTopologyLoaded()

    for (let i = 0; i < channels.length; i += 1) {
      const ch = channels[i]
      if (ch !== undefined) {
        await this.subscribeSingleChannel(ch)
      }
    }
  }

  async sUnsubscribe(...channels: readonly string[]): Promise<void> {
    const targets: string[] = []
    if (channels.length > 0) {
      for (let i = 0; i < channels.length; i += 1) {
        const ch = channels[i]
        if (ch !== undefined) {
          targets.push(ch)
        }
      }
    } else {
      this.subscribedChannels.forEach((ch) => {
        targets.push(ch)
      })
    }

    if (targets.length === 0) {
      return
    }

    const byAddr = new Map<string, string[]>()
    for (let i = 0; i < targets.length; i += 1) {
      const ch = targets[i]
      if (ch === undefined) {
        continue
      }
      this.subscribedChannels.delete(ch)
      const addrKey = this.channelToAddr.get(ch)
      this.channelToAddr.delete(ch)
      if (addrKey !== undefined) {
        const list = byAddr.get(addrKey) ?? []
        list.push(ch)
        byAddr.set(addrKey, list)
      }
    }

    const tasks: Promise<void>[] = []
    byAddr.forEach((chs, addrKey) => {
      const sub = this.subs.get(addrKey)
      if (sub !== undefined && sub.status !== 'closed') {
        tasks.push(sub.sUnsubscribe(...chs))
      }
    })
    await Promise.all(tasks)
  }

  onMessage(listener: (msg: PubSubMessage) => void): () => void {
    this.listeners.add(listener)
    let active = true
    return (): void => {
      if (!active) {
        return
      }
      active = false
      this.listeners.delete(listener)
    }
  }

  async *messages(
    opts?: PubSubMessagesOptions,
  ): AsyncGenerator<PubSubMessage, void, undefined> {
    const maxBuffer = opts?.maxBuffer ?? 1024
    if (!Number.isInteger(maxBuffer) || maxBuffer < 1) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid maxBuffer: expected positive integer, got ${maxBuffer}`,
      )
    }
    const onOverflow = opts?.onOverflow ?? 'drop-oldest'
    const signal = opts?.signal

    const queue = new RingQueue<PubSubMessage>()
    let done = this.closing
    let overflowErr: Error | undefined
    let wake: (() => void) | undefined

    const notify = (): void => {
      if (wake !== undefined) {
        const fn = wake
        wake = undefined
        fn()
      }
    }

    const unsub = this.onMessage((msg: PubSubMessage): void => {
      if (done) {
        return
      }
      if (queue.length >= maxBuffer) {
        if (onOverflow === 'error') {
          overflowErr = new RedisConnectionError(
            ERR_OFFLINE_QUEUE_FULL,
            `Sharded Pub/Sub message buffer overflow (maxBuffer=${maxBuffer})`,
          )
          done = true
          notify()
          return
        }
        queue.shift()
      }
      queue.push(msg)
      notify()
    })

    const onClose = (): void => {
      done = true
      notify()
    }
    this.closeHooks.add(onClose)

    let onAbort: (() => void) | undefined
    if (signal !== undefined) {
      if (signal.aborted) {
        done = true
      } else {
        onAbort = (): void => {
          done = true
          notify()
        }
        signal.addEventListener('abort', onAbort, { once: true })
      }
    }

    try {
      while (true) {
        if (overflowErr !== undefined) {
          throw overflowErr
        }
        const next = queue.shift()
        if (next !== undefined) {
          yield next
          continue
        }
        if (done || this.closing) {
          break
        }
        await new Promise<void>((resolve) => {
          wake = resolve
        })
      }
    } finally {
      unsub()
      this.closeHooks.delete(onClose)
      if (signal !== undefined && onAbort !== undefined) {
        signal.removeEventListener('abort', onAbort)
      }
    }
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise
    }
    this.closing = true
    this.closePromise = this.performClose()
    return this.closePromise
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private async subscribeSingleChannel(channel: string): Promise<void> {
    const slot = keySlot(channel, this.textEnc, this.slotScratch)
    const maxAttempts = this.cluster.maxRedirectionLimit

    for (let attempt = 0; attempt <= maxAttempts; attempt += 1) {
      const target = this.cluster.selectMasterForSlot(slot)
      const sub = await this.getOrCreateShardSubscriber(
        target.host,
        target.port,
        target.addressKey,
      )

      try {
        await sub.sSubscribe(channel)
        this.subscribedChannels.add(channel)
        this.channelToAddr.set(channel, target.addressKey)
        return
      } catch (err: unknown) {
        if (
          err instanceof RedisReplyError &&
          err.prefix === 'MOVED' &&
          attempt < maxAttempts
        ) {
          const redir = parseClusterRedirection(
            err.prefix,
            err.message,
            target.host,
          )
          if (redir !== undefined) {
            this.cluster.applyMovedHint(redir.slot, redir.host, redir.port)
          }
          await this.cluster.refreshTopology(true)
          continue
        }
        throw err
      }
    }
  }

  private async getOrCreateShardSubscriber(
    host: string,
    port: number,
    addressKey: string,
  ): Promise<RedisSubscriber> {
    const existing = this.subs.get(addressKey)
    if (existing !== undefined && existing.status !== 'closed') {
      return existing
    }
    const sub = this.cluster.createNodeSubscriber(host, port)
    await sub.connect()
    const unsub = sub.onMessage((msg: PubSubMessage): void => {
      this.handleShardMessage(msg)
    })
    this.subs.set(addressKey, sub)
    this.subUnsubs.set(addressKey, unsub)
    return sub
  }

  private handleShardMessage(msg: PubSubMessage): void {
    if (this.closing) {
      return
    }
    if (msg.kind === 'sunsubscribe') {
      const channel = msg.channel
      if (channel.length > 0 && this.subscribedChannels.has(channel)) {
        this.channelToAddr.delete(channel)
        void this.resubscribeMigratedChannel(channel).catch(swallowError)
      }
      return
    }
    this.listeners.forEach((listener) => {
      listener(msg)
    })
  }

  private async resubscribeMigratedChannel(channel: string): Promise<void> {
    if (this.closing || !this.subscribedChannels.has(channel)) {
      return
    }
    await this.cluster.refreshTopology(true)
    if (this.closing || !this.subscribedChannels.has(channel)) {
      return
    }
    await this.subscribeSingleChannel(channel)
  }

  private async performClose(): Promise<void> {
    this.subscribedChannels.clear()
    this.channelToAddr.clear()
    this.subUnsubs.forEach((unsub) => {
      unsub()
    })
    this.subUnsubs.clear()
    const closePromises: Promise<void>[] = []
    this.subs.forEach((sub) => {
      closePromises.push(sub.close().catch(swallowError))
    })
    this.subs.clear()
    await Promise.all(closePromises)
    this.closeHooks.forEach((hook) => {
      hook()
    })
  }
}

export class RedisCluster extends RedisCommandsBase {
  private readonly cfg: RedisClusterConfig
  private readonly rootNodes: readonly HostPort[]
  private readonly scaleReads: ClusterScaleReads
  private readonly maxRedirections: number
  private readonly minRefreshIntervalMs: number
  private readonly retryDelayMs: number
  private readonly useTls: boolean
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  private readonly slotScratch: Uint8Array = new Uint8Array(256)

  private readonly slots: Uint16Array = new Uint16Array(CLUSTER_SLOTS)
  private shardList: ClusterShardInfo[] = []
  private replicaRrCounters: number[] = []
  private readonly clients: Map<string, RedisClient> = new Map<
    string,
    RedisClient
  >()
  private readonly nodeMap: Map<string, ClusterNodeInfo> = new Map<
    string,
    ClusterNodeInfo
  >()
  private readonly nodeIdToAddr: Map<string, string> = new Map<string, string>()

  private refreshInFlight: Promise<void> | undefined = undefined
  private lastRefreshAt = 0
  private closing = false
  private closePromise: Promise<void> | undefined = undefined

  constructor(config: RedisClusterConfig) {
    super()
    if (config.rootNodes.length === 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        'Cluster configuration requires at least one root node',
      )
    }
    for (let i = 0; i < config.rootNodes.length; i += 1) {
      const node = config.rootNodes[i]
      if (node === undefined) {
        continue
      }
      if (node.host.length === 0) {
        throw new RedisConnectionError(
          ERR_INVALID_CONFIG,
          `Invalid cluster root node host at index ${i}: host must not be empty`,
        )
      }
      if (!Number.isInteger(node.port) || node.port < 1 || node.port > 65535) {
        throw new RedisConnectionError(
          ERR_INVALID_CONFIG,
          `Invalid cluster root node port at index ${i}: ${node.port}`,
        )
      }
    }

    const maxRedirections = config.maxRedirections ?? DEFAULT_MAX_REDIRECTIONS
    const minRefreshIntervalMs =
      config.minRefreshIntervalMs ?? DEFAULT_MIN_REFRESH_INTERVAL_MS
    const retryDelayMs = config.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS

    if (!Number.isInteger(maxRedirections) || maxRedirections < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid maxRedirections: ${maxRedirections}`,
      )
    }
    if (!Number.isInteger(minRefreshIntervalMs) || minRefreshIntervalMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid minRefreshIntervalMs: ${minRefreshIntervalMs}`,
      )
    }
    if (!Number.isInteger(retryDelayMs) || retryDelayMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid retryDelayMs: ${retryDelayMs}`,
      )
    }

    this.cfg = config
    this.rootNodes = config.rootNodes.slice()
    this.scaleReads = config.scaleReads ?? 'master'
    this.maxRedirections = maxRedirections
    this.minRefreshIntervalMs = minRefreshIntervalMs
    this.retryDelayMs = retryDelayMs
    this.useTls = config.tls !== undefined && config.tls !== false
    this.slots.fill(UNASSIGNED_SLOT)
  }

  get maxRedirectionLimit(): number {
    return this.maxRedirections
  }

  async connect(signal?: AbortSignal): Promise<void> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    if (signal?.aborted) {
      throw new RedisConnectionError(
        ERR_CONNECTION_CLOSED,
        'Cluster connect aborted',
      )
    }
    await this.refreshTopology(true, signal)
  }

  async ensureTopologyLoaded(signal?: AbortSignal): Promise<void> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    if (this.shardList.length === 0) {
      await this.refreshTopology(true, signal)
    }
  }

  refreshTopology(force = false, signal?: AbortSignal): Promise<void> {
    if (this.closing) {
      return Promise.reject(
        new RedisConnectionError(ERR_CLIENT_CLOSED, 'Cluster client is closed'),
      )
    }
    if (this.refreshInFlight !== undefined) {
      return this.refreshInFlight
    }
    if (
      !force &&
      this.shardList.length > 0 &&
      Date.now() - this.lastRefreshAt < this.minRefreshIntervalMs
    ) {
      return Promise.resolve()
    }
    const p = this.doRefreshTopology(signal).finally(() => {
      if (this.refreshInFlight === p) {
        this.refreshInFlight = undefined
      }
    })
    this.refreshInFlight = p
    return p
  }

  nodes(role: 'master' | 'replica' | 'all' = 'all'): readonly ClusterNodeInfo[] {
    const out: ClusterNodeInfo[] = []
    this.nodeMap.forEach((info) => {
      if (role === 'all' || info.role === role) {
        out.push(info)
      }
    })
    return out
  }

  onNode(nodeIdOrAddress: string): RedisClient {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    const addrKey = this.nodeIdToAddr.get(nodeIdOrAddress) ?? nodeIdOrAddress
    const info = this.nodeMap.get(addrKey)
    if (info === undefined) {
      throw new RedisClusterError(
        ERR_NO_HEALTHY_NODE,
        `Unknown cluster node: ${nodeIdOrAddress}`,
      )
    }
    return this.getOrCreateClient(info.host, info.port, info.role === 'replica')
  }

  pipeline(): ClusterPipeline {
    return new ClusterPipeline(this)
  }

  multi(): ClusterMulti {
    return new ClusterMulti(this)
  }

  createShardedSubscriber(): ClusterShardedSubscriber {
    return new ClusterShardedSubscriber(this)
  }

  async runScript<T>(
    script: RedisScript<T>,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<T> {
    const shaSpec = script.evalShaSpec(keys, args)
    try {
      return await this.exec(shaSpec, opts)
    } catch (err: unknown) {
      if (!(err instanceof RedisReplyError && err.code === ERR_NOSCRIPT)) {
        throw err
      }
    }
    const evalSpec = script.evalSpec(keys, args)
    return this.exec(evalSpec, opts)
  }

  override async raw(name: string, ...args: RespArg[]): Promise<RespValue> {
    const reply = await this.executeRawWithRedirection(
      [name, ...args],
      'write',
      { kind: 'none' },
      undefined,
    )
    return reply.value
  }

  override async rawWithAttrs(
    name: string,
    ...args: RespArg[]
  ): Promise<RespReply> {
    return this.executeRawWithRedirection(
      [name, ...args],
      'write',
      { kind: 'none' },
      undefined,
    )
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise
    }
    this.closing = true
    this.closePromise = this.performClose()
    return this.closePromise
  }

  disconnect(): void {
    this.closing = true
    this.clients.forEach((client) => {
      client.disconnect()
    })
    this.clients.clear()
    this.nodeMap.clear()
    this.nodeIdToAddr.clear()
    this.shardList = []
    this.replicaRrCounters = []
    this.slots.fill(UNASSIGNED_SLOT)
    if (this.closePromise === undefined) {
      this.closePromise = Promise.resolve()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  /** @internal */
  createNodeSubscriber(host: string, port: number): RedisSubscriber {
    return new RedisSubscriber(
      this.buildNodeClientConfig(host, port, false),
      this.cfg.connector !== undefined
        ? { connector: this.cfg.connector }
        : undefined,
    )
  }

  /** @internal */
  dropClient(addressKey: string, client: RedisClient): void {
    const current = this.clients.get(addressKey)
    if (current === client) {
      this.clients.delete(addressKey)
    }
    client.disconnect()
  }

  /** @internal */
  applyMovedHint(slot: number, rawHost: string, rawPort: number): HostPort {
    const mapped = applyNatMap(rawHost, rawPort, this.cfg.natMap)
    const key = formatHostPortKey(mapped.host, mapped.port)

    let shardIdx = -1
    for (let i = 0; i < this.shardList.length; i += 1) {
      const shard = this.shardList[i]
      if (shard !== undefined && shard.master.addressKey === key) {
        shardIdx = i
        break
      }
    }

    if (shardIdx === -1) {
      const nodeInfo: ClusterNodeInfo = {
        id: key,
        host: mapped.host,
        port: mapped.port,
        addressKey: key,
        role: 'master',
        healthy: true,
      }
      shardIdx = this.shardList.length
      this.shardList.push({
        slotRanges: [[slot, slot]],
        master: nodeInfo,
        replicas: [],
      })
      this.replicaRrCounters.push(0)
      this.nodeMap.set(key, nodeInfo)
    }

    if (slot >= 0 && slot < CLUSTER_SLOTS) {
      this.slots[slot] = shardIdx
    }
    void this.refreshTopology(false).catch(swallowError)
    return mapped
  }

  /** @internal */
  selectMasterForSlot(slot: number): TargetNode {
    const shardIdx = this.slots[slot]
    if (shardIdx !== undefined && shardIdx !== UNASSIGNED_SLOT) {
      const shard = this.shardList[shardIdx]
      if (shard !== undefined) {
        const master = shard.master
        return {
          client: this.getOrCreateClient(master.host, master.port, false),
          host: master.host,
          port: master.port,
          addressKey: master.addressKey,
        }
      }
    }
    return this.selectRandomMaster()
  }

  /** @internal */
  selectTargetForCommand(
    slotRes: CommandSlotResult,
    access: CommandAccess,
  ): TargetNode {
    if (slotRes.kind !== 'slot') {
      return this.selectRandomMaster()
    }
    const shardIdx = this.slots[slotRes.slot]
    if (shardIdx === undefined || shardIdx === UNASSIGNED_SLOT) {
      return this.selectRandomMaster()
    }
    const shard = this.shardList[shardIdx]
    if (shard === undefined) {
      return this.selectRandomMaster()
    }

    if (access === 'read' && this.scaleReads !== 'master') {
      const replicas = shard.replicas
      if (this.scaleReads === 'replica') {
        if (replicas.length > 0) {
          const counter = this.replicaRrCounters[shardIdx] ?? 0
          const picked = replicas[counter % replicas.length]
          this.replicaRrCounters[shardIdx] = counter + 1
          if (picked !== undefined) {
            return {
              client: this.getOrCreateClient(picked.host, picked.port, true),
              host: picked.host,
              port: picked.port,
              addressKey: picked.addressKey,
            }
          }
        }
        // Fallback to shard master when shard has 0 healthy replicas
      } else if (this.scaleReads === 'all') {
        const total = 1 + replicas.length
        const counter = this.replicaRrCounters[shardIdx] ?? 0
        const idx = counter % total
        this.replicaRrCounters[shardIdx] = counter + 1
        if (idx > 0) {
          const picked = replicas[idx - 1]
          if (picked !== undefined) {
            return {
              client: this.getOrCreateClient(picked.host, picked.port, true),
              host: picked.host,
              port: picked.port,
              addressKey: picked.addressKey,
            }
          }
        }
      }
    }

    const master = shard.master
    return {
      client: this.getOrCreateClient(master.host, master.port, false),
      host: master.host,
      port: master.port,
      addressKey: master.addressKey,
    }
  }

  /** @internal */
  async executeMultiSpecs(
    specs: readonly CommandSpec<unknown>[],
    boundSlot: number | undefined,
    opts?: CommandCallOptions,
  ): Promise<MultiResult> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    await this.ensureTopologyLoaded(opts?.signal)

    const count = specs.length
    let askTarget: HostPort | undefined = undefined
    let movedTarget: HostPort | undefined = undefined
    let lastDownMsg: string | undefined = undefined

    for (let attempt = 0; attempt <= this.maxRedirections; attempt += 1) {
      let target: TargetNode
      let isAsk = false
      if (askTarget !== undefined) {
        const key = formatHostPortKey(askTarget.host, askTarget.port)
        target = {
          client: this.getOrCreateClient(askTarget.host, askTarget.port, false),
          host: askTarget.host,
          port: askTarget.port,
          addressKey: key,
        }
        askTarget = undefined
        isAsk = true
      } else if (movedTarget !== undefined) {
        const key = formatHostPortKey(movedTarget.host, movedTarget.port)
        target = {
          client: this.getOrCreateClient(
            movedTarget.host,
            movedTarget.port,
            false,
          ),
          host: movedTarget.host,
          port: movedTarget.port,
          addressKey: key,
        }
        movedTarget = undefined
      } else if (boundSlot !== undefined) {
        target = this.selectMasterForSlot(boundSlot)
      } else {
        target = this.selectRandomMaster()
      }

      const batch: (readonly RespArg[])[] = []
      if (isAsk) {
        batch.push(['ASKING'])
      }
      batch.push(['MULTI'])
      for (let i = 0; i < count; i += 1) {
        const spec = specs[i]
        if (spec !== undefined) {
          batch.push(spec.args)
        }
      }
      batch.push(['EXEC'])

      const batchOpts: {
        readonly signal?: AbortSignal
        readonly timeoutMs?: number
        readonly isMulti: boolean
      } = {
        ...(opts?.signal !== undefined ? { signal: opts.signal } : {}),
        ...(opts?.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
        isMulti: true,
      }

      let replies: readonly RespReply[]
      try {
        replies = await target.client.connection.sendBatch(batch, batchOpts)
      } catch (err: unknown) {
        if (err instanceof RedisConnectionError && !this.closing) {
          this.dropClient(target.addressKey, target.client)
          if (attempt < this.maxRedirections) {
            await waitDelay(this.retryDelayMs)
            await this.refreshTopology(true, opts?.signal).catch(swallowError)
            continue
          }
        }
        throw err
      }

      const offset = isAsk ? 1 : 0
      const expectedLen = offset + count + 2
      if (replies.length !== expectedLen) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          `Cluster MULTI/EXEC expected ${expectedLen} replies, got ${replies.length}`,
        )
      }

      // Check for redirection or cluster-down on any queued command or MULTI/EXEC reply
      let redirected = false
      let clusterDown = false
      for (let i = offset; i < expectedLen; i += 1) {
        const r = replies[i]
        if (r === undefined || r.value.kind !== 'error') {
          continue
        }
        const redir = parseClusterRedirection(
          r.value.prefix,
          r.value.message,
          target.host,
        )
        if (redir !== undefined) {
          if (attempt >= this.maxRedirections) {
            throw new RedisClusterError(
              ERR_MAX_REDIRECTIONS,
              `Cluster MULTI exceeded maxRedirections (${this.maxRedirections})`,
              redir.slot,
              attempt + 1,
            )
          }
          if (redir.kind === 'moved') {
            movedTarget = this.applyMovedHint(
              redir.slot,
              redir.host,
              redir.port,
            )
          } else {
            askTarget = applyNatMap(redir.host, redir.port, this.cfg.natMap)
          }
          redirected = true
          break
        }
        if (
          r.value.prefix === 'TRYAGAIN' ||
          r.value.prefix === 'CLUSTERDOWN'
        ) {
          lastDownMsg = `${r.value.prefix} ${r.value.message}`
          clusterDown = true
          break
        }
      }

      if (redirected) {
        continue
      }
      if (clusterDown) {
        if (attempt < this.maxRedirections) {
          await waitDelay(this.retryDelayMs)
          await this.refreshTopology(false, opts?.signal).catch(swallowError)
          continue
        }
        throw new RedisClusterError(
          ERR_CLUSTER_DOWN,
          lastDownMsg ?? 'Cluster is down',
          boundSlot,
          attempt + 1,
        )
      }

      const multiReply = replies[offset]
      if (multiReply === undefined) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Missing MULTI reply',
        )
      }
      if (multiReply.value.kind === 'error') {
        throw makeReplyError(
          multiReply.value.prefix,
          multiReply.value.message,
          'MULTI',
        )
      }

      const execReply = replies[expectedLen - 1]
      if (execReply === undefined) {
        throw new RedisProtocolError(ERR_UNEXPECTED_REPLY, 'Missing EXEC reply')
      }
      if (execReply.value.kind === 'error') {
        throw makeReplyError(
          execReply.value.prefix,
          execReply.value.message,
          'EXEC',
        )
      }

      for (let i = 0; i < count; i += 1) {
        const queuedReply = replies[offset + 1 + i]
        if (queuedReply !== undefined && queuedReply.value.kind === 'error') {
          throw new RedisReplyError(
            ERR_EXECABORT,
            'EXECABORT',
            `Transaction discarded because of previous error: ${queuedReply.value.prefix} ${queuedReply.value.message}`,
            'EXEC',
          )
        }
      }

      if (execReply.value.kind === 'null') {
        return { kind: 'aborted' }
      }
      if (execReply.value.kind !== 'array') {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          `Expected array or null from EXEC, got RESP ${execReply.value.kind}`,
        )
      }
      const execItems = execReply.value.items
      if (execItems.length !== count) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          `EXEC array length ${execItems.length} does not match queued command count ${count}`,
        )
      }

      const results: PipelineResult<unknown>[] = []
      for (let i = 0; i < count; i += 1) {
        const spec = specs[i]
        const item = execItems[i]
        if (spec === undefined || item === undefined) {
          continue
        }
        try {
          const value = decodeReplyForSpec(spec, item)
          results.push({ kind: 'ok', value })
        } catch (err: unknown) {
          if (err instanceof RedisError) {
            results.push({ kind: 'err', error: err })
          } else {
            throw err
          }
        }
      }
      return { kind: 'ok', results }
    }

    throw new RedisClusterError(
      ERR_MAX_REDIRECTIONS,
      `Cluster MULTI exceeded maxRedirections (${this.maxRedirections})`,
      boundSlot,
      this.maxRedirections + 1,
    )
  }

  protected override async dispatchSpec(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} is not allowed on multiplexed RedisCluster`,
      )
    }

    const slotRes = extractCommandSlot(
      spec.keys,
      this.textEnc,
      this.slotScratch,
    )
    if (slotRes.kind === 'cross-slot') {
      throw new RedisClusterError(
        ERR_CROSSSLOT_LOCAL,
        `Cross-slot keys in cluster command ${spec.name}`,
      )
    }

    const reply = await this.executeRawWithRedirection(
      spec.args,
      spec.access,
      slotRes,
      opts,
    )
    return reply.value
  }

  private async executeRawWithRedirection(
    args: readonly RespArg[],
    access: CommandAccess,
    slotRes: CommandSlotResult,
    opts?: CommandCallOptions,
  ): Promise<RespReply> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Cluster client is closed',
      )
    }
    await this.ensureTopologyLoaded(opts?.signal)

    let askTarget: HostPort | undefined = undefined
    let movedTarget: HostPort | undefined = undefined
    let lastDownMsg: string | undefined = undefined
    const slotNum = slotRes.kind === 'slot' ? slotRes.slot : undefined

    for (let attempt = 0; attempt <= this.maxRedirections; attempt += 1) {
      let target: TargetNode
      let isAsk = false

      if (askTarget !== undefined) {
        const key = formatHostPortKey(askTarget.host, askTarget.port)
        target = {
          client: this.getOrCreateClient(askTarget.host, askTarget.port, false),
          host: askTarget.host,
          port: askTarget.port,
          addressKey: key,
        }
        askTarget = undefined
        isAsk = true
      } else if (movedTarget !== undefined) {
        const key = formatHostPortKey(movedTarget.host, movedTarget.port)
        target = {
          client: this.getOrCreateClient(
            movedTarget.host,
            movedTarget.port,
            false,
          ),
          host: movedTarget.host,
          port: movedTarget.port,
          addressKey: key,
        }
        movedTarget = undefined
      } else {
        target = this.selectTargetForCommand(slotRes, access)
      }

      let reply: RespReply
      try {
        if (isAsk) {
          const batchReplies = await target.client.connection.sendBatch(
            [['ASKING'], args],
            opts,
          )
          const cmdReply = batchReplies[1]
          if (cmdReply === undefined) {
            throw new RedisProtocolError(
              ERR_UNEXPECTED_REPLY,
              'Missing command reply after ASKING',
            )
          }
          reply = cmdReply
        } else {
          reply = await target.client.connection.sendRaw(args, opts)
        }
      } catch (err: unknown) {
        if (err instanceof RedisConnectionError && !this.closing) {
          this.dropClient(target.addressKey, target.client)
          if (attempt < this.maxRedirections) {
            await waitDelay(this.retryDelayMs)
            await this.refreshTopology(true, opts?.signal).catch(swallowError)
            continue
          }
        }
        throw err
      }

      if (reply.value.kind !== 'error') {
        return reply
      }

      const redir = parseClusterRedirection(
        reply.value.prefix,
        reply.value.message,
        target.host,
      )
      if (redir !== undefined) {
        if (attempt >= this.maxRedirections) {
          throw new RedisClusterError(
            ERR_MAX_REDIRECTIONS,
            `Exceeded maxRedirections (${this.maxRedirections}) for slot ${redir.slot}`,
            redir.slot,
            attempt + 1,
          )
        }
        if (redir.kind === 'moved') {
          movedTarget = this.applyMovedHint(redir.slot, redir.host, redir.port)
        } else {
          // ASK does NOT mutate this.slots
          askTarget = applyNatMap(redir.host, redir.port, this.cfg.natMap)
        }
        continue
      }

      if (
        reply.value.prefix === 'TRYAGAIN' ||
        reply.value.prefix === 'CLUSTERDOWN'
      ) {
        lastDownMsg = `${reply.value.prefix} ${reply.value.message}`
        if (attempt < this.maxRedirections) {
          await waitDelay(this.retryDelayMs)
          await this.refreshTopology(false, opts?.signal).catch(swallowError)
          continue
        }
        throw new RedisClusterError(
          ERR_CLUSTER_DOWN,
          lastDownMsg,
          slotNum,
          attempt + 1,
        )
      }

      return reply
    }

    throw new RedisClusterError(
      ERR_MAX_REDIRECTIONS,
      `Exceeded maxRedirections (${this.maxRedirections})`,
      slotNum,
      this.maxRedirections + 1,
    )
  }

  private selectRandomMaster(): TargetNode {
    const count = this.shardList.length
    if (count === 0) {
      throw new RedisClusterError(
        ERR_NO_HEALTHY_NODE,
        'No healthy cluster master nodes available',
      )
    }
    const idx = Math.floor(Math.random() * count)
    const shard = this.shardList[idx] ?? this.shardList[0]
    if (shard === undefined) {
      throw new RedisClusterError(
        ERR_NO_HEALTHY_NODE,
        'No healthy cluster master nodes available',
      )
    }
    const master = shard.master
    return {
      client: this.getOrCreateClient(master.host, master.port, false),
      host: master.host,
      port: master.port,
      addressKey: master.addressKey,
    }
  }

  private buildNodeClientConfig(
    host: string,
    port: number,
    readOnly: boolean,
  ): RedisConfig {
    return {
      host,
      port,
      ...(this.cfg.username !== undefined
        ? { username: this.cfg.username }
        : {}),
      ...(this.cfg.password !== undefined
        ? { password: this.cfg.password }
        : {}),
      ...(this.cfg.clientName !== undefined
        ? { clientName: this.cfg.clientName }
        : {}),
      ...(this.cfg.tls !== undefined ? { tls: this.cfg.tls } : {}),
      ...(this.cfg.protocol !== undefined
        ? { protocol: this.cfg.protocol }
        : {}),
      ...(this.cfg.allowResp2Fallback !== undefined
        ? { allowResp2Fallback: this.cfg.allowResp2Fallback }
        : {}),
      ...(this.cfg.connectTimeoutMs !== undefined
        ? { connectTimeoutMs: this.cfg.connectTimeoutMs }
        : {}),
      ...(this.cfg.commandTimeoutMs !== undefined
        ? { commandTimeoutMs: this.cfg.commandTimeoutMs }
        : {}),
      readOnly,
      reconnect: false,
      offlineQueue: true,
    }
  }

  private getOrCreateClient(
    host: string,
    port: number,
    readOnly: boolean,
  ): RedisClient {
    const key = formatHostPortKey(host, port)
    const existing = this.clients.get(key)
    if (
      existing !== undefined &&
      existing.status !== 'closed' &&
      existing.config.readOnly === readOnly
    ) {
      return existing
    }
    if (existing !== undefined) {
      void existing.close().catch(swallowError)
    }
    const client = new RedisClient(
      this.buildNodeClientConfig(host, port, readOnly),
      this.cfg.connector !== undefined
        ? { connector: this.cfg.connector }
        : undefined,
    )
    this.clients.set(key, client)
    return client
  }

  private async doRefreshTopology(signal?: AbortSignal): Promise<void> {
    const candidates: HostPort[] = []
    const seen = new Set<string>()

    for (let i = 0; i < this.shardList.length; i += 1) {
      const shard = this.shardList[i]
      if (shard !== undefined) {
        const key = shard.master.addressKey
        if (!seen.has(key)) {
          seen.add(key)
          candidates.push({ host: shard.master.host, port: shard.master.port })
        }
      }
    }

    for (let i = 0; i < this.rootNodes.length; i += 1) {
      const root = this.rootNodes[i]
      if (root !== undefined) {
        const mapped = applyNatMap(root.host, root.port, this.cfg.natMap)
        const key = formatHostPortKey(mapped.host, mapped.port)
        if (!seen.has(key)) {
          seen.add(key)
          candidates.push(mapped)
        }
      }
    }

    let lastErr: Error | undefined

    for (let i = 0; i < candidates.length; i += 1) {
      if (this.closing) {
        return
      }
      const cand = candidates[i]
      if (cand === undefined) {
        continue
      }

      const probe = new RedisClient(
        {
          ...this.buildNodeClientConfig(cand.host, cand.port, false),
          offlineQueue: false,
        },
        this.cfg.connector !== undefined
          ? { connector: this.cfg.connector }
          : undefined,
      )

      try {
        await probe.connect(signal)
        let shards: readonly ClusterShardInfo[] = []

        const shardsReply = await probe.raw('CLUSTER', 'SHARDS')
        if (shardsReply.kind === 'error') {
          if (isUnknownClusterShardsError(shardsReply)) {
            const slotsReply = await probe.raw('CLUSTER', 'SLOTS')
            if (slotsReply.kind !== 'error') {
              shards = parseClusterSlots(
                slotsReply,
                this.cfg.natMap,
                this.textDec,
              )
            }
          }
        } else {
          shards = parseClusterShards(
            shardsReply,
            this.useTls,
            this.cfg.natMap,
            this.textDec,
          )
        }

        if (shards.length > 0) {
          this.applyTopology(shards)
          this.lastRefreshAt = Date.now()
          return
        }
      } catch (err: unknown) {
        lastErr = err instanceof Error ? err : new Error(String(err))
      } finally {
        void probe.close().catch(swallowError)
      }
    }

    throw new RedisClusterError(
      ERR_NO_HEALTHY_NODE,
      'Failed to discover Redis Cluster topology from any seed or known node',
      undefined,
      candidates.length,
      lastErr !== undefined ? { cause: lastErr } : undefined,
    )
  }

  private applyTopology(shards: readonly ClusterShardInfo[]): void {
    this.slots.fill(UNASSIGNED_SLOT)
    const nextShards: ClusterShardInfo[] = []
    const nextRr: number[] = []
    const nextNodes = new Map<string, ClusterNodeInfo>()
    const nextIds = new Map<string, string>()

    for (let i = 0; i < shards.length; i += 1) {
      const shard = shards[i]
      if (shard === undefined) {
        continue
      }
      const shardIdx = nextShards.length
      nextShards.push(shard)
      nextRr.push(0)

      nextNodes.set(shard.master.addressKey, shard.master)
      nextIds.set(shard.master.id, shard.master.addressKey)

      for (let r = 0; r < shard.replicas.length; r += 1) {
        const rep = shard.replicas[r]
        if (rep !== undefined) {
          nextNodes.set(rep.addressKey, rep)
          nextIds.set(rep.id, rep.addressKey)
        }
      }

      for (let s = 0; s < shard.slotRanges.length; s += 1) {
        const range = shard.slotRanges[s]
        if (range === undefined) {
          continue
        }
        const start = range[0]
        const end = range[1]
        for (let slot = start; slot <= end; slot += 1) {
          this.slots[slot] = shardIdx
        }
      }
    }

    // Close cached clients for nodes no longer present in topology
    const toRemove: string[] = []
    this.clients.forEach((client, addrKey) => {
      if (!nextNodes.has(addrKey)) {
        toRemove.push(addrKey)
        void client.close().catch(swallowError)
      }
    })
    for (let i = 0; i < toRemove.length; i += 1) {
      const key = toRemove[i]
      if (key !== undefined) {
        this.clients.delete(key)
      }
    }

    this.shardList = nextShards
    this.replicaRrCounters = nextRr
    this.nodeMap.clear()
    nextNodes.forEach((info, key) => {
      this.nodeMap.set(key, info)
    })
    this.nodeIdToAddr.clear()
    nextIds.forEach((addr, id) => {
      this.nodeIdToAddr.set(id, addr)
    })
  }

  private async performClose(): Promise<void> {
    const closePromises: Promise<void>[] = []
    this.clients.forEach((client) => {
      closePromises.push(client.close().catch(swallowError))
    })
    this.clients.clear()
    this.nodeMap.clear()
    this.nodeIdToAddr.clear()
    this.shardList = []
    this.replicaRrCounters = []
    this.slots.fill(UNASSIGNED_SLOT)
    await Promise.all(closePromises)
  }
}

export function createCluster(config: RedisClusterConfig): RedisCluster {
  return new RedisCluster(config)
}
