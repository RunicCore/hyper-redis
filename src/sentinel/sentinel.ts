import { RedisClient } from '../client/client.ts'
import {
  RedisCommandsBase,
  decodeStringMap,
  executeScript,
  roleSpec,
  type CommandCallOptions,
  type CommandSpec,
  type CommandTransport,
  type RedisKey,
  type RedisScript,
} from '../commands/index.ts'
import type { RedisConfig, RedisTlsOptions } from '../config.ts'
import type { TransportConnector } from '../connection/index.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_CLIENT_CLOSED,
  ERR_CONNECTION_CLOSED,
  ERR_INVALID_CONFIG,
  ERR_NO_HEALTHY_NODE,
  ERR_SENTINEL_NO_MASTER,
  RedisClusterError,
  RedisConnectionError,
} from '../errors.ts'
import {
  applyNatMap,
  formatHostPortKey,
  type HostPort,
  type NatMap,
} from '../nat.ts'
import { RedisMulti, RedisPipeline } from '../pipeline/index.ts'
import { RedisSubscriber, type PubSubMessage } from '../pubsub/index.ts'
import type { RespArg, RespReply, RespValue, Utf8Decoder } from '../resp/index.ts'

export interface SentinelNodeConfig {
  readonly host: string
  readonly port: number
}

export type SentinelReadPreference = 'master' | 'replica' | 'prefer-replica'

export interface RedisSentinelConfig {
  readonly sentinels: readonly SentinelNodeConfig[]
  readonly masterName: string
  readonly readPreference?: SentinelReadPreference
  readonly sentinelUsername?: string
  readonly sentinelPassword?: string
  readonly sentinelTls?: boolean | RedisTlsOptions
  readonly username?: string
  readonly password?: string
  readonly db?: number
  readonly clientName?: string
  readonly tls?: boolean | RedisTlsOptions
  readonly protocol?: 2 | 3
  readonly allowResp2Fallback?: boolean
  readonly connectTimeoutMs?: number
  readonly commandTimeoutMs?: number
  readonly natMap?: NatMap
  readonly failoverRetryAttempts?: number
  readonly failoverRetryDelayMs?: number
  readonly pollIntervalMs?: number
  readonly watchEvents?: boolean
  readonly connector?: TransportConnector
}

interface ReplicaEntry {
  readonly address: HostPort
  readonly addressKey: string
  readonly client: RedisClient
}

const DEFAULT_FAILOVER_RETRY_ATTEMPTS = 3
const DEFAULT_FAILOVER_RETRY_DELAY_MS = 150
const DEFAULT_POLL_INTERVAL_MS = 5_000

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

function respAsString(
  val: RespValue | undefined,
  dec: Utf8Decoder,
): string | undefined {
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

function parseStrictPortStr(raw: string): number | undefined {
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
  if (value < 1 || value > 65535) {
    return undefined
  }
  return value
}

function respAsPort(
  val: RespValue | undefined,
  dec: Utf8Decoder,
): number | undefined {
  if (val === undefined) {
    return undefined
  }
  if (val.kind === 'integer') {
    return val.value >= 1 && val.value <= 65535 ? val.value : undefined
  }
  const str = respAsString(val, dec)
  if (str === undefined) {
    return undefined
  }
  return parseStrictPortStr(str)
}

function isReplicaHealthy(info: ReadonlyMap<string, string>): boolean {
  const linkStatus = info.get('master-link-status')
  if (linkStatus !== 'ok') {
    return false
  }
  const flagsRaw = info.get('flags')
  if (flagsRaw !== undefined && flagsRaw.length > 0) {
    const parts = flagsRaw.split(',')
    for (let i = 0; i < parts.length; i += 1) {
      const flag = parts[i]?.trim()
      if (
        flag === 's_down' ||
        flag === 'o_down' ||
        flag === 'disconnected'
      ) {
        return false
      }
    }
  }
  return true
}

function extractFirstWhitespaceToken(payload: string): string {
  const len = payload.length
  let start = 0
  while (start < len) {
    const ch = payload.charCodeAt(start)
    if (ch === 0x20 || ch === 0x09 || ch === 0x0d || ch === 0x0a) {
      start += 1
    } else {
      break
    }
  }
  let end = start
  while (end < len) {
    const ch = payload.charCodeAt(end)
    if (ch === 0x20 || ch === 0x09 || ch === 0x0d || ch === 0x0a) {
      break
    }
    end += 1
  }
  return payload.slice(start, end)
}

class SentinelMasterTransport implements CommandTransport {
  private readonly owner: RedisSentinelClient

  constructor(owner: RedisSentinelClient) {
    this.owner = owner
  }

  async sendRaw(
    args: readonly RespArg[],
    opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isBlocking?: boolean
      readonly isMulti?: boolean
    },
  ): Promise<RespReply> {
    const master = await this.owner.ensureMasterClient()
    return master.connection.sendRaw(args, opts)
  }

  async sendBatch(
    commands: readonly (readonly RespArg[])[],
    opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isMulti?: boolean
    },
  ): Promise<readonly RespReply[]> {
    const master = await this.owner.ensureMasterClient()
    return master.connection.sendBatch(commands, opts)
  }

  hasLoadedScript(sha: string): boolean {
    const master = this.owner.peekMasterClient()
    return master !== undefined ? master.connection.hasLoadedScript(sha) : false
  }

  markScriptLoaded(sha: string): void {
    const master = this.owner.peekMasterClient()
    if (master !== undefined) {
      master.connection.markScriptLoaded(sha)
    }
  }
}

export class RedisSentinelClient extends RedisCommandsBase {
  private readonly cfg: RedisSentinelConfig
  private readonly sentinels: readonly SentinelNodeConfig[]
  private readonly masterName: string
  private readonly readPreference: SentinelReadPreference
  private readonly failoverRetryAttempts: number
  private readonly failoverRetryDelayMs: number
  private readonly pollIntervalMs: number
  private readonly watchEvents: boolean
  private readonly masterTransport: SentinelMasterTransport

  private sentinelIdx = 0
  private replicaRrIdx = 0
  private masterClient: RedisClient | undefined = undefined
  private masterAddr: HostPort | undefined = undefined
  private replicas: ReplicaEntry[] = []
  private watcher: RedisSubscriber | undefined = undefined
  private watcherUnsub: (() => void) | undefined = undefined
  private pollTimer: ReturnType<typeof setTimeout> | undefined = undefined
  private refreshInFlight: Promise<void> | undefined = undefined
  private closing = false
  private closePromise: Promise<void> | undefined = undefined

  constructor(config: RedisSentinelConfig) {
    super()
    if (config.sentinels.length === 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        'Sentinel configuration requires at least one sentinel node',
      )
    }
    if (config.masterName.trim().length === 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        'Sentinel configuration requires a non-empty masterName',
      )
    }
    for (let i = 0; i < config.sentinels.length; i += 1) {
      const s = config.sentinels[i]
      if (s === undefined) {
        continue
      }
      if (s.host.length === 0) {
        throw new RedisConnectionError(
          ERR_INVALID_CONFIG,
          `Invalid sentinel host at index ${i}: host must not be empty`,
        )
      }
      if (!Number.isInteger(s.port) || s.port < 1 || s.port > 65535) {
        throw new RedisConnectionError(
          ERR_INVALID_CONFIG,
          `Invalid sentinel port at index ${i}: ${s.port}`,
        )
      }
    }

    const failoverRetryAttempts =
      config.failoverRetryAttempts ?? DEFAULT_FAILOVER_RETRY_ATTEMPTS
    const failoverRetryDelayMs =
      config.failoverRetryDelayMs ?? DEFAULT_FAILOVER_RETRY_DELAY_MS
    const pollIntervalMs = config.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS

    if (!Number.isInteger(failoverRetryAttempts) || failoverRetryAttempts < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid failoverRetryAttempts: ${failoverRetryAttempts}`,
      )
    }
    if (!Number.isInteger(failoverRetryDelayMs) || failoverRetryDelayMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid failoverRetryDelayMs: ${failoverRetryDelayMs}`,
      )
    }
    if (!Number.isInteger(pollIntervalMs) || pollIntervalMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid pollIntervalMs: ${pollIntervalMs}`,
      )
    }

    this.cfg = config
    this.sentinels = config.sentinels.slice()
    this.masterName = config.masterName
    this.readPreference = config.readPreference ?? 'master'
    this.failoverRetryAttempts = failoverRetryAttempts
    this.failoverRetryDelayMs = failoverRetryDelayMs
    this.pollIntervalMs = pollIntervalMs
    this.watchEvents = config.watchEvents ?? true
    this.masterTransport = new SentinelMasterTransport(this)
  }

  getMasterAddress(): HostPort | undefined {
    return this.masterAddr
  }

  getReplicaAddresses(): readonly HostPort[] {
    const out: HostPort[] = []
    for (let i = 0; i < this.replicas.length; i += 1) {
      const rep = this.replicas[i]
      if (rep !== undefined) {
        out.push(rep.address)
      }
    }
    return out
  }

  peekMasterClient(): RedisClient | undefined {
    return this.masterClient
  }

  async ensureMasterClient(): Promise<RedisClient> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Sentinel client is closed',
      )
    }
    if (this.masterClient === undefined || this.masterClient.status === 'closed') {
      await this.refreshTopology()
    }
    if (this.masterClient === undefined) {
      throw new RedisClusterError(
        ERR_SENTINEL_NO_MASTER,
        `No verified master available for Sentinel group "${this.masterName}"`,
      )
    }
    return this.masterClient
  }

  async connect(signal?: AbortSignal): Promise<void> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Sentinel client is closed',
      )
    }
    if (signal?.aborted) {
      throw new RedisConnectionError(
        ERR_CONNECTION_CLOSED,
        'Sentinel connect aborted',
      )
    }
    await this.refreshTopology()
    if (this.closing) {
      return
    }
    if (this.watchEvents) {
      const started = await this.startWatcher()
      if (!started) {
        this.schedulePollTimer()
      }
    } else {
      this.schedulePollTimer()
    }
  }

  refreshTopology(): Promise<void> {
    if (this.closing) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          'Sentinel client is closed',
        ),
      )
    }
    if (this.refreshInFlight !== undefined) {
      return this.refreshInFlight
    }
    const p = this.discoverMaster().finally(() => {
      if (this.refreshInFlight === p) {
        this.refreshInFlight = undefined
      }
    })
    this.refreshInFlight = p
    return p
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
    this.clearPollTimer()
    this.stopWatcherImmediate()
    if (this.masterClient !== undefined) {
      this.masterClient.disconnect()
      this.masterClient = undefined
    }
    this.masterAddr = undefined
    for (let i = 0; i < this.replicas.length; i += 1) {
      const rep = this.replicas[i]
      if (rep !== undefined) {
        rep.client.disconnect()
      }
    }
    this.replicas = []
    if (this.closePromise === undefined) {
      this.closePromise = Promise.resolve()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  pipeline(): RedisPipeline {
    return new RedisPipeline(this.masterTransport)
  }

  multi(): RedisMulti {
    return new RedisMulti(this.masterTransport)
  }

  async runScript<T>(
    script: RedisScript<T>,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<T> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Sentinel client is closed',
      )
    }
    if (this.masterClient === undefined) {
      await this.refreshTopology()
    }
    if (script.access === 'read') {
      if (this.readPreference === 'replica') {
        const rep = this.pickHealthyReplica()
        if (rep === undefined) {
          throw new RedisClusterError(
            ERR_NO_HEALTHY_NODE,
            `No healthy replica available for Sentinel group "${this.masterName}"`,
          )
        }
        return executeScript(
          rep.client.connection,
          script,
          keys,
          args,
          opts,
          this.textDec,
          this.textEnc,
        )
      }
      if (this.readPreference === 'prefer-replica') {
        const rep = this.pickHealthyReplica()
        if (rep !== undefined) {
          try {
            return await executeScript(
              rep.client.connection,
              script,
              keys,
              args,
              opts,
              this.textDec,
              this.textEnc,
            )
          } catch (err: unknown) {
            if (err instanceof RedisConnectionError) {
              void this.refreshTopology().catch(swallowError)
            } else {
              throw err
            }
          }
        }
      }
    }
    return executeScript(
      this.masterTransport,
      script,
      keys,
      args,
      opts,
      this.textDec,
      this.textEnc,
    )
  }

  override async raw(name: string, ...args: RespArg[]): Promise<RespValue> {
    const reply = await this.executeOnMasterWithFailover([name, ...args])
    return reply.value
  }

  override async rawWithAttrs(
    name: string,
    ...args: RespArg[]
  ): Promise<RespReply> {
    return this.executeOnMasterWithFailover([name, ...args])
  }

  protected override async dispatchSpec(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    if (this.closing) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'Sentinel client is closed',
      )
    }
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} is not allowed on multiplexed RedisSentinelClient`,
      )
    }

    if (this.masterClient === undefined) {
      await this.refreshTopology()
    }

    if (spec.access === 'read') {
      if (this.readPreference === 'replica') {
        const rep = this.pickHealthyReplica()
        if (rep === undefined) {
          throw new RedisClusterError(
            ERR_NO_HEALTHY_NODE,
            `No healthy replica available for Sentinel group "${this.masterName}"`,
          )
        }
        const reply = await rep.client.connection.sendRaw(spec.args, opts)
        return reply.value
      }

      if (this.readPreference === 'prefer-replica') {
        const rep = this.pickHealthyReplica()
        if (rep !== undefined) {
          try {
            const reply = await rep.client.connection.sendRaw(spec.args, opts)
            return reply.value
          } catch (err: unknown) {
            if (err instanceof RedisConnectionError) {
              void this.refreshTopology().catch(swallowError)
            } else {
              throw err
            }
          }
        }
      }
    }

    const reply = await this.executeOnMasterWithFailover(spec.args, opts)
    return reply.value
  }

  private async executeOnMasterWithFailover(
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespReply> {
    for (let attempt = 0; attempt <= this.failoverRetryAttempts; attempt += 1) {
      const master = await this.ensureMasterClient()
      try {
        const reply = await master.connection.sendRaw(args, opts)
        if (
          reply.value.kind === 'error' &&
          reply.value.prefix === 'READONLY'
        ) {
          this.invalidateMaster(master)
          if (attempt < this.failoverRetryAttempts) {
            await waitDelay(this.failoverRetryDelayMs)
            await this.refreshTopology()
            continue
          }
        }
        return reply
      } catch (err: unknown) {
        if (
          err instanceof RedisConnectionError &&
          (err.code === ERR_CONNECTION_CLOSED ||
            err.code === ERR_CLIENT_CLOSED) &&
          !this.closing &&
          attempt < this.failoverRetryAttempts
        ) {
          this.invalidateMaster(master)
          await waitDelay(this.failoverRetryDelayMs)
          await this.refreshTopology()
          continue
        }
        throw err
      }
    }

    throw new RedisClusterError(
      ERR_SENTINEL_NO_MASTER,
      `Failed to execute command on Sentinel master "${this.masterName}" after failover retries`,
    )
  }

  private invalidateMaster(stale: RedisClient): void {
    if (this.masterClient === stale) {
      this.masterClient = undefined
      this.masterAddr = undefined
    }
    stale.disconnect()
  }

  private pickHealthyReplica(): ReplicaEntry | undefined {
    const count = this.replicas.length
    if (count === 0) {
      return undefined
    }
    for (let i = 0; i < count; i += 1) {
      const idx = (this.replicaRrIdx + i) % count
      const entry = this.replicas[idx]
      if (entry !== undefined && entry.client.status !== 'closed') {
        this.replicaRrIdx = (idx + 1) % count
        return entry
      }
    }
    return undefined
  }

  private buildSentinelClientConfig(node: SentinelNodeConfig): RedisConfig {
    return {
      host: node.host,
      port: node.port,
      ...(this.cfg.sentinelUsername !== undefined
        ? { username: this.cfg.sentinelUsername }
        : {}),
      ...(this.cfg.sentinelPassword !== undefined
        ? { password: this.cfg.sentinelPassword }
        : {}),
      ...(this.cfg.sentinelTls !== undefined
        ? { tls: this.cfg.sentinelTls }
        : {}),
      protocol: this.cfg.protocol ?? 3,
      allowResp2Fallback: true,
      ...(this.cfg.connectTimeoutMs !== undefined
        ? { connectTimeoutMs: this.cfg.connectTimeoutMs }
        : {}),
      ...(this.cfg.commandTimeoutMs !== undefined
        ? { commandTimeoutMs: this.cfg.commandTimeoutMs }
        : {}),
      reconnect: false,
      offlineQueue: false,
    }
  }

  private buildDataClientConfig(
    addr: HostPort,
    readOnly: boolean,
  ): RedisConfig {
    return {
      host: addr.host,
      port: addr.port,
      ...(this.cfg.username !== undefined
        ? { username: this.cfg.username }
        : {}),
      ...(this.cfg.password !== undefined
        ? { password: this.cfg.password }
        : {}),
      ...(this.cfg.db !== undefined ? { db: this.cfg.db } : {}),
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

  private async discoverMaster(): Promise<void> {
    const count = this.sentinels.length
    const startIdx = this.sentinelIdx
    let lastErr: Error | undefined

    for (let offset = 0; offset < count; offset += 1) {
      const idx = (startIdx + offset) % count
      const sentinelNode = this.sentinels[idx]
      if (sentinelNode === undefined) {
        continue
      }

      const sentinelClient = new RedisClient(
        this.buildSentinelClientConfig(sentinelNode),
        this.cfg.connector !== undefined
          ? { connector: this.cfg.connector }
          : undefined,
      )

      try {
        await sentinelClient.connect()
        const addrReply = await sentinelClient.raw(
          'SENTINEL',
          'get-master-addr-by-name',
          this.masterName,
        )
        if (addrReply.kind !== 'array' || addrReply.items.length < 2) {
          continue
        }
        const rawHost = respAsString(addrReply.items[0], this.textDec)
        const rawPort = respAsPort(addrReply.items[1], this.textDec)
        if (
          rawHost === undefined ||
          rawHost.length === 0 ||
          rawPort === undefined
        ) {
          continue
        }

        const mapped = applyNatMap(rawHost, rawPort, this.cfg.natMap)
        const candidate = new RedisClient(
          this.buildDataClientConfig(mapped, false),
          this.cfg.connector !== undefined
            ? { connector: this.cfg.connector }
            : undefined,
        )

        let verified = false
        try {
          await candidate.connect()
          const role = await candidate.exec(roleSpec())
          if (role.kind === 'master') {
            verified = true
          }
        } catch (err: unknown) {
          lastErr = err instanceof Error ? err : new Error(String(err))
        }

        if (!verified) {
          candidate.disconnect()
          continue
        }

        const mappedKey = formatHostPortKey(mapped.host, mapped.port)
        const currentKey =
          this.masterAddr !== undefined
            ? formatHostPortKey(this.masterAddr.host, this.masterAddr.port)
            : undefined

        if (
          this.masterClient !== undefined &&
          currentKey === mappedKey &&
          this.masterClient.status === 'ready'
        ) {
          candidate.disconnect()
        } else {
          const oldMaster = this.masterClient
          this.masterClient = candidate
          this.masterAddr = mapped
          if (oldMaster !== undefined) {
            void oldMaster.close().catch(swallowError)
          }
        }

        this.sentinelIdx = (idx + 1) % count
        await this.discoverReplicasFromSentinel(sentinelClient)
        return
      } catch (err: unknown) {
        lastErr = err instanceof Error ? err : new Error(String(err))
      } finally {
        void sentinelClient.close().catch(swallowError)
      }
    }

    throw new RedisClusterError(
      ERR_SENTINEL_NO_MASTER,
      `No Sentinel returned a verified master for "${this.masterName}"`,
      undefined,
      count,
      lastErr !== undefined ? { cause: lastErr } : undefined,
    )
  }

  private async discoverReplicasFromSentinel(
    sentinelClient: RedisClient,
  ): Promise<void> {
    let reply: RespValue
    try {
      reply = await sentinelClient.raw('SENTINEL', 'replicas', this.masterName)
      if (reply.kind === 'error') {
        reply = await sentinelClient.raw('SENTINEL', 'slaves', this.masterName)
      }
    } catch {
      return
    }

    if (reply.kind !== 'array') {
      return
    }

    const desired = new Map<string, HostPort>()
    for (let i = 0; i < reply.items.length; i += 1) {
      const item = reply.items[i]
      if (item === undefined) {
        continue
      }
      let fields: Map<string, string>
      try {
        fields = decodeStringMap(item, this.textDec)
      } catch {
        continue
      }
      if (!isReplicaHealthy(fields)) {
        continue
      }
      const ip = fields.get('ip')
      const portStr = fields.get('port')
      if (ip === undefined || ip.length === 0 || portStr === undefined) {
        continue
      }
      const port = parseStrictPortStr(portStr)
      if (port === undefined) {
        continue
      }
      const mapped = applyNatMap(ip, port, this.cfg.natMap)
      const key = formatHostPortKey(mapped.host, mapped.port)
      desired.set(key, mapped)
    }

    const existingByKey = new Map<string, ReplicaEntry>()
    for (let i = 0; i < this.replicas.length; i += 1) {
      const entry = this.replicas[i]
      if (entry !== undefined) {
        existingByKey.set(entry.addressKey, entry)
      }
    }

    const nextReplicas: ReplicaEntry[] = []
    const toConnect: { readonly key: string; readonly addr: HostPort }[] = []

    desired.forEach((addr, key) => {
      const existing = existingByKey.get(key)
      if (existing !== undefined && existing.client.status !== 'closed') {
        nextReplicas.push(existing)
        existingByKey.delete(key)
      } else {
        toConnect.push({ key, addr })
      }
    })

    // Close removed replicas
    existingByKey.forEach((removed) => {
      void removed.client.close().catch(swallowError)
    })

    for (let i = 0; i < toConnect.length; i += 1) {
      const item = toConnect[i]
      if (item === undefined) {
        continue
      }
      const client = new RedisClient(
        this.buildDataClientConfig(item.addr, false),
        this.cfg.connector !== undefined
          ? { connector: this.cfg.connector }
          : undefined,
      )
      try {
        await client.connect()
        nextReplicas.push({
          address: item.addr,
          addressKey: item.key,
          client,
        })
      } catch {
        client.disconnect()
      }
    }

    this.replicas = nextReplicas
    if (this.replicas.length > 0) {
      this.replicaRrIdx = this.replicaRrIdx % this.replicas.length
    } else {
      this.replicaRrIdx = 0
    }
  }

  private async startWatcher(): Promise<boolean> {
    if (this.closing || this.watcher !== undefined) {
      return this.watcher !== undefined
    }
    const count = this.sentinels.length
    for (let offset = 0; offset < count; offset += 1) {
      const idx = (this.sentinelIdx + offset) % count
      const node = this.sentinels[idx]
      if (node === undefined) {
        continue
      }
      let sub: RedisSubscriber | undefined = undefined
      const onWatcherDisconnect = (): void => {
        if (this.closing || sub === undefined || this.watcher !== sub) {
          return
        }
        this.stopWatcherImmediate()
        this.schedulePollTimer()
      }
      sub = new RedisSubscriber(this.buildSentinelClientConfig(node), {
        ...(this.cfg.connector !== undefined
          ? { connector: this.cfg.connector }
          : {}),
        onDisconnect: onWatcherDisconnect,
      })
      try {
        await sub.connect()
        await sub.subscribe('+switch-master', '+sdown', '-sdown', '+reboot')
        if (this.closing) {
          sub.disconnect()
          return false
        }
        if (sub.status === 'closed') {
          sub.disconnect()
          continue
        }
        this.watcher = sub
        this.watcherUnsub = sub.onMessage((msg: PubSubMessage): void => {
          this.handleSentinelEvent(msg)
        })
        this.clearPollTimer()
        return true
      } catch {
        sub.disconnect()
      }
    }
    return false
  }

  private handleSentinelEvent(msg: PubSubMessage): void {
    if (this.closing || msg.kind !== 'message') {
      return
    }
    if (msg.channel === '+switch-master') {
      const switchedName = extractFirstWhitespaceToken(msg.payload)
      if (switchedName !== this.masterName) {
        return
      }
      void this.refreshTopology().catch(swallowError)
      return
    }
    if (
      msg.channel === '+sdown' ||
      msg.channel === '-sdown' ||
      msg.channel === '+reboot'
    ) {
      void this.refreshTopology().catch(swallowError)
    }
  }

  private schedulePollTimer(): void {
    if (
      this.closing ||
      this.pollIntervalMs <= 0 ||
      this.pollTimer !== undefined
    ) {
      return
    }
    const timer = setTimeout(() => {
      this.pollTimer = undefined
      void this.runPollTick()
    }, this.pollIntervalMs)
    timer.unref()
    this.pollTimer = timer
  }

  private clearPollTimer(): void {
    if (this.pollTimer !== undefined) {
      clearTimeout(this.pollTimer)
      this.pollTimer = undefined
    }
  }

  private async runPollTick(): Promise<void> {
    if (this.closing) {
      return
    }
    try {
      await this.refreshTopology()
    } catch {
      // Keep polling on transient failures.
    }
    if (this.closing) {
      return
    }
    if (this.watchEvents) {
      if (this.watcher !== undefined && this.watcher.status === 'closed') {
        this.stopWatcherImmediate()
      }
      if (this.watcher === undefined) {
        const started = await this.startWatcher()
        if (started) {
          return
        }
      }
    }
    this.schedulePollTimer()
  }

  private stopWatcherImmediate(): void {
    if (this.watcherUnsub !== undefined) {
      this.watcherUnsub()
      this.watcherUnsub = undefined
    }
    if (this.watcher !== undefined) {
      this.watcher.disconnect()
      this.watcher = undefined
    }
  }

  private async performClose(): Promise<void> {
    this.clearPollTimer()
    if (this.watcherUnsub !== undefined) {
      this.watcherUnsub()
      this.watcherUnsub = undefined
    }
    const closePromises: Promise<void>[] = []
    if (this.watcher !== undefined) {
      const w = this.watcher
      this.watcher = undefined
      closePromises.push(w.close().catch(swallowError))
    }
    if (this.masterClient !== undefined) {
      const m = this.masterClient
      this.masterClient = undefined
      closePromises.push(m.close().catch(swallowError))
    }
    this.masterAddr = undefined
    const reps = this.replicas
    this.replicas = []
    for (let i = 0; i < reps.length; i += 1) {
      const rep = reps[i]
      if (rep !== undefined) {
        closePromises.push(rep.client.close().catch(swallowError))
      }
    }
    await Promise.all(closePromises)
  }
}

export function createSentinelClient(
  config: RedisSentinelConfig,
): RedisSentinelClient {
  return new RedisSentinelClient(config)
}
