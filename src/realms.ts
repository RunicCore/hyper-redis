import type { Shared } from '@hyperts/threads'
import { RedisClient } from './client/client.ts'
import {
  RedisCluster,
  type ClusterScaleReads,
  type RedisClusterConfig,
} from './cluster/cluster.ts'
import type { RedisConfig, RedisTlsOptions } from './config.ts'
import {
  ERR_CLIENT_CLOSED,
  ERR_INVALID_CONFIG,
  RedisConnectionError,
} from './errors.ts'
import { parseHostPort, type HostPort } from './nat.ts'
import {
  RedisSentinelClient,
  type RedisSentinelConfig,
  type SentinelNodeConfig,
  type SentinelReadPreference,
} from './sentinel/sentinel.ts'

export interface RealmRedisConfig {
  readonly url?: string | undefined
  readonly host?: string | undefined
  readonly port?: number | undefined
  readonly path?: string | undefined
  readonly tls?: boolean | undefined
  readonly tlsCa?: string | undefined
  readonly tlsCert?: string | undefined
  readonly tlsKey?: string | undefined
  readonly tlsServername?: string | undefined
  readonly tlsRejectUnauthorized?: boolean | undefined
  readonly username?: string | undefined
  readonly password?: string | undefined
  readonly db?: number | undefined
  readonly clientName?: string | undefined
  readonly protocol?: 2 | 3 | undefined
  readonly allowResp2Fallback?: boolean | undefined
  readonly connectTimeoutMs?: number | undefined
  readonly commandTimeoutMs?: number | undefined
  readonly readOnly?: boolean | undefined
  readonly offlineQueue?: boolean | undefined
  readonly maxOfflineQueue?: number | undefined
  readonly autoPipelining?: boolean | undefined
  readonly reconnect?: boolean | undefined
  readonly maxReconnectAttempts?: number | undefined
  readonly drainTimeoutMs?: number | undefined
}

export interface RealmRedisSentinelConfig {
  readonly sentinels: readonly {
    readonly host: string
    readonly port: number
  }[]
  readonly masterName: string
  readonly readPreference?: SentinelReadPreference | undefined
  readonly sentinelUsername?: string | undefined
  readonly sentinelPassword?: string | undefined
  readonly sentinelTls?: boolean | undefined
  readonly sentinelTlsCa?: string | undefined
  readonly sentinelTlsCert?: string | undefined
  readonly sentinelTlsKey?: string | undefined
  readonly sentinelTlsServername?: string | undefined
  readonly sentinelTlsRejectUnauthorized?: boolean | undefined
  readonly username?: string | undefined
  readonly password?: string | undefined
  readonly db?: number | undefined
  readonly clientName?: string | undefined
  readonly tls?: boolean | undefined
  readonly tlsCa?: string | undefined
  readonly tlsCert?: string | undefined
  readonly tlsKey?: string | undefined
  readonly tlsServername?: string | undefined
  readonly tlsRejectUnauthorized?: boolean | undefined
  readonly protocol?: 2 | 3 | undefined
  readonly allowResp2Fallback?: boolean | undefined
  readonly connectTimeoutMs?: number | undefined
  readonly commandTimeoutMs?: number | undefined
  readonly natMap?: readonly (readonly [string, string])[] | undefined
  readonly failoverRetryAttempts?: number | undefined
  readonly failoverRetryDelayMs?: number | undefined
  readonly pollIntervalMs?: number | undefined
  readonly watchEvents?: boolean | undefined
}

export interface RealmRedisClusterConfig {
  readonly rootNodes: readonly {
    readonly host: string
    readonly port: number
  }[]
  readonly scaleReads?: ClusterScaleReads | undefined
  readonly maxRedirections?: number | undefined
  readonly minRefreshIntervalMs?: number | undefined
  readonly retryDelayMs?: number | undefined
  readonly natMap?: readonly (readonly [string, string])[] | undefined
  readonly username?: string | undefined
  readonly password?: string | undefined
  readonly clientName?: string | undefined
  readonly tls?: boolean | undefined
  readonly tlsCa?: string | undefined
  readonly tlsCert?: string | undefined
  readonly tlsKey?: string | undefined
  readonly tlsServername?: string | undefined
  readonly tlsRejectUnauthorized?: boolean | undefined
  readonly protocol?: 2 | 3 | undefined
  readonly allowResp2Fallback?: boolean | undefined
  readonly connectTimeoutMs?: number | undefined
  readonly commandTimeoutMs?: number | undefined
}

function buildTlsOption(
  tls: boolean | undefined,
  ca: string | undefined,
  cert: string | undefined,
  key: string | undefined,
  servername: string | undefined,
  rejectUnauthorized: boolean | undefined,
): boolean | RedisTlsOptions | undefined {
  if (tls === false) {
    return false
  }
  const hasTlsOpts =
    ca !== undefined ||
    cert !== undefined ||
    key !== undefined ||
    servername !== undefined ||
    rejectUnauthorized !== undefined
  if (hasTlsOpts) {
    return {
      ...(ca !== undefined ? { ca } : {}),
      ...(cert !== undefined ? { cert } : {}),
      ...(key !== undefined ? { key } : {}),
      ...(servername !== undefined ? { servername } : {}),
      ...(rejectUnauthorized !== undefined ? { rejectUnauthorized } : {}),
    }
  }
  if (tls === true) {
    return true
  }
  return undefined
}

function buildNatMap(
  entries: readonly (readonly [string, string])[] | undefined,
): ReadonlyMap<string, HostPort> | undefined {
  if (entries === undefined) {
    return undefined
  }
  const map = new Map<string, HostPort>()
  for (const entry of entries) {
    const fromKey = entry[0]
    const toRaw = entry[1]
    const parsed = parseHostPort(toRaw, '')
    if (parsed === undefined) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid natMap target "${toRaw}" for "${fromKey}"`,
      )
    }
    map.set(fromKey, parsed)
  }
  return map
}

export function realmConfigToRedisConfig(
  cfg: Shared<RealmRedisConfig> | RealmRedisConfig,
): RedisConfig {
  const tls = buildTlsOption(
    cfg.tls,
    cfg.tlsCa,
    cfg.tlsCert,
    cfg.tlsKey,
    cfg.tlsServername,
    cfg.tlsRejectUnauthorized,
  )

  return {
    ...(cfg.url !== undefined ? { url: cfg.url } : {}),
    ...(cfg.host !== undefined ? { host: cfg.host } : {}),
    ...(cfg.port !== undefined ? { port: cfg.port } : {}),
    ...(cfg.path !== undefined ? { path: cfg.path } : {}),
    ...(tls !== undefined ? { tls } : {}),
    ...(cfg.username !== undefined ? { username: cfg.username } : {}),
    ...(cfg.password !== undefined ? { password: cfg.password } : {}),
    ...(cfg.db !== undefined ? { db: cfg.db } : {}),
    ...(cfg.clientName !== undefined ? { clientName: cfg.clientName } : {}),
    ...(cfg.protocol !== undefined ? { protocol: cfg.protocol } : {}),
    ...(cfg.allowResp2Fallback !== undefined
      ? { allowResp2Fallback: cfg.allowResp2Fallback }
      : {}),
    ...(cfg.connectTimeoutMs !== undefined
      ? { connectTimeoutMs: cfg.connectTimeoutMs }
      : {}),
    ...(cfg.commandTimeoutMs !== undefined
      ? { commandTimeoutMs: cfg.commandTimeoutMs }
      : {}),
    ...(cfg.readOnly !== undefined ? { readOnly: cfg.readOnly } : {}),
    ...(cfg.offlineQueue !== undefined
      ? { offlineQueue: cfg.offlineQueue }
      : {}),
    ...(cfg.maxOfflineQueue !== undefined
      ? { maxOfflineQueue: cfg.maxOfflineQueue }
      : {}),
    ...(cfg.autoPipelining !== undefined
      ? { autoPipelining: cfg.autoPipelining }
      : {}),
    ...(cfg.reconnect !== undefined ? { reconnect: cfg.reconnect } : {}),
    ...(cfg.maxReconnectAttempts !== undefined
      ? { maxReconnectAttempts: cfg.maxReconnectAttempts }
      : {}),
    ...(cfg.drainTimeoutMs !== undefined
      ? { drainTimeoutMs: cfg.drainTimeoutMs }
      : {}),
  }
}

export function realmSentinelConfigToSentinelConfig(
  cfg: Shared<RealmRedisSentinelConfig> | RealmRedisSentinelConfig,
): RedisSentinelConfig {
  const sentinels: SentinelNodeConfig[] = []
  for (const node of cfg.sentinels) {
    sentinels.push({ host: node.host, port: node.port })
  }

  const tls = buildTlsOption(
    cfg.tls,
    cfg.tlsCa,
    cfg.tlsCert,
    cfg.tlsKey,
    cfg.tlsServername,
    cfg.tlsRejectUnauthorized,
  )
  const sentinelTls = buildTlsOption(
    cfg.sentinelTls,
    cfg.sentinelTlsCa,
    cfg.sentinelTlsCert,
    cfg.sentinelTlsKey,
    cfg.sentinelTlsServername,
    cfg.sentinelTlsRejectUnauthorized,
  )
  const natMap = buildNatMap(cfg.natMap)

  return {
    sentinels,
    masterName: cfg.masterName,
    ...(cfg.readPreference !== undefined
      ? { readPreference: cfg.readPreference }
      : {}),
    ...(cfg.sentinelUsername !== undefined
      ? { sentinelUsername: cfg.sentinelUsername }
      : {}),
    ...(cfg.sentinelPassword !== undefined
      ? { sentinelPassword: cfg.sentinelPassword }
      : {}),
    ...(sentinelTls !== undefined ? { sentinelTls } : {}),
    ...(cfg.username !== undefined ? { username: cfg.username } : {}),
    ...(cfg.password !== undefined ? { password: cfg.password } : {}),
    ...(cfg.db !== undefined ? { db: cfg.db } : {}),
    ...(cfg.clientName !== undefined ? { clientName: cfg.clientName } : {}),
    ...(tls !== undefined ? { tls } : {}),
    ...(cfg.protocol !== undefined ? { protocol: cfg.protocol } : {}),
    ...(cfg.allowResp2Fallback !== undefined
      ? { allowResp2Fallback: cfg.allowResp2Fallback }
      : {}),
    ...(cfg.connectTimeoutMs !== undefined
      ? { connectTimeoutMs: cfg.connectTimeoutMs }
      : {}),
    ...(cfg.commandTimeoutMs !== undefined
      ? { commandTimeoutMs: cfg.commandTimeoutMs }
      : {}),
    ...(natMap !== undefined ? { natMap } : {}),
    ...(cfg.failoverRetryAttempts !== undefined
      ? { failoverRetryAttempts: cfg.failoverRetryAttempts }
      : {}),
    ...(cfg.failoverRetryDelayMs !== undefined
      ? { failoverRetryDelayMs: cfg.failoverRetryDelayMs }
      : {}),
    ...(cfg.pollIntervalMs !== undefined
      ? { pollIntervalMs: cfg.pollIntervalMs }
      : {}),
    ...(cfg.watchEvents !== undefined ? { watchEvents: cfg.watchEvents } : {}),
  }
}

export function realmClusterConfigToClusterConfig(
  cfg: Shared<RealmRedisClusterConfig> | RealmRedisClusterConfig,
): RedisClusterConfig {
  const rootNodes: HostPort[] = []
  for (const node of cfg.rootNodes) {
    rootNodes.push({ host: node.host, port: node.port })
  }

  const tls = buildTlsOption(
    cfg.tls,
    cfg.tlsCa,
    cfg.tlsCert,
    cfg.tlsKey,
    cfg.tlsServername,
    cfg.tlsRejectUnauthorized,
  )
  const natMap = buildNatMap(cfg.natMap)

  return {
    rootNodes,
    ...(cfg.scaleReads !== undefined ? { scaleReads: cfg.scaleReads } : {}),
    ...(cfg.maxRedirections !== undefined
      ? { maxRedirections: cfg.maxRedirections }
      : {}),
    ...(cfg.minRefreshIntervalMs !== undefined
      ? { minRefreshIntervalMs: cfg.minRefreshIntervalMs }
      : {}),
    ...(cfg.retryDelayMs !== undefined
      ? { retryDelayMs: cfg.retryDelayMs }
      : {}),
    ...(natMap !== undefined ? { natMap } : {}),
    ...(cfg.username !== undefined ? { username: cfg.username } : {}),
    ...(cfg.password !== undefined ? { password: cfg.password } : {}),
    ...(cfg.clientName !== undefined ? { clientName: cfg.clientName } : {}),
    ...(tls !== undefined ? { tls } : {}),
    ...(cfg.protocol !== undefined ? { protocol: cfg.protocol } : {}),
    ...(cfg.allowResp2Fallback !== undefined
      ? { allowResp2Fallback: cfg.allowResp2Fallback }
      : {}),
    ...(cfg.connectTimeoutMs !== undefined
      ? { connectTimeoutMs: cfg.connectTimeoutMs }
      : {}),
    ...(cfg.commandTimeoutMs !== undefined
      ? { commandTimeoutMs: cfg.commandTimeoutMs }
      : {}),
  }
}

export class RedisRealmHandle {
  private readonly cfg: Shared<RealmRedisConfig>
  private instance: RedisClient | undefined = undefined
  private closed = false

  constructor(cfg: Shared<RealmRedisConfig>) {
    this.cfg = cfg
  }

  client(): RedisClient {
    if (this.closed) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'RedisRealmHandle is closed',
      )
    }
    if (this.instance === undefined) {
      this.instance = new RedisClient(realmConfigToRedisConfig(this.cfg))
    }
    return this.instance
  }

  get isClosed(): boolean {
    return this.closed
  }

  async close(): Promise<void> {
    this.closed = true
    const current = this.instance
    this.instance = undefined
    if (current !== undefined) {
      await current.close()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }
}

export class RedisSentinelRealmHandle {
  private readonly cfg: Shared<RealmRedisSentinelConfig>
  private instance: RedisSentinelClient | undefined = undefined
  private closed = false

  constructor(cfg: Shared<RealmRedisSentinelConfig>) {
    this.cfg = cfg
  }

  client(): RedisSentinelClient {
    if (this.closed) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'RedisSentinelRealmHandle is closed',
      )
    }
    if (this.instance === undefined) {
      this.instance = new RedisSentinelClient(
        realmSentinelConfigToSentinelConfig(this.cfg),
      )
    }
    return this.instance
  }

  get isClosed(): boolean {
    return this.closed
  }

  async close(): Promise<void> {
    this.closed = true
    const current = this.instance
    this.instance = undefined
    if (current !== undefined) {
      await current.close()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }
}

export class RedisClusterRealmHandle {
  private readonly cfg: Shared<RealmRedisClusterConfig>
  private instance: RedisCluster | undefined = undefined
  private closed = false

  constructor(cfg: Shared<RealmRedisClusterConfig>) {
    this.cfg = cfg
  }

  cluster(): RedisCluster {
    if (this.closed) {
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        'RedisClusterRealmHandle is closed',
      )
    }
    if (this.instance === undefined) {
      this.instance = new RedisCluster(
        realmClusterConfigToClusterConfig(this.cfg),
      )
    }
    return this.instance
  }

  get isClosed(): boolean {
    return this.closed
  }

  async close(): Promise<void> {
    this.closed = true
    const current = this.instance
    this.instance = undefined
    if (current !== undefined) {
      await current.close()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }
}
