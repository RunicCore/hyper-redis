import type { Shared } from '@hyperts/threads'
import { RedisClient } from './client/client.ts'
import {
  RedisCluster,
  type ClusterScaleReads,
  type RedisClusterConfig,
} from './cluster/cluster.ts'
import type { RedisConfig, RedisTlsOptions } from './config.ts'
import { ERR_CLIENT_CLOSED, RedisConnectionError } from './errors.ts'
import type { HostPort } from './nat.ts'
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
  readonly username?: string | undefined
  readonly password?: string | undefined
  readonly db?: number | undefined
  readonly clientName?: string | undefined
  readonly protocol?: 2 | 3 | undefined
  readonly connectTimeoutMs?: number | undefined
  readonly commandTimeoutMs?: number | undefined
}

export interface RealmRedisClusterConfig {
  readonly rootNodes: readonly {
    readonly host: string
    readonly port: number
  }[]
  readonly scaleReads?: ClusterScaleReads | undefined
  readonly maxRedirections?: number | undefined
  readonly username?: string | undefined
  readonly password?: string | undefined
  readonly clientName?: string | undefined
  readonly protocol?: 2 | 3 | undefined
  readonly connectTimeoutMs?: number | undefined
  readonly commandTimeoutMs?: number | undefined
}

export function realmConfigToRedisConfig(
  cfg: Shared<RealmRedisConfig> | RealmRedisConfig,
): RedisConfig {
  const hasTlsOpts =
    cfg.tlsCa !== undefined ||
    cfg.tlsCert !== undefined ||
    cfg.tlsKey !== undefined ||
    cfg.tlsServername !== undefined ||
    cfg.tlsRejectUnauthorized !== undefined

  let tls: boolean | RedisTlsOptions | undefined
  if (cfg.tls === false) {
    tls = false
  } else if (hasTlsOpts) {
    tls = {
      ...(cfg.tlsCa !== undefined ? { ca: cfg.tlsCa } : {}),
      ...(cfg.tlsCert !== undefined ? { cert: cfg.tlsCert } : {}),
      ...(cfg.tlsKey !== undefined ? { key: cfg.tlsKey } : {}),
      ...(cfg.tlsServername !== undefined
        ? { servername: cfg.tlsServername }
        : {}),
      ...(cfg.tlsRejectUnauthorized !== undefined
        ? { rejectUnauthorized: cfg.tlsRejectUnauthorized }
        : {}),
    }
  } else if (cfg.tls === true) {
    tls = true
  }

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

function realmSentinelConfigToSentinelConfig(
  cfg: Shared<RealmRedisSentinelConfig> | RealmRedisSentinelConfig,
): RedisSentinelConfig {
  const sentinels: SentinelNodeConfig[] = []
  for (let i = 0; i < cfg.sentinels.length; i += 1) {
    const node = cfg.sentinels[i]
    if (node !== undefined) {
      sentinels.push({ host: node.host, port: node.port })
    }
  }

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
    ...(cfg.username !== undefined ? { username: cfg.username } : {}),
    ...(cfg.password !== undefined ? { password: cfg.password } : {}),
    ...(cfg.db !== undefined ? { db: cfg.db } : {}),
    ...(cfg.clientName !== undefined ? { clientName: cfg.clientName } : {}),
    ...(cfg.protocol !== undefined ? { protocol: cfg.protocol } : {}),
    ...(cfg.connectTimeoutMs !== undefined
      ? { connectTimeoutMs: cfg.connectTimeoutMs }
      : {}),
    ...(cfg.commandTimeoutMs !== undefined
      ? { commandTimeoutMs: cfg.commandTimeoutMs }
      : {}),
  }
}

function realmClusterConfigToClusterConfig(
  cfg: Shared<RealmRedisClusterConfig> | RealmRedisClusterConfig,
): RedisClusterConfig {
  const rootNodes: HostPort[] = []
  for (let i = 0; i < cfg.rootNodes.length; i += 1) {
    const node = cfg.rootNodes[i]
    if (node !== undefined) {
      rootNodes.push({ host: node.host, port: node.port })
    }
  }

  return {
    rootNodes,
    ...(cfg.scaleReads !== undefined ? { scaleReads: cfg.scaleReads } : {}),
    ...(cfg.maxRedirections !== undefined
      ? { maxRedirections: cfg.maxRedirections }
      : {}),
    ...(cfg.username !== undefined ? { username: cfg.username } : {}),
    ...(cfg.password !== undefined ? { password: cfg.password } : {}),
    ...(cfg.clientName !== undefined ? { clientName: cfg.clientName } : {}),
    ...(cfg.protocol !== undefined ? { protocol: cfg.protocol } : {}),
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
