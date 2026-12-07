import {
  RedisCommandsBase,
  executeScript,
  type CommandCallOptions,
  type CommandSpec,
  type RedisKey,
  type RedisScript,
} from '../commands/index.ts'
import {
  formatEndpoint,
  type RedisConfig,
  type ResolvedRedisConfig,
} from '../config.ts'
import {
  RedisConnection,
  type ConnectionStateKind,
  type TransportConnector,
} from '../connection/index.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_HANDSHAKE_FAILED,
  RedisConnectionError,
  makeReplyError,
} from '../errors.ts'
import { RedisMulti, RedisPipeline } from '../pipeline/index.ts'
import { RedisSubscriber } from '../pubsub/index.ts'
import type {
  RespArg,
  RespReply,
  RespValue,
  Utf8Decoder,
} from '../resp/index.ts'

export interface TrackingOptions {
  readonly mode: 'default' | 'bcast'
  readonly prefixes?: readonly string[]
  readonly noloop?: boolean
  readonly onInvalidate: (keys: readonly string[] | null) => void
}

export interface RedisClientOptions {
  readonly connector?: TransportConnector
}

function buildTrackingOnArgs(opts: TrackingOptions): readonly RespArg[] {
  const args: RespArg[] = ['CLIENT', 'TRACKING', 'ON']
  if (opts.mode === 'bcast') {
    args.push('BCAST')
  }
  if (opts.prefixes !== undefined) {
    for (let i = 0; i < opts.prefixes.length; i += 1) {
      const prefix = opts.prefixes[i]
      if (prefix !== undefined) {
        args.push('PREFIX', prefix)
      }
    }
  }
  if (opts.noloop === true) {
    args.push('NOLOOP')
  }
  return args
}

function decodeTagString(v: RespValue, dec: Utf8Decoder): string | undefined {
  if (v.kind === 'bulk') {
    return dec.decode(v.bytes)
  }
  if (v.kind === 'simple') {
    return v.value
  }
  if (v.kind === 'verbatim') {
    return dec.decode(v.bytes)
  }
  return undefined
}

export class RedisClient extends RedisCommandsBase {
  private readonly conn: RedisConnection
  private readonly connector: TransportConnector | undefined
  private tracking: TrackingOptions | undefined = undefined

  constructor(
    config?: RedisConfig | ResolvedRedisConfig,
    opts?: RedisClientOptions,
  ) {
    super()
    this.connector = opts?.connector
    this.conn = new RedisConnection(config, {
      ...(opts?.connector !== undefined ? { connector: opts.connector } : {}),
      onPush: (items: readonly RespValue[]): boolean => this.handlePush(items),
      onBeforeReady: (conn: RedisConnection): Promise<void> =>
        this.handleBeforeReady(conn),
    })
  }

  get status(): ConnectionStateKind {
    return this.conn.status
  }

  get negotiatedProtocol(): 2 | 3 {
    return this.conn.negotiatedProtocol
  }

  get config(): ResolvedRedisConfig {
    return this.conn.config
  }

  get connection(): RedisConnection {
    return this.conn
  }

  connect(signal?: AbortSignal): Promise<void> {
    return this.conn.connect(signal)
  }

  close(): Promise<void> {
    return this.conn.close()
  }

  disconnect(): void {
    this.conn.disconnect()
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  protected override async dispatchSpec(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} is not allowed on multiplexed RedisClient; use DedicatedRedisClient or RedisPool`,
        formatEndpoint(this.conn.endpoint),
      )
    }
    const reply = await this.conn.sendRaw(spec.args, opts)
    return reply.value
  }

  override async raw(name: string, ...args: RespArg[]): Promise<RespValue> {
    const reply = await this.conn.sendRaw([name, ...args])
    return reply.value
  }

  override async rawWithAttrs(
    name: string,
    ...args: RespArg[]
  ): Promise<RespReply> {
    return this.conn.sendRaw([name, ...args])
  }

  runScript<T>(
    script: RedisScript<T>,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<T> {
    return executeScript(
      this.conn,
      script,
      keys,
      args,
      opts,
      this.textDec,
      this.textEnc,
    )
  }

  pipeline(): RedisPipeline {
    return new RedisPipeline(this.conn)
  }

  multi(): RedisMulti {
    return new RedisMulti(this.conn)
  }

  async enableTracking(opts: TrackingOptions): Promise<void> {
    if (this.conn.status !== 'ready') {
      await this.conn.connect()
    }
    if (this.conn.negotiatedProtocol !== 3) {
      throw new RedisConnectionError(
        ERR_HANDSHAKE_FAILED,
        'CLIENT TRACKING requires RESP3',
        formatEndpoint(this.conn.endpoint),
      )
    }
    const args = buildTrackingOnArgs(opts)
    const reply = await this.conn.sendRaw(args)
    if (reply.value.kind === 'error') {
      throw makeReplyError(reply.value.prefix, reply.value.message, 'CLIENT')
    }
    this.tracking = opts
  }

  async disableTracking(): Promise<void> {
    this.tracking = undefined
    const reply = await this.conn.sendRaw(['CLIENT', 'TRACKING', 'OFF'])
    if (reply.value.kind === 'error') {
      throw makeReplyError(reply.value.prefix, reply.value.message, 'CLIENT')
    }
  }

  duplicateSubscriber(): RedisSubscriber {
    return new RedisSubscriber(
      this.conn.config,
      this.connector !== undefined ? { connector: this.connector } : undefined,
    )
  }

  private handlePush(items: readonly RespValue[]): boolean {
    const first = items[0]
    if (first === undefined) {
      return false
    }
    const tag = decodeTagString(first, this.textDec)
    if (tag === undefined || tag.toLowerCase() !== 'invalidate') {
      return false
    }
    const tracking = this.tracking
    if (tracking === undefined) {
      return true
    }
    const payload = items[1]
    if (payload === undefined || payload.kind === 'null') {
      tracking.onInvalidate(null)
      return true
    }
    if (payload.kind === 'array') {
      const keys: string[] = []
      for (let i = 0; i < payload.items.length; i += 1) {
        const item = payload.items[i]
        if (item !== undefined) {
          const decoded = decodeTagString(item, this.textDec)
          if (decoded !== undefined) {
            keys.push(decoded)
          }
        }
      }
      tracking.onInvalidate(keys)
    }
    return true
  }

  private async handleBeforeReady(conn: RedisConnection): Promise<void> {
    const tracking = this.tracking
    if (tracking === undefined) {
      return
    }
    tracking.onInvalidate(null)
    if (conn.negotiatedProtocol !== 3) {
      throw new RedisConnectionError(
        ERR_HANDSHAKE_FAILED,
        'CLIENT TRACKING requires RESP3',
        formatEndpoint(conn.endpoint),
      )
    }
    const reply = await conn.sendRaw(buildTrackingOnArgs(tracking))
    if (reply.value.kind === 'error') {
      throw makeReplyError(reply.value.prefix, reply.value.message, 'CLIENT')
    }
  }
}

export function createClient(
  config?: RedisConfig,
  opts?: RedisClientOptions,
): RedisClient {
  return new RedisClient(config, opts)
}
