import {
  RedisCommandsBase,
  bLMoveSpec,
  bLPopSpec,
  bMPopSpec,
  bRPopSpec,
  bZPopMaxSpec,
  bZPopMinSpec,
  executeScript,
  xReadBlockSpec,
  xReadGroupBlockSpec,
  type BMPopResult,
  type CommandCallOptions,
  type CommandSpec,
  type KeyValuePair,
  type KeyedScoredMember,
  type ListDirection,
  type RedisKey,
  type RedisScript,
  type StreamReadResult,
  type XReadBlockOptions,
  type XReadGroupBlockOptions,
  type XReadStream,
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
  ERR_INVALID_CONFIG,
  RedisConnectionError,
  makeReplyError,
} from '../errors.ts'
import { RedisMulti, RedisPipeline } from '../pipeline/index.ts'
import type { RespArg, RespReply, RespValue } from '../resp/index.ts'

export interface DedicatedRedisClientOptions {
  readonly blockingTimeoutGraceMs?: number
  readonly connector?: TransportConnector
}

const DEFAULT_BLOCKING_TIMEOUT_GRACE_MS = 2_000

function createAbortError(signal?: AbortSignal): Error {
  const err = new Error(
    'Command aborted',
    signal?.reason !== undefined ? { cause: signal.reason } : undefined,
  )
  err.name = 'AbortError'
  return err
}

export class DedicatedRedisClient extends RedisCommandsBase {
  private readonly conn: RedisConnection
  private readonly blockingTimeoutGraceMs: number
  private tainted = false
  private watchDepth = 0

  constructor(
    config?: RedisConfig | ResolvedRedisConfig,
    opts?: DedicatedRedisClientOptions,
  ) {
    super()
    const graceMs =
      opts?.blockingTimeoutGraceMs ?? DEFAULT_BLOCKING_TIMEOUT_GRACE_MS
    if (!Number.isInteger(graceMs) || graceMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid blockingTimeoutGraceMs: expected non-negative integer, got ${graceMs}`,
      )
    }
    this.blockingTimeoutGraceMs = graceMs
    this.conn = new RedisConnection(
      config,
      opts?.connector !== undefined ? { connector: opts.connector } : undefined,
    )
  }

  get isTainted(): boolean {
    return this.tainted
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
    try {
      const reply = await this.conn.sendRaw(spec.args, {
        ...(opts?.signal !== undefined ? { signal: opts.signal } : {}),
        ...(opts?.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
        isBlocking: spec.blocking,
      })
      return reply.value
    } catch (err: unknown) {
      if (spec.blocking) {
        this.tainted = true
      }
      throw err
    }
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

  pipeline(): RedisPipeline {
    return new RedisPipeline(this.conn)
  }

  multi(): RedisMulti {
    return new RedisMulti(this.conn)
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

  // ==========================================================================
  // Blocking Commands
  // ==========================================================================

  bLPop(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyValuePair | null> {
    return this.exec(
      bLPopSpec(keys, timeoutSeconds),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  bRPop(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyValuePair | null> {
    return this.exec(
      bRPopSpec(keys, timeoutSeconds),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  bLMove(
    source: RedisKey,
    destination: RedisKey,
    whereFrom: ListDirection,
    whereTo: ListDirection,
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(
      bLMoveSpec(source, destination, whereFrom, whereTo, timeoutSeconds),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  bMPop(
    timeoutSeconds: number,
    keys: readonly RedisKey[],
    direction: ListDirection,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<BMPopResult | null> {
    return this.exec(
      bMPopSpec(timeoutSeconds, keys, direction, count),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  bZPopMin(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyedScoredMember | null> {
    return this.exec(
      bZPopMinSpec(keys, timeoutSeconds),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  bZPopMax(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyedScoredMember | null> {
    return this.exec(
      bZPopMaxSpec(keys, timeoutSeconds),
      this.resolveBlockingCallOpts(timeoutSeconds, false, opts),
    )
  }

  xReadBlock(
    streams: readonly XReadStream[],
    readOpts: XReadBlockOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.exec(
      xReadBlockSpec(streams, readOpts),
      this.resolveBlockingCallOpts(readOpts.blockMs, true, callOpts),
    )
  }

  xReadGroupBlock(
    group: string,
    consumer: string,
    streams: readonly XReadStream[],
    readOpts: XReadGroupBlockOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.exec(
      xReadGroupBlockSpec(group, consumer, streams, readOpts),
      this.resolveBlockingCallOpts(readOpts.blockMs, true, callOpts),
    )
  }

  // ==========================================================================
  // Optimistic Locking (WATCH / MULTI / EXEC)
  // ==========================================================================

  async watch<T>(
    keys: readonly RedisKey[],
    fn: (client: DedicatedRedisClient) => Promise<T>,
    opts?: CommandCallOptions,
  ): Promise<T> {
    if (keys.length === 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        'WATCH requires at least one key',
        formatEndpoint(this.conn.endpoint),
      )
    }

    const watchReply = await this.conn.sendRaw(['WATCH', ...keys], opts)
    if (watchReply.value.kind === 'error') {
      throw makeReplyError(
        watchReply.value.prefix,
        watchReply.value.message,
        'WATCH',
      )
    }

    this.watchDepth += 1
    try {
      const result = await fn(this)
      if (opts?.signal?.aborted) {
        throw createAbortError(opts.signal)
      }
      if (this.conn.isInMulti) {
        try {
          await this.conn.sendRaw(['DISCARD'])
          this.conn.setInMulti(false)
        } catch {
          this.tainted = true
          this.conn.disconnect()
          return result
        }
      }
      if (this.watchDepth === 1) {
        try {
          await this.conn.sendRaw(['UNWATCH'])
        } catch {
          this.tainted = true
          this.conn.disconnect()
        }
      }
      return result
    } catch (err: unknown) {
      this.tainted = true
      this.conn.disconnect()
      throw err
    } finally {
      this.watchDepth -= 1
    }
  }

  private resolveBlockingCallOpts(
    blockSecondsOrMs: number,
    isMilliseconds: boolean,
    opts?: CommandCallOptions,
  ): CommandCallOptions {
    const blockMs = isMilliseconds
      ? blockSecondsOrMs
      : Math.ceil(blockSecondsOrMs * 1000)

    if (blockMs <= 0) {
      return {
        ...(opts?.signal !== undefined ? { signal: opts.signal } : {}),
        timeoutMs: 0,
      }
    }

    const minDeadline = blockMs + this.blockingTimeoutGraceMs
    const timeoutMs =
      opts?.timeoutMs !== undefined && opts.timeoutMs > minDeadline
        ? opts.timeoutMs
        : minDeadline

    return {
      ...(opts?.signal !== undefined ? { signal: opts.signal } : {}),
      timeoutMs,
    }
  }
}

export function createDedicatedClient(
  config?: RedisConfig,
  opts?: DedicatedRedisClientOptions,
): DedicatedRedisClient {
  return new DedicatedRedisClient(config, opts)
}
