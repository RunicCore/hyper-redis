import type {
  BMPopResult,
  CommandCallOptions,
  KeyValuePair,
  KeyedScoredMember,
  ListDirection,
  RedisKey,
  StreamReadResult,
  XReadBlockOptions,
  XReadGroupBlockOptions,
  XReadStream,
} from '../commands/index.ts'
import {
  formatEndpoint,
  resolveRedisConfig,
  type RedisConfig,
  type ResolvedRedisConfig,
} from '../config.ts'
import { RingQueue, type TransportConnector } from '../connection/index.ts'
import {
  ERR_CLIENT_CLOSED,
  ERR_INVALID_CONFIG,
  ERR_POOL_ACQUIRE_TIMEOUT,
  RedisConnectionError,
  RedisTimeoutError,
} from '../errors.ts'
import { DedicatedRedisClient } from './dedicated.ts'

export interface RedisPoolConfig extends RedisConfig {
  readonly min?: number
  readonly max?: number
  readonly idleTimeoutMs?: number
  readonly acquireTimeoutMs?: number
  readonly blockingTimeoutGraceMs?: number
  readonly connector?: TransportConnector
}

export interface PoolAcquireOptions {
  readonly signal?: AbortSignal
  readonly timeoutMs?: number
}

interface IdleEntry {
  readonly client: DedicatedRedisClient
  readonly idleSince: number
}

interface AcquireWaiter {
  settled: boolean
  readonly resolve: (client: DedicatedRedisClient) => void
  readonly reject: (err: Error) => void
  timer: ReturnType<typeof setTimeout> | undefined
  readonly signal: AbortSignal | undefined
  abortListener: (() => void) | undefined
}

const DEFAULT_POOL_MIN = 0
const DEFAULT_POOL_MAX = 8
const DEFAULT_IDLE_TIMEOUT_MS = 30_000
const DEFAULT_ACQUIRE_TIMEOUT_MS = 5_000
const DEFAULT_BLOCKING_TIMEOUT_GRACE_MS = 2_000

function createAbortError(signal?: AbortSignal): Error {
  const err = new Error(
    'Pool acquire aborted',
    signal?.reason !== undefined ? { cause: signal.reason } : undefined,
  )
  err.name = 'AbortError'
  return err
}

function swallowCloseError(): void {
  // Ignore errors when closing idle or drained clients during teardown.
}

export class RedisPool {
  private readonly baseConfig: ResolvedRedisConfig
  private readonly endpointLabel: string
  private readonly min: number
  private readonly max: number
  private readonly idleTimeoutMs: number
  private readonly acquireTimeoutMs: number
  private readonly blockingTimeoutGraceMs: number
  private readonly connector: TransportConnector | undefined

  private readonly idle: IdleEntry[] = []
  private readonly active: Set<DedicatedRedisClient> =
    new Set<DedicatedRedisClient>()
  private readonly waiters: RingQueue<AcquireWaiter> =
    new RingQueue<AcquireWaiter>()
  private creating = 0
  private closing = false
  private closePromise: Promise<void> | undefined = undefined
  private activeDrainResolvers: (() => void)[] = []
  private reaperTimer: ReturnType<typeof setTimeout> | undefined = undefined

  constructor(config?: RedisPoolConfig) {
    const min = config?.min ?? DEFAULT_POOL_MIN
    const max = config?.max ?? DEFAULT_POOL_MAX
    const idleTimeoutMs = config?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS
    const acquireTimeoutMs =
      config?.acquireTimeoutMs ?? DEFAULT_ACQUIRE_TIMEOUT_MS
    const blockingTimeoutGraceMs =
      config?.blockingTimeoutGraceMs ?? DEFAULT_BLOCKING_TIMEOUT_GRACE_MS

    if (!Number.isInteger(min) || min < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid pool min: expected integer >= 0, got ${min}`,
      )
    }
    if (!Number.isInteger(max) || max < 1) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid pool max: expected integer >= 1, got ${max}`,
      )
    }
    if (min > max) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid pool bounds: min (${min}) must be <= max (${max})`,
      )
    }
    if (!Number.isInteger(idleTimeoutMs) || idleTimeoutMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid idleTimeoutMs: expected integer >= 0, got ${idleTimeoutMs}`,
      )
    }
    if (!Number.isInteger(acquireTimeoutMs) || acquireTimeoutMs < 0) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid acquireTimeoutMs: expected integer >= 0, got ${acquireTimeoutMs}`,
      )
    }
    if (
      !Number.isInteger(blockingTimeoutGraceMs) ||
      blockingTimeoutGraceMs < 0
    ) {
      throw new RedisConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid blockingTimeoutGraceMs: expected integer >= 0, got ${blockingTimeoutGraceMs}`,
      )
    }

    this.baseConfig = resolveRedisConfig(config)
    this.endpointLabel = formatEndpoint(this.baseConfig.endpoint)
    this.min = min
    this.max = max
    this.idleTimeoutMs = idleTimeoutMs
    this.acquireTimeoutMs = acquireTimeoutMs
    this.blockingTimeoutGraceMs = blockingTimeoutGraceMs
    this.connector = config?.connector
  }

  get size(): number {
    return this.idle.length + this.active.size + this.creating
  }

  get idleCount(): number {
    return this.idle.length
  }

  get activeCount(): number {
    return this.active.size
  }

  get waitingCount(): number {
    return this.waiters.length
  }

  acquire(opts?: PoolAcquireOptions): Promise<DedicatedRedisClient> {
    if (this.closing) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          `Pool is closed (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (opts?.signal?.aborted) {
      return Promise.reject(createAbortError(opts.signal))
    }

    while (this.idle.length > 0) {
      const entry = this.idle.pop()
      if (entry === undefined) {
        break
      }
      if (!entry.client.isTainted && entry.client.status === 'ready') {
        this.active.add(entry.client)
        this.updateReaperTimer()
        return Promise.resolve(entry.client)
      }
      entry.client.disconnect()
    }

    if (this.active.size + this.idle.length + this.creating < this.max) {
      return this.createAndAcquire(opts?.signal)
    }

    const timeoutMs = opts?.timeoutMs ?? this.acquireTimeoutMs
    const signal = opts?.signal

    return new Promise<DedicatedRedisClient>((resolve, reject) => {
      const waiter: AcquireWaiter = {
        settled: false,
        resolve,
        reject,
        timer: undefined,
        signal,
        abortListener: undefined,
      }

      if (timeoutMs > 0) {
        waiter.timer = setTimeout(() => {
          if (waiter.settled) {
            return
          }
          this.waiters.removeOne((w) => w === waiter)
          this.rejectWaiter(
            waiter,
            new RedisTimeoutError(
              ERR_POOL_ACQUIRE_TIMEOUT,
              'Pool acquire timed out',
              timeoutMs,
            ),
          )
        }, timeoutMs)
      }

      if (signal !== undefined) {
        const onAbort = (): void => {
          if (waiter.settled) {
            return
          }
          this.waiters.removeOne((w) => w === waiter)
          this.rejectWaiter(waiter, createAbortError(signal))
        }
        waiter.abortListener = onAbort
        signal.addEventListener('abort', onAbort, { once: true })
      }

      this.waiters.push(waiter)
    })
  }

  release(client: DedicatedRedisClient): void {
    if (!this.active.delete(client)) {
      return
    }

    if (this.closing || client.isTainted || client.status !== 'ready') {
      client.disconnect()
      if (this.closing) {
        if (this.active.size === 0) {
          this.notifyActiveDrained()
        }
        return
      }
      this.pumpWaiters()
      return
    }

    const waiter = this.dequeueLiveWaiter()
    if (waiter !== undefined) {
      this.active.add(client)
      this.fulfillWaiter(waiter, client)
      return
    }

    this.idle.push({ client, idleSince: Date.now() })
    this.updateReaperTimer()
  }

  async use<T>(
    fn: (client: DedicatedRedisClient) => Promise<T>,
    opts?: PoolAcquireOptions,
  ): Promise<T> {
    const client = await this.acquire(opts)
    try {
      return await fn(client)
    } finally {
      this.release(client)
    }
  }

  // ==========================================================================
  // Convenience Blocking & Transaction Wrappers
  // ==========================================================================

  bLPop(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyValuePair | null> {
    return this.use(
      (c) => c.bLPop(keys, timeoutSeconds, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
    )
  }

  bRPop(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyValuePair | null> {
    return this.use(
      (c) => c.bRPop(keys, timeoutSeconds, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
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
    return this.use(
      (c) =>
        c.bLMove(source, destination, whereFrom, whereTo, timeoutSeconds, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
    )
  }

  bMPop(
    timeoutSeconds: number,
    keys: readonly RedisKey[],
    direction: ListDirection,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<BMPopResult | null> {
    return this.use(
      (c) => c.bMPop(timeoutSeconds, keys, direction, count, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
    )
  }

  bZPopMin(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyedScoredMember | null> {
    return this.use(
      (c) => c.bZPopMin(keys, timeoutSeconds, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
    )
  }

  bZPopMax(
    keys: readonly RedisKey[],
    timeoutSeconds: number,
    opts?: CommandCallOptions,
  ): Promise<KeyedScoredMember | null> {
    return this.use(
      (c) => c.bZPopMax(keys, timeoutSeconds, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
    )
  }

  xReadBlock(
    streams: readonly XReadStream[],
    readOpts: XReadBlockOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.use(
      (c) => c.xReadBlock(streams, readOpts, callOpts),
      callOpts?.signal !== undefined ? { signal: callOpts.signal } : undefined,
    )
  }

  xReadGroupBlock(
    group: string,
    consumer: string,
    streams: readonly XReadStream[],
    readOpts: XReadGroupBlockOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.use(
      (c) => c.xReadGroupBlock(group, consumer, streams, readOpts, callOpts),
      callOpts?.signal !== undefined ? { signal: callOpts.signal } : undefined,
    )
  }

  watch<T>(
    keys: readonly RedisKey[],
    fn: (client: DedicatedRedisClient) => Promise<T>,
    opts?: CommandCallOptions,
  ): Promise<T> {
    return this.use(
      (c) => c.watch(keys, fn, opts),
      opts?.signal !== undefined ? { signal: opts.signal } : undefined,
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

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private newClient(): DedicatedRedisClient {
    return new DedicatedRedisClient(this.baseConfig, {
      blockingTimeoutGraceMs: this.blockingTimeoutGraceMs,
      ...(this.connector !== undefined ? { connector: this.connector } : {}),
    })
  }

  private async createAndAcquire(
    signal?: AbortSignal,
  ): Promise<DedicatedRedisClient> {
    this.creating += 1
    const client = this.newClient()
    try {
      await client.connect(signal)
    } catch (err: unknown) {
      this.creating -= 1
      client.disconnect()
      this.pumpWaiters()
      throw err
    }
    this.creating -= 1
    if (this.closing) {
      client.disconnect()
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        `Pool is closed (${this.endpointLabel})`,
        this.endpointLabel,
      )
    }
    this.active.add(client)
    return client
  }

  private pumpWaiters(): void {
    while (
      !this.closing &&
      this.waiters.length > 0 &&
      this.active.size + this.idle.length + this.creating < this.max
    ) {
      const waiter = this.dequeueLiveWaiter()
      if (waiter === undefined) {
        break
      }
      void this.createForWaiter(waiter)
    }
  }

  private async createForWaiter(waiter: AcquireWaiter): Promise<void> {
    this.creating += 1
    const client = this.newClient()
    try {
      await client.connect(waiter.signal)
    } catch (err: unknown) {
      this.creating -= 1
      client.disconnect()
      if (!waiter.settled) {
        const wrapped =
          err instanceof Error
            ? err
            : new RedisConnectionError(
                ERR_CLIENT_CLOSED,
                String(err),
                this.endpointLabel,
              )
        this.rejectWaiter(waiter, wrapped)
      }
      this.pumpWaiters()
      return
    }

    this.creating -= 1
    if (this.closing) {
      client.disconnect()
      if (!waiter.settled) {
        this.rejectWaiter(
          waiter,
          new RedisConnectionError(
            ERR_CLIENT_CLOSED,
            `Pool is closed (${this.endpointLabel})`,
            this.endpointLabel,
          ),
        )
      }
      return
    }

    if (!waiter.settled) {
      this.active.add(client)
      this.fulfillWaiter(waiter, client)
      return
    }

    // Waiter timed out or aborted while connecting; hand off or park idle.
    const nextWaiter = this.dequeueLiveWaiter()
    if (nextWaiter !== undefined) {
      this.active.add(client)
      this.fulfillWaiter(nextWaiter, client)
      return
    }
    this.idle.push({ client, idleSince: Date.now() })
    this.updateReaperTimer()
  }

  private dequeueLiveWaiter(): AcquireWaiter | undefined {
    while (this.waiters.length > 0) {
      const w = this.waiters.shift()
      if (w !== undefined && !w.settled) {
        return w
      }
    }
    return undefined
  }

  private cleanupWaiter(waiter: AcquireWaiter): void {
    if (waiter.timer !== undefined) {
      clearTimeout(waiter.timer)
      waiter.timer = undefined
    }
    if (waiter.signal !== undefined && waiter.abortListener !== undefined) {
      waiter.signal.removeEventListener('abort', waiter.abortListener)
      waiter.abortListener = undefined
    }
  }

  private fulfillWaiter(
    waiter: AcquireWaiter,
    client: DedicatedRedisClient,
  ): void {
    if (waiter.settled) {
      return
    }
    waiter.settled = true
    this.cleanupWaiter(waiter)
    waiter.resolve(client)
  }

  private rejectWaiter(waiter: AcquireWaiter, err: Error): void {
    if (waiter.settled) {
      return
    }
    waiter.settled = true
    this.cleanupWaiter(waiter)
    waiter.reject(err)
  }

  private updateReaperTimer(): void {
    if (
      this.closing ||
      this.idleTimeoutMs <= 0 ||
      this.idle.length <= this.min
    ) {
      this.clearReaperTimer()
      return
    }
    if (this.reaperTimer !== undefined) {
      return
    }
    const oldest = this.idle[0]
    if (oldest === undefined) {
      return
    }
    const delay = Math.max(1, oldest.idleSince + this.idleTimeoutMs - Date.now())
    const timer = setTimeout(() => {
      this.reaperTimer = undefined
      this.reapIdle()
    }, delay)
    timer.unref()
    this.reaperTimer = timer
  }

  private clearReaperTimer(): void {
    if (this.reaperTimer !== undefined) {
      clearTimeout(this.reaperTimer)
      this.reaperTimer = undefined
    }
  }

  private reapIdle(): void {
    if (this.closing) {
      return
    }
    const now = Date.now()
    let writeIdx = 0
    for (let i = 0; i < this.idle.length; i += 1) {
      const entry = this.idle[i]
      if (entry === undefined) {
        continue
      }
      const unhealthy =
        entry.client.isTainted || entry.client.status !== 'ready'
      const remaining = this.idle.length - i + writeIdx
      const total = remaining + this.active.size + this.creating
      const expired =
        now - entry.idleSince >= this.idleTimeoutMs && total > this.min
      if (unhealthy || expired) {
        void entry.client.close().catch(swallowCloseError)
      } else {
        this.idle[writeIdx] = entry
        writeIdx += 1
      }
    }
    this.idle.length = writeIdx
    this.updateReaperTimer()
  }

  private notifyActiveDrained(): void {
    if (this.activeDrainResolvers.length === 0) {
      return
    }
    const resolvers = this.activeDrainResolvers
    this.activeDrainResolvers = []
    for (let i = 0; i < resolvers.length; i += 1) {
      const fn = resolvers[i]
      if (fn !== undefined) {
        fn()
      }
    }
  }

  private waitForActiveDrain(timeoutMs: number): Promise<void> {
    if (this.active.size === 0) {
      return Promise.resolve()
    }
    return new Promise<void>((resolve) => {
      let done = false
      let timer: ReturnType<typeof setTimeout> | undefined
      const finish = (): void => {
        if (done) {
          return
        }
        done = true
        if (timer !== undefined) {
          clearTimeout(timer)
          timer = undefined
        }
        resolve()
      }
      this.activeDrainResolvers.push(finish)
      if (timeoutMs > 0) {
        timer = setTimeout(finish, timeoutMs)
      } else {
        finish()
      }
    })
  }

  private async performClose(): Promise<void> {
    this.clearReaperTimer()

    const closeErr = new RedisConnectionError(
      ERR_CLIENT_CLOSED,
      `Pool is closed (${this.endpointLabel})`,
      this.endpointLabel,
    )
    const drainedWaiters = this.waiters.drainAll()
    for (let i = 0; i < drainedWaiters.length; i += 1) {
      const w = drainedWaiters[i]
      if (w !== undefined) {
        this.rejectWaiter(w, closeErr)
      }
    }

    const idleClosePromises: Promise<void>[] = []
    while (this.idle.length > 0) {
      const entry = this.idle.pop()
      if (entry !== undefined) {
        idleClosePromises.push(entry.client.close().catch(swallowCloseError))
      }
    }
    await Promise.all(idleClosePromises)

    if (this.active.size > 0) {
      await this.waitForActiveDrain(this.baseConfig.drainTimeoutMs)
    }

    const activeClosePromises: Promise<void>[] = []
    this.active.forEach((client) => {
      activeClosePromises.push(client.close().catch(swallowCloseError))
    })
    this.active.clear()
    await Promise.all(activeClosePromises)
  }
}

export function createPool(config?: RedisPoolConfig): RedisPool {
  return new RedisPool(config)
}
