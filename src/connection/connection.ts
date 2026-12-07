import type { Socket } from '#net'
import {
  formatEndpoint,
  resolveRedisConfig,
  type RedisConfig,
  type RedisEndpoint,
  type ResolvedRedisConfig,
} from '../config.ts'
import {
  ERR_CLIENT_CLOSED,
  ERR_COMMAND_TIMEOUT,
  ERR_CONNECTION_CLOSED,
  ERR_HANDSHAKE_FAILED,
  ERR_INVALID_PROTOCOL,
  ERR_OFFLINE_QUEUE_FULL,
  ERR_RECONNECT_LIMIT,
  RedisConnectionError,
  RedisError,
  RedisProtocolError,
  RedisTimeoutError,
} from '../errors.ts'
import {
  RespDecoder,
  RespEncoder,
  type RespArg,
  type RespMapEntry,
  type RespReply,
  type RespValue,
  type Utf8Decoder,
  type Utf8Encoder,
} from '../resp/index.ts'
import { RingQueue } from './ring.ts'
import {
  connectTransport,
  type ConnectedSocket,
  type TransportConnector,
} from './transport.ts'

export type ConnectionStateKind =
  | 'idle'
  | 'connecting'
  | 'handshaking'
  | 'ready'
  | 'reconnecting'
  | 'closed'

export interface SendCommandOptions {
  readonly signal?: AbortSignal
  readonly timeoutMs?: number
  readonly isBlocking?: boolean
  readonly isMulti?: boolean
}

export interface SendBatchOptions {
  readonly signal?: AbortSignal
  readonly timeoutMs?: number
  readonly isMulti?: boolean
}

export interface CommandTransport {
  sendRaw(
    args: readonly RespArg[],
    opts?: SendCommandOptions,
  ): Promise<RespReply>
  sendBatch(
    commands: readonly (readonly RespArg[])[],
    opts?: SendBatchOptions,
  ): Promise<readonly RespReply[]>
  hasLoadedScript(sha: string): boolean
  markScriptLoaded(sha: string): void
}

export interface RedisConnectionHooks {
  readonly onBeforeReady?: (conn: RedisConnection) => Promise<void>
  readonly onPush?: (
    items: readonly RespValue[],
    attrs: readonly RespMapEntry[] | null,
  ) => boolean
  readonly onSubscriberReply?: (reply: RespReply) => boolean
  readonly onStateChange?: (state: ConnectionStateKind) => void
  readonly onDisconnect?: (err: Error | undefined) => void
  readonly connector?: TransportConnector
}

type ConnectionState =
  | { readonly kind: 'idle' }
  | { readonly kind: 'connecting'; readonly promise: Promise<void> }
  | {
      readonly kind: 'handshaking'
      readonly socket: Socket
      readonly promise: Promise<void>
    }
  | { readonly kind: 'ready'; readonly socket: Socket }
  | {
      readonly kind: 'reconnecting'
      readonly attempt: number
      readonly timer: ReturnType<typeof setTimeout> | undefined
    }
  | { readonly kind: 'closed' }

interface CommandWaiter {
  readonly op: PendingOp
  cancelled: boolean
  readonly onReply: (reply: RespReply) => void
}

interface PendingOp {
  readonly commandName: string
  readonly bytes: Uint8Array
  readonly waiters: CommandWaiter[]
  readonly isBlocking: boolean
  readonly isMulti: boolean
  readonly deadlineAt: number
  readonly timeoutMs: number
  inUnsent: boolean
  cancelled: boolean
  settled: boolean
  abortSignal: AbortSignal | undefined
  abortListener: (() => void) | undefined
  readonly rejectOp: (err: Error) => void
}

function createAbortError(signal?: AbortSignal): Error {
  const err = new Error(
    'Command aborted',
    signal?.reason !== undefined ? { cause: signal.reason } : undefined,
  )
  err.name = 'AbortError'
  return err
}

function ignoreSocketError(): void {
  // Swallow async errors on already-doomed sockets during teardown.
}

function destroySocketQuietly(socket: Socket): void {
  socket.on('error', ignoreSocketError)
  socket.destroy()
}

function extractCommandName(
  args: readonly RespArg[],
  dec: Utf8Decoder,
): string {
  const first = args[0]
  if (first === undefined) {
    return 'UNKNOWN'
  }
  if (typeof first === 'string') {
    return first.toUpperCase()
  }
  if (first instanceof Uint8Array) {
    return dec.decode(first).toUpperCase()
  }
  return String(first)
}

export class RedisConnection implements CommandTransport {
  private readonly cfg: ResolvedRedisConfig
  private readonly endpointLabel: string
  private readonly hooks: RedisConnectionHooks
  private readonly encoder: RespEncoder = new RespEncoder()
  private readonly decoder: RespDecoder
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  private readonly unsent: RingQueue<PendingOp> = new RingQueue<PendingOp>()
  private readonly inFlight: RingQueue<CommandWaiter> =
    new RingQueue<CommandWaiter>()
  private readonly loadedScripts: Set<string> = new Set<string>()

  private state: ConnectionState = { kind: 'idle' }
  private protocol: 2 | 3
  private inMulti = false
  private inBeforeReady = false
  private closing = false
  private closePromise: Promise<void> | undefined = undefined
  private activeSocket: Socket | undefined = undefined
  private writePaused = false
  private flushScheduled = false
  private reconnectAttempt = 0
  private deadlineTimer: ReturnType<typeof setTimeout> | undefined = undefined
  private deadlineTimerAt = 0
  private drainResolvers: (() => void)[] = []

  private boundDataListener: ((chunk: string | Uint8Array) => void) | undefined =
    undefined
  private boundErrorListener: ((err: Error) => void) | undefined = undefined
  private boundCloseListener: (() => void) | undefined = undefined
  private boundDrainListener: (() => void) | undefined = undefined

  private readonly onDecodedReply = (reply: RespReply): void => {
    this.handleIncomingReply(reply)
  }

  private readonly onWriteCallback = (err?: Error | null): void => {
    if (err !== undefined && err !== null && this.activeSocket !== undefined) {
      this.handleSocketDrop(this.activeSocket, err)
    }
  }

  constructor(
    config?: RedisConfig | ResolvedRedisConfig,
    hooks?: RedisConnectionHooks,
  ) {
    if (config !== undefined && 'endpoint' in config) {
      this.cfg = config
    } else {
      this.cfg = resolveRedisConfig(config)
    }
    this.endpointLabel = formatEndpoint(this.cfg.endpoint)
    this.hooks = hooks ?? {}
    this.protocol = this.cfg.protocol
    this.decoder = new RespDecoder({
      maxNestingDepth: this.cfg.maxNestingDepth,
      maxBulkBytes: this.cfg.maxBulkBytes,
      maxCollectionLen: this.cfg.maxCollectionLen,
    })
  }

  get config(): ResolvedRedisConfig {
    return this.cfg
  }

  get endpoint(): RedisEndpoint {
    return this.cfg.endpoint
  }

  get status(): ConnectionStateKind {
    return this.state.kind
  }

  get negotiatedProtocol(): 2 | 3 {
    return this.protocol
  }

  get isInMulti(): boolean {
    return this.inMulti
  }

  setInMulti(v: boolean): void {
    this.inMulti = v
  }

  get isClosed(): boolean {
    return this.closing || this.state.kind === 'closed'
  }

  hasLoadedScript(sha: string): boolean {
    return this.loadedScripts.has(sha)
  }

  markScriptLoaded(sha: string): void {
    this.loadedScripts.add(sha)
  }

  connect(signal?: AbortSignal): Promise<void> {
    if (this.closing || this.state.kind === 'closed') {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          `Connection is closed (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (signal?.aborted) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CONNECTION_CLOSED,
          `Connect aborted (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (this.state.kind === 'ready') {
      return Promise.resolve()
    }
    if (
      this.state.kind === 'connecting' ||
      this.state.kind === 'handshaking'
    ) {
      return this.raceWithSignal(this.state.promise, signal)
    }
    if (this.state.kind === 'reconnecting') {
      if (this.state.timer !== undefined) {
        clearTimeout(this.state.timer)
      }
      return this.openAndHandshake(signal)
    }
    return this.openAndHandshake(signal)
  }

  sendRaw(
    args: readonly RespArg[],
    opts?: SendCommandOptions,
  ): Promise<RespReply> {
    if (this.inBeforeReady && this.state.kind === 'handshaking') {
      const timeoutMs = opts?.timeoutMs ?? this.cfg.connectTimeoutMs
      return this.sendDuringHandshake(this.state.socket, args, timeoutMs)
    }
    if (this.closing || this.state.kind === 'closed') {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          `Connection is closed (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (opts?.signal?.aborted) {
      return Promise.reject(createAbortError(opts.signal))
    }

    if (this.state.kind !== 'ready' && !this.cfg.offlineQueue) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CONNECTION_CLOSED,
          `Connection is not ready and offlineQueue is disabled (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (this.state.kind === 'idle') {
      this.startLazyConnect()
    }
    if (this.unsent.length >= this.cfg.maxOfflineQueue) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_OFFLINE_QUEUE_FULL,
          `Offline queue limit (${this.cfg.maxOfflineQueue}) exceeded (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }

    const bytes = this.encoder.encodeCommand(args)
    const commandName = extractCommandName(args, this.textDec)
    const timeoutMs = opts?.timeoutMs ?? this.cfg.commandTimeoutMs
    const deadlineAt = timeoutMs > 0 ? Date.now() + timeoutMs : 0
    const isBlocking = opts?.isBlocking === true
    const isMulti =
      opts?.isMulti === true ||
      commandName === 'MULTI' ||
      commandName === 'EXEC' ||
      commandName === 'DISCARD'

    return new Promise<RespReply>((resolve, reject) => {
      const op: PendingOp = {
        commandName,
        bytes,
        waiters: [],
        isBlocking,
        isMulti,
        deadlineAt,
        timeoutMs,
        inUnsent: true,
        cancelled: false,
        settled: false,
        abortSignal: opts?.signal,
        abortListener: undefined,
        rejectOp: reject,
      }
      const waiter: CommandWaiter = {
        op,
        cancelled: false,
        onReply: (reply: RespReply): void => {
          if (commandName === 'MULTI' && reply.value.kind !== 'error') {
            this.inMulti = true
          } else if (commandName === 'EXEC' || commandName === 'DISCARD') {
            this.inMulti = false
          }
          if (op.settled || op.cancelled) {
            return
          }
          op.settled = true
          this.cleanupOpAbort(op)
          resolve(reply)
        },
      }
      op.waiters.push(waiter)

      this.attachOpAbort(op)
      this.unsent.push(op)
      if (this.state.kind === 'reconnecting' && this.state.timer !== undefined) {
        this.state.timer.ref()
      }
      if (deadlineAt > 0) {
        this.refreshDeadlineTimer()
      }
      this.scheduleFlush()
    })
  }

  sendBatch(
    commands: readonly (readonly RespArg[])[],
    opts?: SendBatchOptions,
  ): Promise<readonly RespReply[]> {
    if (commands.length === 0) {
      return Promise.resolve([])
    }
    if (this.inBeforeReady && this.state.kind === 'handshaking') {
      const timeoutMs = opts?.timeoutMs ?? this.cfg.connectTimeoutMs
      return this.sendBatchDuringHandshake(
        this.state.socket,
        commands,
        timeoutMs,
      )
    }
    if (this.closing || this.state.kind === 'closed') {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          `Connection is closed (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (opts?.signal?.aborted) {
      return Promise.reject(createAbortError(opts.signal))
    }

    if (this.state.kind !== 'ready' && !this.cfg.offlineQueue) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CONNECTION_CLOSED,
          `Connection is not ready and offlineQueue is disabled (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    if (this.state.kind === 'idle') {
      this.startLazyConnect()
    }
    if (this.unsent.length >= this.cfg.maxOfflineQueue) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_OFFLINE_QUEUE_FULL,
          `Offline queue limit (${this.cfg.maxOfflineQueue}) exceeded (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }

    const bytes = this.encoder.encodeBatch(commands)
    const firstCmd = commands[0]
    const commandName =
      firstCmd !== undefined
        ? extractCommandName(firstCmd, this.textDec)
        : 'BATCH'
    const timeoutMs = opts?.timeoutMs ?? this.cfg.commandTimeoutMs
    const deadlineAt = timeoutMs > 0 ? Date.now() + timeoutMs : 0
    const isMulti = opts?.isMulti === true

    return new Promise<readonly RespReply[]>((resolve, reject) => {
      const count = commands.length
      const replies = new Array<RespReply | undefined>(count)
      let received = 0

      const op: PendingOp = {
        commandName,
        bytes,
        waiters: [],
        isBlocking: false,
        isMulti,
        deadlineAt,
        timeoutMs,
        inUnsent: true,
        cancelled: false,
        settled: false,
        abortSignal: opts?.signal,
        abortListener: undefined,
        rejectOp: reject,
      }

      for (let i = 0; i < count; i += 1) {
        const idx = i
        const cmd = commands[i]
        const cmdName =
          cmd !== undefined ? extractCommandName(cmd, this.textDec) : ''
        const waiter: CommandWaiter = {
          op,
          cancelled: false,
          onReply: (reply: RespReply): void => {
            if (cmdName === 'MULTI' && reply.value.kind !== 'error') {
              this.inMulti = true
            } else if (cmdName === 'EXEC' || cmdName === 'DISCARD') {
              this.inMulti = false
            }
            if (op.settled || op.cancelled) {
              return
            }
            replies[idx] = reply
            received += 1
            if (received === count) {
              op.settled = true
              this.cleanupOpAbort(op)
              const out: RespReply[] = []
              for (let k = 0; k < count; k += 1) {
                const item = replies[k]
                if (item !== undefined) {
                  out.push(item)
                }
              }
              resolve(out)
            }
          },
        }
        op.waiters.push(waiter)
      }

      this.attachOpAbort(op)
      this.unsent.push(op)
      if (this.state.kind === 'reconnecting' && this.state.timer !== undefined) {
        this.state.timer.ref()
      }
      if (deadlineAt > 0) {
        this.refreshDeadlineTimer()
      }
      this.scheduleFlush()
    })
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
    if (
      this.state.kind === 'reconnecting' &&
      this.state.timer !== undefined
    ) {
      clearTimeout(this.state.timer)
    }
    this.clearDeadlineTimer()
    const closeErr = new RedisConnectionError(
      ERR_CONNECTION_CLOSED,
      `Connection disconnected (${this.endpointLabel})`,
      this.endpointLabel,
    )
    this.teardownActiveSocket()
    this.rejectAllInFlight(closeErr)
    this.rejectAllUnsent(closeErr)
    this.loadedScripts.clear()
    this.decoder.reset()
    this.inMulti = false
    this.setState({ kind: 'closed' })
    this.notifyInFlightDrained()
    if (this.closePromise === undefined) {
      this.closePromise = Promise.resolve()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private setState(next: ConnectionState): void {
    const prevKind = this.state.kind
    this.state = next
    if (next.kind !== prevKind && this.hooks.onStateChange !== undefined) {
      this.hooks.onStateChange(next.kind)
    }
  }

  private startLazyConnect(): void {
    void this.openAndHandshake(undefined).catch((err: unknown) => {
      if (this.closing) {
        return
      }
      const wrapped =
        err instanceof Error
          ? err
          : new RedisConnectionError(
              ERR_CONNECTION_CLOSED,
              String(err),
              this.endpointLabel,
            )
      const isHandshakeErr =
        err instanceof RedisConnectionError &&
        err.code === ERR_HANDSHAKE_FAILED
      if (!this.cfg.reconnect || isHandshakeErr) {
        this.rejectAllUnsent(wrapped)
        return
      }
      this.scheduleReconnect()
    })
  }

  private openAndHandshake(signal?: AbortSignal): Promise<void> {
    const promise = this.doOpenAndHandshake(signal)
    this.setState({ kind: 'connecting', promise })
    return promise
  }

  private async doOpenAndHandshake(signal?: AbortSignal): Promise<void> {
    let connected: ConnectedSocket
    try {
      connected =
        this.hooks.connector !== undefined
          ? await this.hooks.connector(this.cfg, signal)
          : await connectTransport(this.cfg, signal, this.textDec)
    } catch (err) {
      if (!this.closing && this.state.kind === 'connecting') {
        this.setState({ kind: 'idle' })
      }
      throw err
    }

    if (this.closing) {
      destroySocketQuietly(connected.socket)
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        `Connection closed during connect (${this.endpointLabel})`,
        this.endpointLabel,
      )
    }

    if (signal?.aborted) {
      destroySocketQuietly(connected.socket)
      if (!this.closing && this.state.kind === 'connecting') {
        this.setState({ kind: 'idle' })
      }
      throw new RedisConnectionError(
        ERR_CONNECTION_CLOSED,
        `Connect aborted (${this.endpointLabel})`,
        this.endpointLabel,
      )
    }

    const socket = connected.socket
    this.decoder.reset()
    this.writePaused = false
    this.inMulti = false
    this.attachSocket(socket)

    const currentPromise =
      this.state.kind === 'connecting'
        ? this.state.promise
        : Promise.resolve()
    this.setState({ kind: 'handshaking', socket, promise: currentPromise })

    let abortedDuringHandshake = false
    const onHandshakeAbort = (): void => {
      abortedDuringHandshake = true
      const abortErr = new RedisConnectionError(
        ERR_CONNECTION_CLOSED,
        `Connect aborted (${this.endpointLabel})`,
        this.endpointLabel,
      )
      if (this.activeSocket === socket) {
        this.teardownActiveSocket()
      }
      this.rejectAllInFlight(abortErr)
    }
    if (signal !== undefined) {
      signal.addEventListener('abort', onHandshakeAbort, { once: true })
    }

    try {
      await this.runHandshake(socket)
    } catch (err) {
      if (this.activeSocket === socket) {
        this.teardownActiveSocket()
      }
      const handshakeErr = abortedDuringHandshake
        ? new RedisConnectionError(
            ERR_CONNECTION_CLOSED,
            `Connect aborted (${this.endpointLabel})`,
            this.endpointLabel,
          )
        : err instanceof RedisError &&
            !(
              err instanceof RedisConnectionError &&
              err.code === ERR_CONNECTION_CLOSED
            )
          ? err
          : new RedisConnectionError(
              ERR_HANDSHAKE_FAILED,
              `Handshake failed (${this.endpointLabel}): ${
                err instanceof Error ? err.message : String(err)
              }`,
              this.endpointLabel,
              err instanceof Error ? { cause: err } : undefined,
            )
      this.rejectAllInFlight(handshakeErr)
      this.decoder.reset()
      this.refreshDeadlineTimer()
      if (!this.closing) {
        this.setState({ kind: 'idle' })
      }
      throw handshakeErr
    } finally {
      if (signal !== undefined) {
        signal.removeEventListener('abort', onHandshakeAbort)
      }
    }

    if (abortedDuringHandshake || signal?.aborted) {
      if (this.activeSocket === socket) {
        this.teardownActiveSocket()
      }
      this.decoder.reset()
      this.refreshDeadlineTimer()
      if (!this.closing) {
        this.setState({ kind: 'idle' })
      }
      throw new RedisConnectionError(
        ERR_CONNECTION_CLOSED,
        `Connect aborted (${this.endpointLabel})`,
        this.endpointLabel,
      )
    }

    if (
      this.closing ||
      this.activeSocket !== socket ||
      this.state.kind !== 'handshaking'
    ) {
      if (this.activeSocket === socket) {
        this.teardownActiveSocket()
      }
      throw new RedisConnectionError(
        ERR_CLIENT_CLOSED,
        `Connection closed during handshake (${this.endpointLabel})`,
        this.endpointLabel,
      )
    }

    this.reconnectAttempt = 0
    this.setState({ kind: 'ready', socket })
    this.flush()
  }

  private async runHandshake(socket: Socket): Promise<void> {
    const timeoutMs = this.cfg.connectTimeoutMs

    if (this.cfg.protocol === 3) {
      const helloArgs: RespArg[] = ['HELLO', '3']
      if (this.cfg.password !== undefined) {
        helloArgs.push(
          'AUTH',
          this.cfg.username ?? 'default',
          this.cfg.password,
        )
      }
      if (this.cfg.clientName !== undefined) {
        helloArgs.push('SETNAME', this.cfg.clientName)
      }

      const helloReply = await this.sendDuringHandshake(
        socket,
        helloArgs,
        timeoutMs,
      )

      if (helloReply.value.kind === 'error') {
        const isUnsupportedHello =
          helloReply.value.prefix === 'NOPROTO' ||
          (helloReply.value.prefix === 'ERR' &&
            helloReply.value.message
              .toLowerCase()
              .includes('unknown command'))

        if (isUnsupportedHello) {
          if (!this.cfg.allowResp2Fallback) {
            throw new RedisConnectionError(
              ERR_HANDSHAKE_FAILED,
              `HELLO 3 failed and RESP2 fallback is disabled: ${helloReply.value.prefix} ${helloReply.value.message}`,
              this.endpointLabel,
            )
          }
          this.protocol = 2
          await this.runResp2AuthAndSetName(socket, timeoutMs)
        } else {
          throw new RedisConnectionError(
            ERR_HANDSHAKE_FAILED,
            `HELLO 3 failed: ${helloReply.value.prefix} ${helloReply.value.message}`,
            this.endpointLabel,
          )
        }
      } else {
        this.protocol = 3
      }
    } else {
      this.protocol = 2
      await this.runResp2AuthAndSetName(socket, timeoutMs)
    }

    if (this.cfg.db > 0) {
      const selectReply = await this.sendDuringHandshake(
        socket,
        ['SELECT', String(this.cfg.db)],
        timeoutMs,
      )
      if (selectReply.value.kind === 'error') {
        throw new RedisConnectionError(
          ERR_HANDSHAKE_FAILED,
          `SELECT ${this.cfg.db} failed: ${selectReply.value.prefix} ${selectReply.value.message}`,
          this.endpointLabel,
        )
      }
    }

    if (this.cfg.readOnly) {
      const roReply = await this.sendDuringHandshake(
        socket,
        ['READONLY'],
        timeoutMs,
      )
      if (roReply.value.kind === 'error') {
        throw new RedisConnectionError(
          ERR_HANDSHAKE_FAILED,
          `READONLY failed: ${roReply.value.prefix} ${roReply.value.message}`,
          this.endpointLabel,
        )
      }
    }

    if (this.hooks.onBeforeReady !== undefined) {
      this.inBeforeReady = true
      try {
        await this.hooks.onBeforeReady(this)
      } finally {
        this.inBeforeReady = false
      }
    }
  }

  private async runResp2AuthAndSetName(
    socket: Socket,
    timeoutMs: number,
  ): Promise<void> {
    if (this.cfg.password !== undefined) {
      const authArgs: RespArg[] =
        this.cfg.username === undefined || this.cfg.username === 'default'
          ? ['AUTH', this.cfg.password]
          : ['AUTH', this.cfg.username, this.cfg.password]
      const authReply = await this.sendDuringHandshake(
        socket,
        authArgs,
        timeoutMs,
      )
      if (authReply.value.kind === 'error') {
        throw new RedisConnectionError(
          ERR_HANDSHAKE_FAILED,
          `AUTH failed: ${authReply.value.prefix} ${authReply.value.message}`,
          this.endpointLabel,
        )
      }
    }

    if (this.cfg.clientName !== undefined) {
      const nameReply = await this.sendDuringHandshake(
        socket,
        ['CLIENT', 'SETNAME', this.cfg.clientName],
        timeoutMs,
      )
      if (nameReply.value.kind === 'error') {
        throw new RedisConnectionError(
          ERR_HANDSHAKE_FAILED,
          `CLIENT SETNAME failed: ${nameReply.value.prefix} ${nameReply.value.message}`,
          this.endpointLabel,
        )
      }
    }
  }

  private sendDuringHandshake(
    socket: Socket,
    args: readonly RespArg[],
    timeoutMs: number,
  ): Promise<RespReply> {
    const bytes = this.encoder.encodeCommand(args)
    const commandName = extractCommandName(args, this.textDec)
    const deadlineAt = timeoutMs > 0 ? Date.now() + timeoutMs : 0

    return new Promise<RespReply>((resolve, reject) => {
      const op: PendingOp = {
        commandName,
        bytes,
        waiters: [],
        isBlocking: false,
        isMulti: false,
        deadlineAt,
        timeoutMs,
        inUnsent: false,
        cancelled: false,
        settled: false,
        abortSignal: undefined,
        abortListener: undefined,
        rejectOp: reject,
      }
      const waiter: CommandWaiter = {
        op,
        cancelled: false,
        onReply: (reply: RespReply): void => {
          if (op.settled || op.cancelled) {
            return
          }
          op.settled = true
          resolve(reply)
        },
      }
      op.waiters.push(waiter)
      this.inFlight.push(waiter)
      if (deadlineAt > 0) {
        this.refreshDeadlineTimer()
      }
      socket.write(bytes, this.onWriteCallback)
    })
  }

  private sendBatchDuringHandshake(
    socket: Socket,
    commands: readonly (readonly RespArg[])[],
    timeoutMs: number,
  ): Promise<readonly RespReply[]> {
    const bytes = this.encoder.encodeBatch(commands)
    const firstCmd = commands[0]
    const commandName =
      firstCmd !== undefined
        ? extractCommandName(firstCmd, this.textDec)
        : 'BATCH'
    const deadlineAt = timeoutMs > 0 ? Date.now() + timeoutMs : 0

    return new Promise<readonly RespReply[]>((resolve, reject) => {
      const count = commands.length
      const replies = new Array<RespReply | undefined>(count)
      let received = 0

      const op: PendingOp = {
        commandName,
        bytes,
        waiters: [],
        isBlocking: false,
        isMulti: false,
        deadlineAt,
        timeoutMs,
        inUnsent: false,
        cancelled: false,
        settled: false,
        abortSignal: undefined,
        abortListener: undefined,
        rejectOp: reject,
      }

      for (let i = 0; i < count; i += 1) {
        const idx = i
        const waiter: CommandWaiter = {
          op,
          cancelled: false,
          onReply: (reply: RespReply): void => {
            if (op.settled || op.cancelled) {
              return
            }
            replies[idx] = reply
            received += 1
            if (received === count) {
              op.settled = true
              const out: RespReply[] = []
              for (let k = 0; k < count; k += 1) {
                const item = replies[k]
                if (item !== undefined) {
                  out.push(item)
                }
              }
              resolve(out)
            }
          },
        }
        op.waiters.push(waiter)
        this.inFlight.push(waiter)
      }

      if (deadlineAt > 0) {
        this.refreshDeadlineTimer()
      }
      socket.write(bytes, this.onWriteCallback)
    })
  }

  private attachSocket(socket: Socket): void {
    this.activeSocket = socket
    const onData = (raw: string | Uint8Array): void => {
      this.onSocketData(socket, raw)
    }
    const onError = (err: Error): void => {
      this.handleSocketDrop(socket, err)
    }
    const onClose = (): void => {
      this.handleSocketDrop(socket, undefined)
    }
    const onDrain = (): void => {
      if (socket !== this.activeSocket) {
        return
      }
      this.writePaused = false
      this.flush()
    }

    this.boundDataListener = onData
    this.boundErrorListener = onError
    this.boundCloseListener = onClose
    this.boundDrainListener = onDrain

    socket.on('data', onData)
    socket.on('error', onError)
    socket.on('close', onClose)
    socket.on('drain', onDrain)
  }

  private teardownActiveSocket(): void {
    const socket = this.activeSocket
    if (socket === undefined) {
      return
    }
    this.activeSocket = undefined
    if (this.boundDataListener !== undefined) {
      socket.removeListener('data', this.boundDataListener)
      this.boundDataListener = undefined
    }
    if (this.boundErrorListener !== undefined) {
      socket.removeListener('error', this.boundErrorListener)
      this.boundErrorListener = undefined
    }
    if (this.boundCloseListener !== undefined) {
      socket.removeListener('close', this.boundCloseListener)
      this.boundCloseListener = undefined
    }
    if (this.boundDrainListener !== undefined) {
      socket.removeListener('drain', this.boundDrainListener)
      this.boundDrainListener = undefined
    }
    this.writePaused = false
    destroySocketQuietly(socket)
  }

  private onSocketData(socket: Socket, raw: string | Uint8Array): void {
    if (socket !== this.activeSocket) {
      return
    }
    const bytes = typeof raw === 'string' ? this.textEnc.encode(raw) : raw
    try {
      this.decoder.feed(bytes, this.onDecodedReply)
    } catch (err) {
      const protoErr =
        err instanceof RedisProtocolError
          ? err
          : new RedisProtocolError(
              ERR_INVALID_PROTOCOL,
              err instanceof Error ? err.message : String(err),
              err instanceof Error ? { cause: err } : undefined,
            )
      this.handleSocketDrop(socket, protoErr)
    }
  }

  private handleIncomingReply(reply: RespReply): void {
    if (
      this.hooks.onSubscriberReply !== undefined &&
      this.hooks.onSubscriberReply(reply)
    ) {
      return
    }
    if (reply.value.kind === 'push') {
      if (this.hooks.onSubscriberReply === undefined) {
        if (this.hooks.onPush !== undefined) {
          this.hooks.onPush(reply.value.items, reply.attrs)
        }
        return
      }
      if (
        this.hooks.onPush !== undefined &&
        this.hooks.onPush(reply.value.items, reply.attrs)
      ) {
        return
      }
    }
    const waiter = this.inFlight.shift()
    if (waiter === undefined) {
      return
    }
    if (!waiter.cancelled && !waiter.op.cancelled && !waiter.op.settled) {
      waiter.onReply(reply)
    }
    this.refreshDeadlineTimer()
    if (this.inFlight.length === 0) {
      this.notifyInFlightDrained()
    }
  }

  private scheduleFlush(): void {
    if (
      this.state.kind !== 'ready' ||
      this.writePaused ||
      this.unsent.length === 0
    ) {
      return
    }
    if (!this.cfg.autoPipelining) {
      this.flush()
      return
    }
    if (this.flushScheduled) {
      return
    }
    this.flushScheduled = true
    queueMicrotask(() => {
      this.flushScheduled = false
      this.flush()
    })
  }

  private flush(): void {
    if (
      this.state.kind !== 'ready' ||
      this.writePaused ||
      this.unsent.length === 0
    ) {
      return
    }
    const socket = this.state.socket
    socket.cork()
    try {
      while (
        this.state.kind === 'ready' &&
        this.state.socket === socket &&
        !this.writePaused &&
        this.unsent.length > 0
      ) {
        const op = this.unsent.shift()
        if (op === undefined) {
          break
        }
        op.inUnsent = false
        if (op.cancelled || op.settled) {
          continue
        }
        for (let i = 0; i < op.waiters.length; i += 1) {
          const w = op.waiters[i]
          if (w !== undefined) {
            this.inFlight.push(w)
          }
        }
        const ok = socket.write(op.bytes, this.onWriteCallback)
        if (!ok) {
          this.writePaused = true
          break
        }
      }
    } finally {
      socket.uncork()
    }
  }

  private handleSocketDrop(socket: Socket, err: Error | undefined): void {
    if (socket !== this.activeSocket) {
      return
    }
    const prevKind = this.state.kind
    this.teardownActiveSocket()
    this.loadedScripts.clear()
    this.decoder.reset()
    this.inMulti = false

    const dropErr: Error =
      err instanceof RedisError
        ? err
        : new RedisConnectionError(
            ERR_CONNECTION_CLOSED,
            err !== undefined
              ? `Connection closed (${this.endpointLabel}): ${err.message}`
              : `Connection closed (${this.endpointLabel})`,
            this.endpointLabel,
            err !== undefined ? { cause: err } : undefined,
          )

    this.rejectAllInFlight(dropErr)
    this.refreshDeadlineTimer()
    this.notifyInFlightDrained()

    if (this.hooks.onDisconnect !== undefined) {
      this.hooks.onDisconnect(err)
    }

    if (this.closing) {
      this.rejectAllUnsent(
        new RedisConnectionError(
          ERR_CLIENT_CLOSED,
          `Connection is closed (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
      this.setState({ kind: 'closed' })
      return
    }

    if (prevKind === 'handshaking') {
      this.setState({ kind: 'idle' })
      return
    }

    if (!this.cfg.reconnect) {
      this.rejectAllUnsent(dropErr)
      this.setState({ kind: 'closed' })
      return
    }

    this.scheduleReconnect()
  }

  private scheduleReconnect(): void {
    if (this.closing) {
      return
    }
    const attempt = this.reconnectAttempt + 1
    this.reconnectAttempt = attempt

    if (attempt > this.cfg.maxReconnectAttempts) {
      const limitErr = new RedisConnectionError(
        ERR_RECONNECT_LIMIT,
        `Reconnect limit (${this.cfg.maxReconnectAttempts}) exceeded (${this.endpointLabel})`,
        this.endpointLabel,
      )
      this.rejectAllUnsent(limitErr)
      this.clearDeadlineTimer()
      this.setState({ kind: 'closed' })
      return
    }

    const exp = Math.min(
      this.cfg.reconnectMaxDelayMs,
      this.cfg.reconnectBaseDelayMs * Math.pow(2, attempt - 1),
    )
    const delay = Math.floor(exp * (0.5 + Math.random() * 0.5))

    const timer = setTimeout(() => {
      void this.runReconnectAttempt()
    }, delay)
    if (this.unsent.length === 0) {
      timer.unref()
    }
    this.setState({ kind: 'reconnecting', attempt, timer })
  }

  private async runReconnectAttempt(): Promise<void> {
    if (this.closing || this.state.kind !== 'reconnecting') {
      return
    }
    try {
      await this.openAndHandshake(undefined)
    } catch {
      if (this.closing) {
        return
      }
      this.scheduleReconnect()
    }
  }

  private attachOpAbort(op: PendingOp): void {
    const signal = op.abortSignal
    if (signal === undefined) {
      return
    }
    const listener = (): void => {
      this.handleOpAbort(op)
    }
    op.abortListener = listener
    signal.addEventListener('abort', listener, { once: true })
  }

  private cleanupOpAbort(op: PendingOp): void {
    if (op.abortSignal !== undefined && op.abortListener !== undefined) {
      op.abortSignal.removeEventListener('abort', op.abortListener)
      op.abortListener = undefined
    }
  }

  private handleOpAbort(op: PendingOp): void {
    if (op.settled || op.cancelled) {
      return
    }
    op.cancelled = true
    op.settled = true
    this.cleanupOpAbort(op)
    const abortErr = createAbortError(op.abortSignal)

    if (op.inUnsent) {
      op.inUnsent = false
      this.unsent.removeOne((q) => q === op)
      op.rejectOp(abortErr)
      this.refreshDeadlineTimer()
      return
    }

    for (let i = 0; i < op.waiters.length; i += 1) {
      const w = op.waiters[i]
      if (w !== undefined) {
        w.cancelled = true
      }
    }
    op.rejectOp(abortErr)
    this.refreshDeadlineTimer()

    if (op.isMulti || op.isBlocking || this.inMulti) {
      this.disconnect()
    }
  }

  private refreshDeadlineTimer(): void {
    let earliest = Number.POSITIVE_INFINITY

    this.unsent.forEach((op) => {
      if (
        !op.cancelled &&
        !op.settled &&
        op.deadlineAt > 0 &&
        op.deadlineAt < earliest
      ) {
        earliest = op.deadlineAt
      }
    })

    this.inFlight.forEach((w) => {
      const op = w.op
      if (
        !w.cancelled &&
        !op.cancelled &&
        !op.settled &&
        op.deadlineAt > 0 &&
        op.deadlineAt < earliest
      ) {
        earliest = op.deadlineAt
      }
    })

    if (earliest === Number.POSITIVE_INFINITY) {
      this.clearDeadlineTimer()
      return
    }

    if (
      this.deadlineTimer !== undefined &&
      this.deadlineTimerAt === earliest
    ) {
      return
    }

    this.clearDeadlineTimer()
    const delay = Math.max(0, earliest - Date.now())
    this.deadlineTimerAt = earliest
    this.deadlineTimer = setTimeout(() => {
      this.deadlineTimer = undefined
      this.deadlineTimerAt = 0
      this.onDeadlineTick()
    }, delay)
  }

  private clearDeadlineTimer(): void {
    if (this.deadlineTimer !== undefined) {
      clearTimeout(this.deadlineTimer)
      this.deadlineTimer = undefined
      this.deadlineTimerAt = 0
    }
  }

  private onDeadlineTick(): void {
    const now = Date.now()
    const expiredUnsent: PendingOp[] = []

    this.unsent.forEach((op) => {
      if (
        !op.cancelled &&
        !op.settled &&
        op.deadlineAt > 0 &&
        op.deadlineAt <= now
      ) {
        expiredUnsent.push(op)
      }
    })

    for (let i = 0; i < expiredUnsent.length; i += 1) {
      const op = expiredUnsent[i]
      if (op === undefined || op.settled || op.cancelled) {
        continue
      }
      op.cancelled = true
      op.settled = true
      op.inUnsent = false
      this.unsent.removeOne((q) => q === op)
      this.cleanupOpAbort(op)
      op.rejectOp(
        new RedisTimeoutError(
          ERR_COMMAND_TIMEOUT,
          `Command ${op.commandName} timed out after ${op.timeoutMs}ms`,
          op.timeoutMs,
          op.commandName,
        ),
      )
    }

    let shouldDisconnect = false
    this.inFlight.forEach((w) => {
      const op = w.op
      if (
        !w.cancelled &&
        !op.cancelled &&
        !op.settled &&
        op.deadlineAt > 0 &&
        op.deadlineAt <= now
      ) {
        op.cancelled = true
        op.settled = true
        for (let i = 0; i < op.waiters.length; i += 1) {
          const sibling = op.waiters[i]
          if (sibling !== undefined) {
            sibling.cancelled = true
          }
        }
        this.cleanupOpAbort(op)
        op.rejectOp(
          new RedisTimeoutError(
            ERR_COMMAND_TIMEOUT,
            `Command ${op.commandName} timed out after ${op.timeoutMs}ms`,
            op.timeoutMs,
            op.commandName,
          ),
        )
        if (op.isMulti || op.isBlocking || this.inMulti) {
          shouldDisconnect = true
        }
      }
    })

    if (shouldDisconnect) {
      this.disconnect()
      return
    }
    this.refreshDeadlineTimer()
  }

  private rejectAllInFlight(err: Error): void {
    const drained = this.inFlight.drainAll()
    for (let i = 0; i < drained.length; i += 1) {
      const w = drained[i]
      if (w === undefined) {
        continue
      }
      const op = w.op
      if (op.settled || op.cancelled) {
        continue
      }
      op.settled = true
      this.cleanupOpAbort(op)
      op.rejectOp(err)
    }
  }

  private rejectAllUnsent(err: Error): void {
    const drained = this.unsent.drainAll()
    for (let i = 0; i < drained.length; i += 1) {
      const op = drained[i]
      if (op === undefined) {
        continue
      }
      op.inUnsent = false
      if (op.settled || op.cancelled) {
        continue
      }
      op.settled = true
      this.cleanupOpAbort(op)
      op.rejectOp(err)
    }
  }

  private notifyInFlightDrained(): void {
    if (this.drainResolvers.length === 0) {
      return
    }
    const resolvers = this.drainResolvers
    this.drainResolvers = []
    for (let i = 0; i < resolvers.length; i += 1) {
      const fn = resolvers[i]
      if (fn !== undefined) {
        fn()
      }
    }
  }

  private waitForInFlightDrain(timeoutMs: number): Promise<void> {
    if (this.inFlight.length === 0) {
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

      this.drainResolvers.push(finish)
      if (timeoutMs > 0) {
        timer = setTimeout(finish, timeoutMs)
      } else {
        finish()
      }
    })
  }

  private async performClose(): Promise<void> {
    if (
      this.state.kind === 'reconnecting' &&
      this.state.timer !== undefined
    ) {
      clearTimeout(this.state.timer)
    }

    const closingErr = new RedisConnectionError(
      ERR_CLIENT_CLOSED,
      `Connection is closing (${this.endpointLabel})`,
      this.endpointLabel,
    )
    this.rejectAllUnsent(closingErr)

    if (this.state.kind === 'ready' && this.inFlight.length > 0) {
      await this.waitForInFlightDrain(this.cfg.drainTimeoutMs)
    }

    if (this.state.kind === 'ready' && this.activeSocket !== undefined) {
      const quitBytes = this.encoder.encodeCommand(['QUIT'])
      try {
        this.activeSocket.write(quitBytes, ignoreSocketError)
      } catch {
        // Best-effort QUIT on close.
      }
    }

    this.clearDeadlineTimer()
    this.teardownActiveSocket()
    this.rejectAllInFlight(closingErr)
    this.loadedScripts.clear()
    this.decoder.reset()
    this.inMulti = false
    this.setState({ kind: 'closed' })
  }

  private raceWithSignal(
    promise: Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    if (signal === undefined) {
      return promise
    }
    if (signal.aborted) {
      return Promise.reject(
        new RedisConnectionError(
          ERR_CONNECTION_CLOSED,
          `Connect aborted (${this.endpointLabel})`,
          this.endpointLabel,
        ),
      )
    }
    return new Promise<void>((resolve, reject) => {
      const onAbort = (): void => {
        reject(
          new RedisConnectionError(
            ERR_CONNECTION_CLOSED,
            `Connect aborted (${this.endpointLabel})`,
            this.endpointLabel,
          ),
        )
      }
      signal.addEventListener('abort', onAbort, { once: true })
      promise.then(
        () => {
          signal.removeEventListener('abort', onAbort)
          resolve()
        },
        (err: unknown) => {
          signal.removeEventListener('abort', onAbort)
          reject(err)
        },
      )
    })
  }
}
