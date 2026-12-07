import type { CommandCallOptions } from '../commands/types.ts'
import {
  formatEndpoint,
  type RedisConfig,
  type ResolvedRedisConfig,
} from '../config.ts'
import {
  RedisConnection,
  RingQueue,
  type ConnectionStateKind,
  type TransportConnector,
} from '../connection/index.ts'
import {
  ERR_INVALID_CONFIG,
  ERR_OFFLINE_QUEUE_FULL,
  ERR_UNEXPECTED_REPLY,
  RedisConnectionError,
  RedisProtocolError,
  makeReplyError,
} from '../errors.ts'
import type {
  RespArg,
  RespReply,
  RespValue,
  Utf8Decoder,
  Utf8Encoder,
} from '../resp/index.ts'

export type PubSubMessage =
  | {
      readonly kind: 'message'
      readonly channel: string
      readonly payload: string
      readonly bytes: Uint8Array
    }
  | {
      readonly kind: 'pmessage'
      readonly pattern: string
      readonly channel: string
      readonly payload: string
      readonly bytes: Uint8Array
    }
  | {
      readonly kind: 'smessage'
      readonly channel: string
      readonly payload: string
      readonly bytes: Uint8Array
    }
  | {
      readonly kind: 'sunsubscribe'
      readonly channel: string
      readonly count: number
    }

export interface PubSubMessagesOptions {
  readonly signal?: AbortSignal
  readonly maxBuffer?: number
  readonly onOverflow?: 'drop-oldest' | 'error'
}

export interface RedisSubscriberOptions {
  readonly connector?: TransportConnector
  readonly onDisconnect?: () => void
}

function extractString(v: RespValue, dec: Utf8Decoder): string | undefined {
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

function extractOwnedBytes(
  v: RespValue,
  enc: Utf8Encoder,
): Uint8Array | undefined {
  if (v.kind === 'bulk') {
    return v.bytes.slice()
  }
  if (v.kind === 'simple') {
    return enc.encode(v.value)
  }
  if (v.kind === 'verbatim') {
    return v.bytes.slice()
  }
  return undefined
}

function extractCount(v: RespValue): number {
  if (v.kind === 'integer') {
    return v.value
  }
  if (v.kind === 'bigint') {
    return Number(v.value)
  }
  return 0
}

function setToArray(set: ReadonlySet<string>): readonly string[] {
  const out: string[] = []
  set.forEach((item) => {
    out.push(item)
  })
  return out
}

export class RedisSubscriber {
  private readonly conn: RedisConnection
  private readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly channels: Set<string> = new Set<string>()
  private readonly patterns: Set<string> = new Set<string>()
  private readonly shardedChannels: Set<string> = new Set<string>()
  private readonly listeners: Set<(msg: PubSubMessage) => void> = new Set<
    (msg: PubSubMessage) => void
  >()
  private readonly closeHooks: Set<() => void> = new Set<() => void>()
  private readonly pendingSunsubByChannel: Map<string, number> = new Map<
    string,
    number
  >()

  constructor(
    config?: RedisConfig | ResolvedRedisConfig,
    opts?: RedisSubscriberOptions,
  ) {
    this.conn = new RedisConnection(config, {
      ...(opts?.connector !== undefined ? { connector: opts.connector } : {}),
      onSubscriberReply: (reply: RespReply): boolean =>
        this.handleSubscriberReply(reply),
      onPush: (): boolean => false,
      onBeforeReady: (conn: RedisConnection): Promise<void> =>
        this.handleBeforeReady(conn),
      onDisconnect: (): void => {
        this.pendingSunsubByChannel.clear()
        if (opts?.onDisconnect !== undefined) {
          opts.onDisconnect()
        }
        if (this.conn.isClosed) {
          this.notifyCloseHooks()
        }
      },
    })
  }

  get status(): ConnectionStateKind {
    return this.conn.status
  }

  get negotiatedProtocol(): 2 | 3 {
    return this.conn.negotiatedProtocol
  }

  get activeChannels(): ReadonlySet<string> {
    return this.channels
  }

  get activePatterns(): ReadonlySet<string> {
    return this.patterns
  }

  get activeShardedChannels(): ReadonlySet<string> {
    return this.shardedChannels
  }

  connect(signal?: AbortSignal): Promise<void> {
    return this.conn.connect(signal)
  }

  async subscribe(...channels: readonly string[]): Promise<void> {
    if (channels.length === 0) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    for (let i = 0; i < channels.length; i += 1) {
      const ch = channels[i]
      if (ch !== undefined) {
        cmds.push(['SUBSCRIBE', ch])
      }
    }
    const replies = await this.conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'SUBSCRIBE',
        )
      }
    }
    for (let i = 0; i < channels.length; i += 1) {
      const ch = channels[i]
      if (ch !== undefined) {
        this.channels.add(ch)
      }
    }
  }

  async unsubscribe(...channels: readonly string[]): Promise<void> {
    const targets: readonly string[] =
      channels.length > 0 ? channels : setToArray(this.channels)
    if (targets.length === 0) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    for (let i = 0; i < targets.length; i += 1) {
      const ch = targets[i]
      if (ch !== undefined) {
        cmds.push(['UNSUBSCRIBE', ch])
      }
    }
    const replies = await this.conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'UNSUBSCRIBE',
        )
      }
    }
    for (let i = 0; i < targets.length; i += 1) {
      const ch = targets[i]
      if (ch !== undefined) {
        this.channels.delete(ch)
      }
    }
  }

  async pSubscribe(...patterns: readonly string[]): Promise<void> {
    if (patterns.length === 0) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    for (let i = 0; i < patterns.length; i += 1) {
      const pat = patterns[i]
      if (pat !== undefined) {
        cmds.push(['PSUBSCRIBE', pat])
      }
    }
    const replies = await this.conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'PSUBSCRIBE',
        )
      }
    }
    for (let i = 0; i < patterns.length; i += 1) {
      const pat = patterns[i]
      if (pat !== undefined) {
        this.patterns.add(pat)
      }
    }
  }

  async pUnsubscribe(...patterns: readonly string[]): Promise<void> {
    const targets: readonly string[] =
      patterns.length > 0 ? patterns : setToArray(this.patterns)
    if (targets.length === 0) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    for (let i = 0; i < targets.length; i += 1) {
      const pat = targets[i]
      if (pat !== undefined) {
        cmds.push(['PUNSUBSCRIBE', pat])
      }
    }
    const replies = await this.conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'PUNSUBSCRIBE',
        )
      }
    }
    for (let i = 0; i < targets.length; i += 1) {
      const pat = targets[i]
      if (pat !== undefined) {
        this.patterns.delete(pat)
      }
    }
  }

  async sSubscribe(...channels: readonly string[]): Promise<void> {
    if (channels.length === 0) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    for (let i = 0; i < channels.length; i += 1) {
      const ch = channels[i]
      if (ch !== undefined) {
        cmds.push(['SSUBSCRIBE', ch])
      }
    }
    const replies = await this.conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'SSUBSCRIBE',
        )
      }
    }
    for (let i = 0; i < channels.length; i += 1) {
      const ch = channels[i]
      if (ch !== undefined) {
        this.shardedChannels.add(ch)
      }
    }
  }

  async sUnsubscribe(...channels: readonly string[]): Promise<void> {
    const targets: readonly string[] =
      channels.length > 0 ? channels : setToArray(this.shardedChannels)
    if (targets.length === 0) {
      return
    }
    const count = targets.length
    for (let i = 0; i < count; i += 1) {
      const ch = targets[i]
      if (ch !== undefined) {
        this.pendingSunsubByChannel.set(
          ch,
          (this.pendingSunsubByChannel.get(ch) ?? 0) + 1,
        )
      }
    }
    let batchCompleted = false
    try {
      const cmds: (readonly RespArg[])[] = []
      for (let i = 0; i < count; i += 1) {
        const ch = targets[i]
        if (ch !== undefined) {
          cmds.push(['SUNSUBSCRIBE', ch])
        }
      }
      const replies = await this.conn.sendBatch(cmds)
      batchCompleted = true
      let firstError: Error | undefined
      for (let i = 0; i < replies.length; i += 1) {
        const reply = replies[i]
        if (reply !== undefined && reply.value.kind === 'error') {
          const ch = targets[i]
          if (ch !== undefined) {
            this.decrementPendingSunsub(ch)
          }
          if (firstError === undefined) {
            firstError = makeReplyError(
              reply.value.prefix,
              reply.value.message,
              'SUNSUBSCRIBE',
            )
          }
        }
      }
      if (firstError !== undefined) {
        throw firstError
      }
      for (let i = 0; i < count; i += 1) {
        const ch = targets[i]
        if (ch !== undefined) {
          this.shardedChannels.delete(ch)
        }
      }
    } finally {
      if (!batchCompleted) {
        for (let i = 0; i < count; i += 1) {
          const ch = targets[i]
          if (ch !== undefined) {
            this.decrementPendingSunsub(ch)
          }
        }
      }
    }
  }

  async ping(message?: string, opts?: CommandCallOptions): Promise<string> {
    const args: RespArg[] = message !== undefined ? ['PING', message] : ['PING']
    const reply = await this.conn.sendRaw(args, opts)
    const val = reply.value
    if (val.kind === 'error') {
      throw makeReplyError(val.prefix, val.message, 'PING')
    }
    if (val.kind === 'simple') {
      return val.value
    }
    if (val.kind === 'bulk') {
      return this.textDec.decode(val.bytes)
    }
    if (val.kind === 'array' || val.kind === 'push') {
      const tagVal = val.items[0]
      const payloadVal = val.items[1]
      if (
        val.items.length >= 2 &&
        tagVal !== undefined &&
        payloadVal !== undefined
      ) {
        const tag = extractString(tagVal, this.textDec)
        const payload = extractString(payloadVal, this.textDec)
        if (
          tag !== undefined &&
          tag.toLowerCase() === 'pong' &&
          payload !== undefined
        ) {
          return payload
        }
      }
    }
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      `Unexpected PING reply kind: ${val.kind}`,
    )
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
        formatEndpoint(this.conn.endpoint),
      )
    }
    const onOverflow = opts?.onOverflow ?? 'drop-oldest'
    const signal = opts?.signal

    const queue = new RingQueue<PubSubMessage>()
    let done = this.conn.isClosed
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
            `Pub/Sub message buffer overflow (maxBuffer=${maxBuffer})`,
            formatEndpoint(this.conn.endpoint),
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
        if (done || this.conn.isClosed) {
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

  async close(): Promise<void> {
    await this.conn.close()
    this.notifyCloseHooks()
  }

  disconnect(): void {
    this.conn.disconnect()
    this.notifyCloseHooks()
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private dispatchMessage(msg: PubSubMessage): void {
    this.listeners.forEach((listener) => {
      listener(msg)
    })
  }

  private notifyCloseHooks(): void {
    this.closeHooks.forEach((hook) => {
      hook()
    })
  }

  private decrementPendingSunsub(channel: string): void {
    const current = this.pendingSunsubByChannel.get(channel)
    if (current === undefined) {
      return
    }
    if (current <= 1) {
      this.pendingSunsubByChannel.delete(channel)
    } else {
      this.pendingSunsubByChannel.set(channel, current - 1)
    }
  }

  private handleSubscriberReply(reply: RespReply): boolean {
    const val = reply.value
    if (val.kind !== 'array' && val.kind !== 'push') {
      return false
    }
    const isPush = val.kind === 'push'
    const items = val.items
    const first = items[0]
    if (first === undefined) {
      return isPush
    }
    const rawTag = extractString(first, this.textDec)
    if (rawTag === undefined) {
      return isPush
    }
    const tag = rawTag.toLowerCase()

    switch (tag) {
      case 'message': {
        const chVal = items[1]
        const dataVal = items[2]
        if (chVal !== undefined && dataVal !== undefined) {
          const channel = extractString(chVal, this.textDec)
          const bytes = extractOwnedBytes(dataVal, this.textEnc)
          if (channel !== undefined && bytes !== undefined) {
            const payload = this.textDec.decode(bytes)
            this.dispatchMessage({
              kind: 'message',
              channel,
              payload,
              bytes,
            })
          }
        }
        return true
      }

      case 'pmessage': {
        const patVal = items[1]
        const chVal = items[2]
        const dataVal = items[3]
        if (
          patVal !== undefined &&
          chVal !== undefined &&
          dataVal !== undefined
        ) {
          const pattern = extractString(patVal, this.textDec)
          const channel = extractString(chVal, this.textDec)
          const bytes = extractOwnedBytes(dataVal, this.textEnc)
          if (
            pattern !== undefined &&
            channel !== undefined &&
            bytes !== undefined
          ) {
            const payload = this.textDec.decode(bytes)
            this.dispatchMessage({
              kind: 'pmessage',
              pattern,
              channel,
              payload,
              bytes,
            })
          }
        }
        return true
      }

      case 'smessage': {
        const chVal = items[1]
        const dataVal = items[2]
        if (chVal !== undefined && dataVal !== undefined) {
          const channel = extractString(chVal, this.textDec)
          const bytes = extractOwnedBytes(dataVal, this.textEnc)
          if (channel !== undefined && bytes !== undefined) {
            const payload = this.textDec.decode(bytes)
            this.dispatchMessage({
              kind: 'smessage',
              channel,
              payload,
              bytes,
            })
          }
        }
        return true
      }

      case 'sunsubscribe': {
        const chVal = items[1]
        const countVal = items[2]
        const channel =
          chVal !== undefined ? (extractString(chVal, this.textDec) ?? '') : ''
        const pending = this.pendingSunsubByChannel.get(channel) ?? 0
        if (pending > 0) {
          this.decrementPendingSunsub(channel)
          return false
        }
        const count = countVal !== undefined ? extractCount(countVal) : 0
        this.shardedChannels.delete(channel)
        this.dispatchMessage({
          kind: 'sunsubscribe',
          channel,
          count,
        })
        return true
      }

      case 'subscribe':
      case 'unsubscribe':
      case 'psubscribe':
      case 'punsubscribe':
      case 'ssubscribe':
      case 'pong':
        return false

      default:
        return isPush
    }
  }

  private async handleBeforeReady(conn: RedisConnection): Promise<void> {
    if (
      this.channels.size + this.patterns.size + this.shardedChannels.size ===
      0
    ) {
      return
    }
    const cmds: (readonly RespArg[])[] = []
    this.channels.forEach((ch) => {
      cmds.push(['SUBSCRIBE', ch])
    })
    this.patterns.forEach((pat) => {
      cmds.push(['PSUBSCRIBE', pat])
    })
    this.shardedChannels.forEach((ch) => {
      cmds.push(['SSUBSCRIBE', ch])
    })
    const replies = await conn.sendBatch(cmds)
    for (let i = 0; i < replies.length; i += 1) {
      const reply = replies[i]
      if (reply !== undefined && reply.value.kind === 'error') {
        throw makeReplyError(
          reply.value.prefix,
          reply.value.message,
          'SUBSCRIBE',
        )
      }
    }
  }
}

export function createSubscriber(
  config?: RedisConfig,
  opts?: RedisSubscriberOptions,
): RedisSubscriber {
  return new RedisSubscriber(config, opts)
}
