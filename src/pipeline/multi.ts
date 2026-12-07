import { decodeReplyForSpec } from '../commands/decoders.ts'
import type {
  CommandCallOptions,
  CommandSpec,
  CommandTransport,
  MultiResult,
  PipelineResult,
} from '../commands/types.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_EXECABORT,
  ERR_UNEXPECTED_REPLY,
  RedisConnectionError,
  RedisError,
  RedisProtocolError,
  RedisReplyError,
  makeReplyError,
} from '../errors.ts'
import type { RespArg, Utf8Decoder, Utf8Encoder } from '../resp/index.ts'
import { CommandBatchBase } from './builder-base.ts'

export class RedisMulti extends CommandBatchBase {
  private readonly transport: CommandTransport
  private readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private readonly specs: CommandSpec<unknown>[] = []

  constructor(transport: CommandTransport) {
    super()
    this.transport = transport
  }

  get length(): number {
    return this.specs.length
  }

  getSpecs(): readonly CommandSpec<unknown>[] {
    return this.specs.slice()
  }

  override add<T>(spec: CommandSpec<T>): this {
    if (spec.blocking) {
      throw new RedisConnectionError(
        ERR_BLOCKING_ON_MULTIPLEXED,
        `Blocking command ${spec.name} cannot be queued in MULTI/EXEC`,
      )
    }
    this.specs.push(spec)
    return this
  }

  async exec(opts?: CommandCallOptions): Promise<MultiResult> {
    const count = this.specs.length
    const batch: (readonly RespArg[])[] = [['MULTI']]
    for (let i = 0; i < count; i += 1) {
      const spec = this.specs[i]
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

    const replies = await this.transport.sendBatch(batch, batchOpts)
    const expectedLen = count + 2
    if (replies.length !== expectedLen) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `MULTI/EXEC expected ${expectedLen} replies, got ${replies.length}`,
      )
    }

    const multiReply = replies[0]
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
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        'Missing EXEC reply',
      )
    }
    if (execReply.value.kind === 'error') {
      throw makeReplyError(
        execReply.value.prefix,
        execReply.value.message,
        'EXEC',
      )
    }

    for (let i = 1; i <= count; i += 1) {
      const queuedReply = replies[i]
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
      const spec = this.specs[i]
      const item = execItems[i]
      if (spec === undefined || item === undefined) {
        continue
      }
      try {
        const value = decodeReplyForSpec(
          spec,
          item,
          this.textDec,
          this.textEnc,
        )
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
}
