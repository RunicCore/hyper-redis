import { decodeReplyForSpec } from '../commands/decoders.ts'
import type {
  CommandCallOptions,
  CommandSpec,
  CommandTransport,
  PipelineResult,
} from '../commands/types.ts'
import {
  ERR_BLOCKING_ON_MULTIPLEXED,
  ERR_UNEXPECTED_REPLY,
  RedisConnectionError,
  RedisError,
  RedisProtocolError,
} from '../errors.ts'
import type { RespArg, Utf8Decoder, Utf8Encoder } from '../resp/index.ts'
import { CommandBatchBase } from './builder-base.ts'

export class RedisPipeline extends CommandBatchBase {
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
        `Blocking command ${spec.name} cannot be queued in a pipeline`,
      )
    }
    this.specs.push(spec)
    return this
  }

  async exec(
    opts?: CommandCallOptions,
  ): Promise<readonly PipelineResult<unknown>[]> {
    const count = this.specs.length
    if (count === 0) {
      return []
    }

    const batchArgs: (readonly RespArg[])[] = []
    for (let i = 0; i < count; i += 1) {
      const spec = this.specs[i]
      if (spec !== undefined) {
        batchArgs.push(spec.args)
      }
    }

    const replies = await this.transport.sendBatch(batchArgs, opts)
    if (replies.length !== count) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `Pipeline expected ${count} replies, got ${replies.length}`,
      )
    }

    const results: PipelineResult<unknown>[] = []
    for (let i = 0; i < count; i += 1) {
      const spec = this.specs[i]
      const reply = replies[i]
      if (spec === undefined || reply === undefined) {
        continue
      }
      try {
        const value = decodeReplyForSpec(
          spec,
          reply.value,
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
    return results
  }
}
