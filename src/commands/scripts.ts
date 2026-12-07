import { createHash } from '#crypto'
import { ERR_NOSCRIPT, RedisReplyError, makeReplyError } from '../errors.ts'
import type {
  RespArg,
  RespValue,
  Utf8Decoder,
  Utf8Encoder,
} from '../resp/index.ts'
import { decodeReplyForSpec } from './decoders.ts'
import type {
  CommandCallOptions,
  CommandSpec,
  CommandTransport,
  KeySpec,
  RedisKey,
} from './types.ts'

export interface ScriptDefinition<T> {
  readonly source: string
  readonly access: 'read' | 'write'
  readonly decode: (
    reply: RespValue,
    dec?: Utf8Decoder,
    enc?: Utf8Encoder,
  ) => T
}

export interface RedisScript<T> {
  readonly source: string
  readonly sha1: string
  readonly access: 'read' | 'write'
  readonly decode: (
    reply: RespValue,
    dec?: Utf8Decoder,
    enc?: Utf8Encoder,
  ) => T
  evalShaSpec(
    keys: readonly RedisKey[],
    args: readonly RespArg[],
  ): CommandSpec<T>
  evalSpec(keys: readonly RedisKey[], args: readonly RespArg[]): CommandSpec<T>
}

function scriptKeySpec(keys: readonly RedisKey[]): KeySpec {
  if (keys.length === 0) {
    return { kind: 'none' }
  }
  return { kind: 'multi', keys }
}

class CompiledRedisScript<T> implements RedisScript<T> {
  readonly source: string
  readonly sha1: string
  readonly access: 'read' | 'write'
  readonly decode: (
    reply: RespValue,
    dec?: Utf8Decoder,
    enc?: Utf8Encoder,
  ) => T

  constructor(
    source: string,
    sha1: string,
    access: 'read' | 'write',
    decode: (reply: RespValue, dec?: Utf8Decoder, enc?: Utf8Encoder) => T,
  ) {
    this.source = source
    this.sha1 = sha1
    this.access = access
    this.decode = decode
  }

  evalShaSpec(
    keys: readonly RedisKey[],
    args: readonly RespArg[],
  ): CommandSpec<T> {
    const cmd = this.access === 'read' ? 'EVALSHA_RO' : 'EVALSHA'
    return {
      name: cmd,
      args: [cmd, this.sha1, keys.length, ...keys, ...args],
      access: this.access,
      blocking: false,
      keys: scriptKeySpec(keys),
      decode: this.decode,
    }
  }

  evalSpec(
    keys: readonly RedisKey[],
    args: readonly RespArg[],
  ): CommandSpec<T> {
    const cmd = this.access === 'read' ? 'EVAL_RO' : 'EVAL'
    return {
      name: cmd,
      args: [cmd, this.source, keys.length, ...keys, ...args],
      access: this.access,
      blocking: false,
      keys: scriptKeySpec(keys),
      decode: this.decode,
    }
  }
}

export function defineScript<T>(def: ScriptDefinition<T>): RedisScript<T> {
  const sha1 = createHash('sha1').update(def.source).digest('hex')
  return new CompiledRedisScript<T>(def.source, sha1, def.access, def.decode)
}

export async function executeScript<T>(
  transport: CommandTransport,
  script: RedisScript<T>,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
  opts?: CommandCallOptions,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): Promise<T> {
  if (transport.hasLoadedScript(script.sha1)) {
    const shaSpec = script.evalShaSpec(keys, args)
    try {
      const reply = await transport.sendRaw(shaSpec.args, opts)
      if (reply.value.kind === 'error') {
        const err = makeReplyError(
          reply.value.prefix,
          reply.value.message,
          shaSpec.name,
        )
        if (err.code !== ERR_NOSCRIPT) {
          throw err
        }
      } else {
        return shaSpec.decode(reply.value, dec, enc)
      }
    } catch (err: unknown) {
      if (!(err instanceof RedisReplyError && err.code === ERR_NOSCRIPT)) {
        throw err
      }
    }
  }

  const evalSpec = script.evalSpec(keys, args)
  const fallbackReply = await transport.sendRaw(evalSpec.args, opts)
  const decoded = decodeReplyForSpec(evalSpec, fallbackReply.value, dec, enc)
  transport.markScriptLoaded(script.sha1)
  return decoded
}
