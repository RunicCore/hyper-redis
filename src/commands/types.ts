import type { RedisError } from '../errors.ts'
import type {
  RespArg,
  RespReply,
  RespValue,
  Utf8Decoder,
  Utf8Encoder,
} from '../resp/index.ts'

export type RedisKey = string | Uint8Array

export type CommandAccess = 'read' | 'write' | 'admin'

export type KeySpec =
  | { readonly kind: 'none' }
  | { readonly kind: 'single'; readonly key: RedisKey }
  | { readonly kind: 'multi'; readonly keys: readonly RedisKey[] }

export interface CommandSpec<T> {
  readonly name: string
  readonly args: readonly RespArg[]
  readonly access: CommandAccess
  readonly blocking: boolean
  readonly keys: KeySpec
  readonly decode: (
    reply: RespValue,
    dec?: Utf8Decoder,
    enc?: Utf8Encoder,
  ) => T
}

export interface CommandCallOptions {
  readonly signal?: AbortSignal
  readonly timeoutMs?: number
}

export type PipelineResult<T> =
  | { readonly kind: 'ok'; readonly value: T }
  | { readonly kind: 'err'; readonly error: RedisError }

export type MultiResult =
  | { readonly kind: 'ok'; readonly results: readonly PipelineResult<unknown>[] }
  | { readonly kind: 'aborted' }

export interface CommandTransport {
  sendRaw(
    args: readonly RespArg[],
    opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isBlocking?: boolean
      readonly isMulti?: boolean
    },
  ): Promise<RespReply>
  sendBatch(
    commands: readonly (readonly RespArg[])[],
    opts?: {
      readonly signal?: AbortSignal
      readonly timeoutMs?: number
      readonly isMulti?: boolean
    },
  ): Promise<readonly RespReply[]>
  hasLoadedScript(sha: string): boolean
  markScriptLoaded(sha: string): void
}

// --- Command options & result types ---

export type SetTtl =
  | { readonly kind: 'ex' | 'px' | 'exAt' | 'pxAt'; readonly value: number }
  | { readonly kind: 'keepTtl' }

export interface SetOptions {
  readonly ttl?: SetTtl
  readonly condition?: 'nx' | 'xx'
}

export interface GetExOptions {
  readonly ttl?:
    | { readonly kind: 'ex' | 'px' | 'exAt' | 'pxAt'; readonly value: number }
    | { readonly kind: 'persist' }
}

export interface BitCountRange {
  readonly start: number
  readonly end: number
  readonly unit?: 'byte' | 'bit'
}

export type BitOpOperation = 'AND' | 'OR' | 'XOR' | 'NOT'

export interface BitPosOptions {
  readonly start?: number
  readonly end?: number
  readonly unit?: 'byte' | 'bit'
}

export type BitFieldOp =
  | {
      readonly kind: 'get'
      readonly encoding: string
      readonly offset: number | string
    }
  | {
      readonly kind: 'set'
      readonly encoding: string
      readonly offset: number | string
      readonly value: number
    }
  | {
      readonly kind: 'incrBy'
      readonly encoding: string
      readonly offset: number | string
      readonly increment: number
    }
  | {
      readonly kind: 'overflow'
      readonly mode: 'WRAP' | 'SAT' | 'FAIL'
    }

export interface CopyOptions {
  readonly db?: number
  readonly replace?: boolean
}

export interface RestoreOptions {
  readonly replace?: boolean
  readonly absTtl?: boolean
  readonly idleTime?: number
  readonly freq?: number
}

export type ListDirection = 'LEFT' | 'RIGHT'

export interface LPosOptions {
  readonly rank?: number
  readonly count?: number
  readonly maxLen?: number
}

export interface ScoredMember {
  readonly member: string
  readonly score: number
}

export interface ZAddOptions {
  readonly condition?: 'nx' | 'xx'
  readonly comparison?: 'gt' | 'lt'
  readonly ch?: boolean
  readonly incr?: boolean
}

export interface ZRangeOptions {
  readonly by?: 'score' | 'lex'
  readonly rev?: boolean
  readonly limit?: {
    readonly offset: number
    readonly count: number
  }
}

export interface ZAggregateOptions {
  readonly weights?: readonly number[]
  readonly aggregate?: 'SUM' | 'MIN' | 'MAX'
}

export interface ScanOptions {
  readonly match?: string
  readonly count?: number
  readonly type?: string
}

export interface ScanResult {
  readonly cursor: string
  readonly items: readonly string[]
}

export interface PairScanResult {
  readonly cursor: string
  readonly entries: ReadonlyMap<string, string>
}

export interface ScoredScanResult {
  readonly cursor: string
  readonly items: readonly ScoredMember[]
}

export interface StreamEntry {
  readonly id: string
  readonly fields: ReadonlyMap<string, string>
}

export interface StreamReadResult {
  readonly stream: string
  readonly entries: readonly StreamEntry[]
}

export interface StreamTrimStrategy {
  readonly kind: 'maxLen' | 'minId'
  readonly threshold: number | string
  readonly exact?: boolean
  readonly limit?: number
}

export interface XAddOptions {
  readonly id?: string
  readonly noMkStream?: boolean
  readonly trim?: StreamTrimStrategy
}

export interface XReadStream {
  readonly key: RedisKey
  readonly id: string
}

export interface XReadOptions {
  readonly count?: number
}

export interface XReadBlockOptions {
  readonly blockMs: number
  readonly count?: number
}

export interface XReadGroupOptions {
  readonly count?: number
  readonly noAck?: boolean
}

export interface XReadGroupBlockOptions {
  readonly blockMs: number
  readonly count?: number
  readonly noAck?: boolean
}

export interface XGroupCreateOptions {
  readonly mkStream?: boolean
  readonly entriesRead?: number
}

export interface XPendingRangeOptions {
  readonly start: string
  readonly end: string
  readonly count: number
  readonly consumer?: string
  readonly idleMs?: number
}

export interface XClaimOptions {
  readonly idleMs?: number
  readonly timeMs?: number
  readonly retryCount?: number
  readonly force?: boolean
  readonly justId?: boolean
}

export interface XAutoClaimOptions {
  readonly count?: number
  readonly justId?: boolean
}

export interface XAutoClaimResult {
  readonly nextId: string
  readonly entries: readonly StreamEntry[]
  readonly deletedIds: readonly string[]
}

export type GeoUnit = 'm' | 'km' | 'ft' | 'mi'

export interface GeoCoord {
  readonly longitude: number
  readonly latitude: number
}

export interface GeoMember {
  readonly longitude: number
  readonly latitude: number
  readonly member: string
}

export interface GeoAddOptions {
  readonly condition?: 'nx' | 'xx'
  readonly ch?: boolean
}

export type GeoSearchFrom =
  | { readonly kind: 'member'; readonly member: string }
  | { readonly kind: 'lonLat'; readonly longitude: number; readonly latitude: number }

export type GeoSearchBy =
  | { readonly kind: 'radius'; readonly radius: number; readonly unit: GeoUnit }
  | {
      readonly kind: 'box'
      readonly width: number
      readonly height: number
      readonly unit: GeoUnit
    }

export interface GeoSearchOptions {
  readonly from: GeoSearchFrom
  readonly by: GeoSearchBy
  readonly sort?: 'ASC' | 'DESC'
  readonly count?: number
  readonly any?: boolean
}

export interface HExpireOptions {
  readonly condition?: 'nx' | 'xx' | 'gt' | 'lt'
}

export interface KeyValuePair {
  readonly key: string
  readonly value: string
}

export interface KeyValueBytesPair {
  readonly key: string
  readonly value: Uint8Array
}

export interface KeyedScoredMember {
  readonly key: string
  readonly member: string
  readonly score: number
}

export interface BMPopResult {
  readonly key: string
  readonly elements: readonly string[]
}

export type RedisRole =
  | {
      readonly kind: 'master'
      readonly replicationOffset: number
      readonly replicas: readonly {
        readonly host: string
        readonly port: number
        readonly offset: number
      }[]
    }
  | {
      readonly kind: 'slave'
      readonly host: string
      readonly port: number
      readonly state: string
      readonly offset: number
    }
  | {
      readonly kind: 'sentinel'
      readonly masters: readonly string[]
    }

export interface RedisTime {
  readonly seconds: number
  readonly microseconds: number
}
