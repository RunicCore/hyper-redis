import {
  prepare,
  runDecode,
  runEncode,
  type PlanOf,
  type Program,
} from '@hyperts/schema'
import type {
  CommandCallOptions,
  RedisKey,
  SetOptions,
} from './commands/types.ts'
import {
  ERR_SCHEMA_DECODE,
  ERR_SCHEMA_ENCODE,
  ERR_SCHEMA_JSON,
  RedisSchemaError,
} from './errors.ts'
import type { RespArg } from './resp/types.ts'

export interface RedisStringStore {
  get(key: RedisKey, opts?: CommandCallOptions): Promise<string | null>
  set(
    key: RedisKey,
    value: RespArg,
    setOpts?: SetOptions,
    callOpts?: CommandCallOptions,
  ): Promise<boolean>
  mGet(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly (string | null)[]>
  del(keys: readonly RedisKey[], opts?: CommandCallOptions): Promise<number>
}

export interface TypedStoreOptions {
  readonly prefix?: string
}

export class TypedRedisStore<T> {
  private readonly store: RedisStringStore
  private readonly program: Program
  private readonly prefix: string

  constructor(store: RedisStringStore, program: Program, prefix: string) {
    this.store = store
    this.program = program
    this.prefix = prefix
  }

  private decodeRaw(raw: string): T {
    let parsed: unknown
    try {
      parsed = JSON.parse(raw)
    } catch (err: unknown) {
      throw new RedisSchemaError(
        ERR_SCHEMA_JSON,
        'Stored Redis value is not valid JSON',
        [],
        { cause: err },
      )
    }
    const decoded = runDecode<T>(this.program, parsed)
    if ('issues' in decoded) {
      throw new RedisSchemaError(
        ERR_SCHEMA_DECODE,
        'Stored Redis value failed schema decode validation',
        decoded.issues,
      )
    }
    return decoded.value
  }

  async get(key: string, opts?: CommandCallOptions): Promise<T | null> {
    const raw = await this.store.get(this.prefix + key, opts)
    if (raw === null) {
      return null
    }
    return this.decodeRaw(raw)
  }

  async set(
    key: string,
    value: T,
    setOpts?: SetOptions,
    callOpts?: CommandCallOptions,
  ): Promise<boolean> {
    const encoded = runEncode(this.program, value)
    if ('issues' in encoded) {
      throw new RedisSchemaError(
        ERR_SCHEMA_ENCODE,
        'Value failed schema encode validation',
        encoded.issues,
      )
    }
    return this.store.set(
      this.prefix + key,
      JSON.stringify(encoded.value),
      setOpts,
      callOpts,
    )
  }

  async mGet(
    keys: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<readonly (T | null)[]> {
    if (keys.length === 0) {
      return []
    }
    const prefixed: string[] = []
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined) {
        prefixed.push(this.prefix + k)
      }
    }
    const raws = await this.store.mGet(prefixed, opts)
    const out: (T | null)[] = []
    for (let i = 0; i < raws.length; i += 1) {
      const raw = raws[i]
      if (raw === undefined || raw === null) {
        out.push(null)
      } else {
        out.push(this.decodeRaw(raw))
      }
    }
    return out
  }

  del(keys: readonly string[], opts?: CommandCallOptions): Promise<number> {
    if (keys.length === 0) {
      return Promise.resolve(0)
    }
    const prefixed: string[] = []
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined) {
        prefixed.push(this.prefix + k)
      }
    }
    return this.store.del(prefixed, opts)
  }
}

export function typedStore<T>(
  store: RedisStringStore,
  opts?: TypedStoreOptions,
  plan?: PlanOf<T>,
): TypedRedisStore<T> {
  if (plan === undefined) {
    throw new RedisSchemaError(
      ERR_SCHEMA_DECODE,
      'typedStore requires a PlanOf<T> argument when not compiled with HyperTS',
      [],
    )
  }
  const program = prepare<T>(plan)
  return new TypedRedisStore<T>(store, program, opts?.prefix ?? '')
}
