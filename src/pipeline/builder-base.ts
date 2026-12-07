import { decodeRaw } from '../commands/decoders.ts'
import {
  decrBySpec,
  decrSpec,
  delSpec,
  echoSpec,
  existsSpec,
  expireSpec,
  getBytesSpec,
  getSpec,
  hDelSpec,
  hGetAllSpec,
  hGetBytesSpec,
  hGetSpec,
  hIncrBySpec,
  hSetSpec,
  incrBySpec,
  incrSpec,
  lLenSpec,
  lPopSpec,
  lPushSpec,
  lRangeSpec,
  mGetSpec,
  mSetSpec,
  pExpireSpec,
  pTtlSpec,
  persistSpec,
  pfAddSpec,
  pfCountSpec,
  pingSpec,
  rPopSpec,
  rPushSpec,
  sAddSpec,
  sCardSpec,
  sIsMemberSpec,
  sMembersSpec,
  sRemSpec,
  setGetSpec,
  setSpec,
  ttlSpec,
  unlinkSpec,
  xAddSpec,
  xLenSpec,
  xRangeSpec,
  zAddSpec,
  zCardSpec,
  zRangeSpec,
  zRangeWithScoresSpec,
  zRankSpec,
  zRemSpec,
  zScoreSpec,
} from '../commands/specs.ts'
import type {
  CommandSpec,
  RedisKey,
  ScoredMember,
  SetOptions,
  XAddOptions,
  ZAddOptions,
  ZRangeOptions,
} from '../commands/types.ts'
import type { RespArg } from '../resp/index.ts'

export abstract class CommandBatchBase {
  abstract add<T>(spec: CommandSpec<T>): this

  get(key: RedisKey): this {
    return this.add(getSpec(key))
  }

  getBytes(key: RedisKey): this {
    return this.add(getBytesSpec(key))
  }

  set(key: RedisKey, value: RespArg, opts?: SetOptions): this {
    return this.add(setSpec(key, value, opts))
  }

  setGet(key: RedisKey, value: RespArg, opts?: SetOptions): this {
    return this.add(setGetSpec(key, value, opts))
  }

  mGet(keys: readonly RedisKey[]): this {
    return this.add(mGetSpec(keys))
  }

  mSet(
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
  ): this {
    return this.add(mSetSpec(entries))
  }

  del(keys: readonly RedisKey[]): this {
    return this.add(delSpec(keys))
  }

  unlink(keys: readonly RedisKey[]): this {
    return this.add(unlinkSpec(keys))
  }

  exists(keys: readonly RedisKey[]): this {
    return this.add(existsSpec(keys))
  }

  incr(key: RedisKey): this {
    return this.add(incrSpec(key))
  }

  incrBy(key: RedisKey, increment: number): this {
    return this.add(incrBySpec(key, increment))
  }

  decr(key: RedisKey): this {
    return this.add(decrSpec(key))
  }

  decrBy(key: RedisKey, decrement: number): this {
    return this.add(decrBySpec(key, decrement))
  }

  expire(
    key: RedisKey,
    seconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
  ): this {
    return this.add(expireSpec(key, seconds, condition))
  }

  pExpire(
    key: RedisKey,
    milliseconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
  ): this {
    return this.add(pExpireSpec(key, milliseconds, condition))
  }

  ttl(key: RedisKey): this {
    return this.add(ttlSpec(key))
  }

  pTtl(key: RedisKey): this {
    return this.add(pTtlSpec(key))
  }

  persist(key: RedisKey): this {
    return this.add(persistSpec(key))
  }

  hGet(key: RedisKey, field: RedisKey): this {
    return this.add(hGetSpec(key, field))
  }

  hGetBytes(key: RedisKey, field: RedisKey): this {
    return this.add(hGetBytesSpec(key, field))
  }

  hSet(
    key: RedisKey,
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
  ): this {
    return this.add(hSetSpec(key, entries))
  }

  hGetAll(key: RedisKey): this {
    return this.add(hGetAllSpec(key))
  }

  hDel(key: RedisKey, fields: readonly RedisKey[]): this {
    return this.add(hDelSpec(key, fields))
  }

  hIncrBy(key: RedisKey, field: RedisKey, increment: number): this {
    return this.add(hIncrBySpec(key, field, increment))
  }

  lPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(lPushSpec(key, values))
  }

  rPush(key: RedisKey, values: readonly RespArg[]): this {
    return this.add(rPushSpec(key, values))
  }

  lPop(key: RedisKey): this {
    return this.add(lPopSpec(key))
  }

  rPop(key: RedisKey): this {
    return this.add(rPopSpec(key))
  }

  lRange(key: RedisKey, start: number, stop: number): this {
    return this.add(lRangeSpec(key, start, stop))
  }

  lLen(key: RedisKey): this {
    return this.add(lLenSpec(key))
  }

  sAdd(key: RedisKey, members: readonly RespArg[]): this {
    return this.add(sAddSpec(key, members))
  }

  sRem(key: RedisKey, members: readonly RespArg[]): this {
    return this.add(sRemSpec(key, members))
  }

  sMembers(key: RedisKey): this {
    return this.add(sMembersSpec(key))
  }

  sIsMember(key: RedisKey, member: RespArg): this {
    return this.add(sIsMemberSpec(key, member))
  }

  sCard(key: RedisKey): this {
    return this.add(sCardSpec(key))
  }

  zAdd(
    key: RedisKey,
    members: readonly ScoredMember[],
    opts?: ZAddOptions,
  ): this {
    return this.add(zAddSpec(key, members, opts))
  }

  zRem(key: RedisKey, members: readonly RespArg[]): this {
    return this.add(zRemSpec(key, members))
  }

  zScore(key: RedisKey, member: RespArg): this {
    return this.add(zScoreSpec(key, member))
  }

  zRank(key: RedisKey, member: RespArg): this {
    return this.add(zRankSpec(key, member))
  }

  zRange(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    opts?: ZRangeOptions,
  ): this {
    return this.add(zRangeSpec(key, start, stop, opts))
  }

  zRangeWithScores(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    opts?: ZRangeOptions,
  ): this {
    return this.add(zRangeWithScoresSpec(key, start, stop, opts))
  }

  zCard(key: RedisKey): this {
    return this.add(zCardSpec(key))
  }

  xAdd(
    key: RedisKey,
    fields:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
    opts?: XAddOptions,
  ): this {
    return this.add(xAddSpec(key, fields, opts))
  }

  xRange(
    key: RedisKey,
    start: string,
    end: string,
    count?: number,
  ): this {
    return this.add(xRangeSpec(key, start, end, count))
  }

  xLen(key: RedisKey): this {
    return this.add(xLenSpec(key))
  }

  pfAdd(key: RedisKey, elements: readonly RespArg[]): this {
    return this.add(pfAddSpec(key, elements))
  }

  pfCount(keys: readonly RedisKey[]): this {
    return this.add(pfCountSpec(keys))
  }

  ping(message?: string): this {
    return this.add(pingSpec(message))
  }

  echo(message: string): this {
    return this.add(echoSpec(message))
  }

  raw(name: string, ...args: RespArg[]): this {
    return this.add({
      name,
      args: [name, ...args],
      access: 'write',
      blocking: false,
      keys: { kind: 'none' },
      decode: decodeRaw,
    })
  }
}
