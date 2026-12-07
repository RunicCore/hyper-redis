import { ERR_INVALID_CONFIG, RedisConnectionError } from '../errors.ts'
import type { RespArg, RespValue } from '../resp/index.ts'
import {
  decodeBMPopResult,
  decodeBigInt,
  decodeBitField,
  decodeBool,
  decodeBoolArray,
  decodeBytesArray,
  decodeBytesMap,
  decodeFloat,
  decodeGeoPos,
  decodeInt,
  decodeIntArray,
  decodeKeyValuePair,
  decodeKeyedScoredMember,
  decodeNullableBytes,
  decodeNullableBytesArray,
  decodeNullableFloat,
  decodeNullableFloatArray,
  decodeNullableInt,
  decodeNullableString,
  decodeNullableStringArray,
  decodeNullableStringArrayOrNull,
  decodeOk,
  decodeOkOrNull,
  decodePairScanResult,
  decodeRaw,
  decodeRole,
  decodeScanResult,
  decodeScoredMembers,
  decodeScoredScanResult,
  decodeStreamEntries,
  decodeStreamRead,
  decodeString,
  decodeStringArray,
  decodeStringMap,
  decodeStringSet,
  decodeTime,
  decodeXAutoClaimResult,
} from './decoders.ts'
import type {
  BMPopResult,
  BitCountRange,
  BitFieldOp,
  BitOpOperation,
  BitPosOptions,
  CommandSpec,
  CopyOptions,
  GeoAddOptions,
  GeoCoord,
  GeoMember,
  GeoSearchOptions,
  GeoUnit,
  GetExOptions,
  HExpireOptions,
  KeySpec,
  KeyValuePair,
  KeyedScoredMember,
  LPosOptions,
  ListDirection,
  PairScanResult,
  RedisKey,
  RedisRole,
  RedisTime,
  RestoreOptions,
  ScanOptions,
  ScanResult,
  ScoredMember,
  ScoredScanResult,
  SetOptions,
  StreamEntry,
  StreamReadResult,
  StreamTrimStrategy,
  XAddOptions,
  XAutoClaimOptions,
  XAutoClaimResult,
  XClaimOptions,
  XGroupCreateOptions,
  XPendingRangeOptions,
  XReadBlockOptions,
  XReadGroupBlockOptions,
  XReadGroupOptions,
  XReadOptions,
  XReadStream,
  ZAddOptions,
  ZAggregateOptions,
  ZRangeOptions,
} from './types.ts'

function noKeys(): KeySpec {
  return { kind: 'none' }
}

function singleKey(key: RedisKey): KeySpec {
  return { kind: 'single', key }
}

function multiKeys(keys: readonly RedisKey[]): KeySpec {
  if (keys.length === 0) {
    return { kind: 'none' }
  }
  return { kind: 'multi', keys }
}

function requireNonEmptyKeys(cmd: string, keys: readonly RedisKey[]): void {
  if (keys.length === 0) {
    throw new RedisConnectionError(
      ERR_INVALID_CONFIG,
      `${cmd} requires at least one key`,
    )
  }
}

function appendSetOptions(args: RespArg[], opts?: SetOptions): void {
  if (opts === undefined) {
    return
  }
  if (opts.ttl !== undefined) {
    switch (opts.ttl.kind) {
      case 'ex':
        args.push('EX', opts.ttl.value)
        break
      case 'px':
        args.push('PX', opts.ttl.value)
        break
      case 'exAt':
        args.push('EXAT', opts.ttl.value)
        break
      case 'pxAt':
        args.push('PXAT', opts.ttl.value)
        break
      case 'keepTtl':
        args.push('KEEPTTL')
        break
    }
  }
  if (opts.condition === 'nx') {
    args.push('NX')
  } else if (opts.condition === 'xx') {
    args.push('XX')
  }
}

function appendZRangeOptions(args: RespArg[], opts?: ZRangeOptions): void {
  if (opts === undefined) {
    return
  }
  if (opts.by === 'score') {
    args.push('BYSCORE')
  } else if (opts.by === 'lex') {
    args.push('BYLEX')
  }
  if (opts.rev === true) {
    args.push('REV')
  }
  if (opts.limit !== undefined) {
    args.push('LIMIT', opts.limit.offset, opts.limit.count)
  }
}

function appendZAggregateOptions(
  args: RespArg[],
  opts?: ZAggregateOptions,
): void {
  if (opts === undefined) {
    return
  }
  if (opts.weights !== undefined && opts.weights.length > 0) {
    args.push('WEIGHTS')
    for (let i = 0; i < opts.weights.length; i += 1) {
      const w = opts.weights[i]
      if (w !== undefined) {
        args.push(w)
      }
    }
  }
  if (opts.aggregate !== undefined) {
    args.push('AGGREGATE', opts.aggregate)
  }
}

function appendStreamTrim(args: RespArg[], trim: StreamTrimStrategy): void {
  args.push(trim.kind === 'maxLen' ? 'MAXLEN' : 'MINID')
  if (trim.exact === true) {
    args.push('=')
  } else if (trim.exact === false) {
    args.push('~')
  }
  args.push(trim.threshold)
  if (trim.limit !== undefined) {
    args.push('LIMIT', trim.limit)
  }
}

function appendGeoSearchOptions(
  args: RespArg[],
  opts: GeoSearchOptions,
): void {
  if (opts.from.kind === 'member') {
    args.push('FROMMEMBER', opts.from.member)
  } else {
    args.push('FROMLONLAT', opts.from.longitude, opts.from.latitude)
  }
  if (opts.by.kind === 'radius') {
    args.push('BYRADIUS', opts.by.radius, opts.by.unit)
  } else {
    args.push('BYBOX', opts.by.width, opts.by.height, opts.by.unit)
  }
  if (opts.sort !== undefined) {
    args.push(opts.sort)
  }
  if (opts.count !== undefined) {
    args.push('COUNT', opts.count)
    if (opts.any === true) {
      args.push('ANY')
    }
  }
}

function appendKeyValuePairs(
  args: RespArg[],
  entries:
    | ReadonlyMap<RedisKey, RespArg>
    | readonly (readonly [RedisKey, RespArg])[],
): RedisKey[] {
  const keys: RedisKey[] = []
  if ('size' in entries) {
    for (const [k, v] of entries) {
      keys.push(k)
      args.push(k, v)
    }
  } else {
    for (const [k, v] of entries) {
      keys.push(k)
      args.push(k, v)
    }
  }
  return keys
}

// ============================================================================
// Strings & Bitmaps
// ============================================================================

export function getSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'GET',
    args: ['GET', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function getBytesSpec(key: RedisKey): CommandSpec<Uint8Array | null> {
  return {
    name: 'GET',
    args: ['GET', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytes,
  }
}

export function setSpec(
  key: RedisKey,
  value: RespArg,
  opts?: SetOptions,
): CommandSpec<boolean> {
  const args: RespArg[] = ['SET', key, value]
  appendSetOptions(args, opts)
  return {
    name: 'SET',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeOkOrNull,
  }
}

export function setGetSpec(
  key: RedisKey,
  value: RespArg,
  opts?: SetOptions,
): CommandSpec<string | null> {
  const args: RespArg[] = ['SET', key, value]
  appendSetOptions(args, opts)
  args.push('GET')
  return {
    name: 'SET',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function mGetSpec(
  keys: readonly RedisKey[],
): CommandSpec<readonly (string | null)[]> {
  requireNonEmptyKeys('MGET', keys)
  return {
    name: 'MGET',
    args: ['MGET', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeNullableStringArray,
  }
}

export function mGetBytesSpec(
  keys: readonly RedisKey[],
): CommandSpec<readonly (Uint8Array | null)[]> {
  requireNonEmptyKeys('MGET', keys)
  return {
    name: 'MGET',
    args: ['MGET', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeNullableBytesArray,
  }
}

export function mSetSpec(
  entries:
    | ReadonlyMap<RedisKey, RespArg>
    | readonly (readonly [RedisKey, RespArg])[],
): CommandSpec<void> {
  const args: RespArg[] = ['MSET']
  const keys = appendKeyValuePairs(args, entries)
  return {
    name: 'MSET',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeOk,
  }
}

export function mSetNxSpec(
  entries:
    | ReadonlyMap<RedisKey, RespArg>
    | readonly (readonly [RedisKey, RespArg])[],
): CommandSpec<boolean> {
  const args: RespArg[] = ['MSETNX']
  const keys = appendKeyValuePairs(args, entries)
  return {
    name: 'MSETNX',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeBool,
  }
}

export function getDelSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'GETDEL',
    args: ['GETDEL', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function getExSpec(
  key: RedisKey,
  opts?: GetExOptions,
): CommandSpec<string | null> {
  const args: RespArg[] = ['GETEX', key]
  if (opts?.ttl !== undefined) {
    switch (opts.ttl.kind) {
      case 'ex':
        args.push('EX', opts.ttl.value)
        break
      case 'px':
        args.push('PX', opts.ttl.value)
        break
      case 'exAt':
        args.push('EXAT', opts.ttl.value)
        break
      case 'pxAt':
        args.push('PXAT', opts.ttl.value)
        break
      case 'persist':
        args.push('PERSIST')
        break
    }
  }
  return {
    name: 'GETEX',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function incrSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'INCR',
    args: ['INCR', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function incrBySpec(
  key: RedisKey,
  increment: number,
): CommandSpec<number> {
  return {
    name: 'INCRBY',
    args: ['INCRBY', key, increment],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function incrByBigIntSpec(
  key: RedisKey,
  increment: bigint,
): CommandSpec<bigint> {
  return {
    name: 'INCRBY',
    args: ['INCRBY', key, increment],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBigInt,
  }
}

export function incrByFloatSpec(
  key: RedisKey,
  increment: number,
): CommandSpec<number> {
  return {
    name: 'INCRBYFLOAT',
    args: ['INCRBYFLOAT', key, increment],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeFloat,
  }
}

export function decrSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'DECR',
    args: ['DECR', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function decrBySpec(
  key: RedisKey,
  decrement: number,
): CommandSpec<number> {
  return {
    name: 'DECRBY',
    args: ['DECRBY', key, decrement],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function appendSpec(key: RedisKey, value: RespArg): CommandSpec<number> {
  return {
    name: 'APPEND',
    args: ['APPEND', key, value],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function getRangeSpec(
  key: RedisKey,
  start: number,
  end: number,
): CommandSpec<string> {
  return {
    name: 'GETRANGE',
    args: ['GETRANGE', key, start, end],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeString,
  }
}

export function setRangeSpec(
  key: RedisKey,
  offset: number,
  value: RespArg,
): CommandSpec<number> {
  return {
    name: 'SETRANGE',
    args: ['SETRANGE', key, offset, value],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function strLenSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'STRLEN',
    args: ['STRLEN', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function setBitSpec(
  key: RedisKey,
  offset: number,
  bit: 0 | 1,
): CommandSpec<number> {
  return {
    name: 'SETBIT',
    args: ['SETBIT', key, offset, bit],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function getBitSpec(key: RedisKey, offset: number): CommandSpec<number> {
  return {
    name: 'GETBIT',
    args: ['GETBIT', key, offset],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function bitCountSpec(
  key: RedisKey,
  range?: BitCountRange,
): CommandSpec<number> {
  const args: RespArg[] = ['BITCOUNT', key]
  if (range !== undefined) {
    args.push(range.start, range.end)
    if (range.unit === 'byte') {
      args.push('BYTE')
    } else if (range.unit === 'bit') {
      args.push('BIT')
    }
  }
  return {
    name: 'BITCOUNT',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function bitOpSpec(
  operation: BitOpOperation,
  destKey: RedisKey,
  sourceKeys: readonly RedisKey[],
): CommandSpec<number> {
  const allKeys: RedisKey[] = [destKey, ...sourceKeys]
  return {
    name: 'BITOP',
    args: ['BITOP', operation, destKey, ...sourceKeys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function bitPosSpec(
  key: RedisKey,
  bit: 0 | 1,
  opts?: BitPosOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['BITPOS', key, bit]
  if (opts?.start !== undefined) {
    args.push(opts.start)
    if (opts.end !== undefined) {
      args.push(opts.end)
      if (opts.unit === 'byte') {
        args.push('BYTE')
      } else if (opts.unit === 'bit') {
        args.push('BIT')
      }
    }
  }
  return {
    name: 'BITPOS',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function bitFieldSpec(
  key: RedisKey,
  ops: readonly BitFieldOp[],
): CommandSpec<readonly (number | null)[]> {
  const args: RespArg[] = ['BITFIELD', key]
  for (let i = 0; i < ops.length; i += 1) {
    const op = ops[i]
    if (op === undefined) {
      continue
    }
    switch (op.kind) {
      case 'get':
        args.push('GET', op.encoding, op.offset)
        break
      case 'set':
        args.push('SET', op.encoding, op.offset, op.value)
        break
      case 'incrBy':
        args.push('INCRBY', op.encoding, op.offset, op.increment)
        break
      case 'overflow':
        args.push('OVERFLOW', op.mode)
        break
    }
  }
  return {
    name: 'BITFIELD',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBitField,
  }
}

// ============================================================================
// Keys & Server
// ============================================================================

export function delSpec(keys: readonly RedisKey[]): CommandSpec<number> {
  requireNonEmptyKeys('DEL', keys)
  return {
    name: 'DEL',
    args: ['DEL', ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeInt,
  }
}

export function unlinkSpec(keys: readonly RedisKey[]): CommandSpec<number> {
  requireNonEmptyKeys('UNLINK', keys)
  return {
    name: 'UNLINK',
    args: ['UNLINK', ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeInt,
  }
}

export function existsSpec(keys: readonly RedisKey[]): CommandSpec<number> {
  requireNonEmptyKeys('EXISTS', keys)
  return {
    name: 'EXISTS',
    args: ['EXISTS', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeInt,
  }
}

export function expireSpec(
  key: RedisKey,
  seconds: number,
  condition?: 'nx' | 'xx' | 'gt' | 'lt',
): CommandSpec<boolean> {
  const args: RespArg[] = ['EXPIRE', key, seconds]
  if (condition !== undefined) {
    args.push(condition.toUpperCase())
  }
  return {
    name: 'EXPIRE',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function pExpireSpec(
  key: RedisKey,
  milliseconds: number,
  condition?: 'nx' | 'xx' | 'gt' | 'lt',
): CommandSpec<boolean> {
  const args: RespArg[] = ['PEXPIRE', key, milliseconds]
  if (condition !== undefined) {
    args.push(condition.toUpperCase())
  }
  return {
    name: 'PEXPIRE',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function expireAtSpec(
  key: RedisKey,
  unixSeconds: number,
  condition?: 'nx' | 'xx' | 'gt' | 'lt',
): CommandSpec<boolean> {
  const args: RespArg[] = ['EXPIREAT', key, unixSeconds]
  if (condition !== undefined) {
    args.push(condition.toUpperCase())
  }
  return {
    name: 'EXPIREAT',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function pExpireAtSpec(
  key: RedisKey,
  unixMilliseconds: number,
  condition?: 'nx' | 'xx' | 'gt' | 'lt',
): CommandSpec<boolean> {
  const args: RespArg[] = ['PEXPIREAT', key, unixMilliseconds]
  if (condition !== undefined) {
    args.push(condition.toUpperCase())
  }
  return {
    name: 'PEXPIREAT',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function ttlSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'TTL',
    args: ['TTL', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function pTtlSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'PTTL',
    args: ['PTTL', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function persistSpec(key: RedisKey): CommandSpec<boolean> {
  return {
    name: 'PERSIST',
    args: ['PERSIST', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function typeSpec(key: RedisKey): CommandSpec<string> {
  return {
    name: 'TYPE',
    args: ['TYPE', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeString,
  }
}

export function renameSpec(
  key: RedisKey,
  newKey: RedisKey,
): CommandSpec<void> {
  return {
    name: 'RENAME',
    args: ['RENAME', key, newKey],
    access: 'write',
    blocking: false,
    keys: multiKeys([key, newKey]),
    decode: decodeOk,
  }
}

export function renameNxSpec(
  key: RedisKey,
  newKey: RedisKey,
): CommandSpec<boolean> {
  return {
    name: 'RENAMENX',
    args: ['RENAMENX', key, newKey],
    access: 'write',
    blocking: false,
    keys: multiKeys([key, newKey]),
    decode: decodeBool,
  }
}

export function copySpec(
  source: RedisKey,
  destination: RedisKey,
  opts?: CopyOptions,
): CommandSpec<boolean> {
  const args: RespArg[] = ['COPY', source, destination]
  if (opts?.db !== undefined) {
    args.push('DB', opts.db)
  }
  if (opts?.replace === true) {
    args.push('REPLACE')
  }
  return {
    name: 'COPY',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys([source, destination]),
    decode: decodeBool,
  }
}

export function dumpSpec(key: RedisKey): CommandSpec<Uint8Array | null> {
  return {
    name: 'DUMP',
    args: ['DUMP', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytes,
  }
}

export function restoreSpec(
  key: RedisKey,
  ttlMs: number,
  serialized: Uint8Array,
  opts?: RestoreOptions,
): CommandSpec<void> {
  const args: RespArg[] = ['RESTORE', key, ttlMs, serialized]
  if (opts?.replace === true) {
    args.push('REPLACE')
  }
  if (opts?.absTtl === true) {
    args.push('ABSTTL')
  }
  if (opts?.idleTime !== undefined) {
    args.push('IDLETIME', opts.idleTime)
  }
  if (opts?.freq !== undefined) {
    args.push('FREQ', opts.freq)
  }
  return {
    name: 'RESTORE',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeOk,
  }
}

export function scanSpec(
  cursor: string,
  opts?: ScanOptions,
): CommandSpec<ScanResult> {
  const args: RespArg[] = ['SCAN', cursor]
  if (opts?.match !== undefined) {
    args.push('MATCH', opts.match)
  }
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  if (opts?.type !== undefined) {
    args.push('TYPE', opts.type)
  }
  return {
    name: 'SCAN',
    args,
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeScanResult,
  }
}

export function pingSpec(message?: string): CommandSpec<string> {
  const args: RespArg[] = message !== undefined ? ['PING', message] : ['PING']
  return {
    name: 'PING',
    args,
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function echoSpec(message: string): CommandSpec<string> {
  return {
    name: 'ECHO',
    args: ['ECHO', message],
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function dbSizeSpec(): CommandSpec<number> {
  return {
    name: 'DBSIZE',
    args: ['DBSIZE'],
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeInt,
  }
}

export function flushDbSpec(mode?: 'ASYNC' | 'SYNC'): CommandSpec<void> {
  const args: RespArg[] =
    mode !== undefined ? ['FLUSHDB', mode] : ['FLUSHDB']
  return {
    name: 'FLUSHDB',
    args,
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeOk,
  }
}

export function infoSpec(section?: string): CommandSpec<string> {
  const args: RespArg[] =
    section !== undefined ? ['INFO', section] : ['INFO']
  return {
    name: 'INFO',
    args,
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function timeSpec(): CommandSpec<RedisTime> {
  return {
    name: 'TIME',
    args: ['TIME'],
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeTime,
  }
}

export function roleSpec(): CommandSpec<RedisRole> {
  return {
    name: 'ROLE',
    args: ['ROLE'],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeRole,
  }
}

export function clientSetNameSpec(name: string): CommandSpec<void> {
  return {
    name: 'CLIENT',
    args: ['CLIENT', 'SETNAME', name],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeOk,
  }
}

export function clientIdSpec(): CommandSpec<number> {
  return {
    name: 'CLIENT',
    args: ['CLIENT', 'ID'],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeInt,
  }
}

export function aclWhoAmISpec(): CommandSpec<string> {
  return {
    name: 'ACL',
    args: ['ACL', 'WHOAMI'],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function configGetSpec(
  parameter: string,
): CommandSpec<Map<string, string>> {
  return {
    name: 'CONFIG',
    args: ['CONFIG', 'GET', parameter],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeStringMap,
  }
}

export function configSetSpec(
  parameter: string,
  value: string,
): CommandSpec<void> {
  return {
    name: 'CONFIG',
    args: ['CONFIG', 'SET', parameter, value],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeOk,
  }
}

// ============================================================================
// Hashes
// ============================================================================

export function hGetSpec(
  key: RedisKey,
  field: RedisKey,
): CommandSpec<string | null> {
  return {
    name: 'HGET',
    args: ['HGET', key, field],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function hGetBytesSpec(
  key: RedisKey,
  field: RedisKey,
): CommandSpec<Uint8Array | null> {
  return {
    name: 'HGET',
    args: ['HGET', key, field],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytes,
  }
}

export function hSetSpec(
  key: RedisKey,
  entries:
    | ReadonlyMap<RedisKey, RespArg>
    | readonly (readonly [RedisKey, RespArg])[],
): CommandSpec<number> {
  const args: RespArg[] = ['HSET', key]
  appendKeyValuePairs(args, entries)
  return {
    name: 'HSET',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function hSetNxSpec(
  key: RedisKey,
  field: RedisKey,
  value: RespArg,
): CommandSpec<boolean> {
  return {
    name: 'HSETNX',
    args: ['HSETNX', key, field, value],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function hMGetSpec(
  key: RedisKey,
  fields: readonly RedisKey[],
): CommandSpec<readonly (string | null)[]> {
  return {
    name: 'HMGET',
    args: ['HMGET', key, ...fields],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableStringArray,
  }
}

export function hMGetBytesSpec(
  key: RedisKey,
  fields: readonly RedisKey[],
): CommandSpec<readonly (Uint8Array | null)[]> {
  return {
    name: 'HMGET',
    args: ['HMGET', key, ...fields],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytesArray,
  }
}

export function hGetAllSpec(key: RedisKey): CommandSpec<Map<string, string>> {
  return {
    name: 'HGETALL',
    args: ['HGETALL', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringMap,
  }
}

export function hGetAllBytesSpec(
  key: RedisKey,
): CommandSpec<Map<string, Uint8Array>> {
  return {
    name: 'HGETALL',
    args: ['HGETALL', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBytesMap,
  }
}

export function hDelSpec(
  key: RedisKey,
  fields: readonly RedisKey[],
): CommandSpec<number> {
  return {
    name: 'HDEL',
    args: ['HDEL', key, ...fields],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function hExistsSpec(
  key: RedisKey,
  field: RedisKey,
): CommandSpec<boolean> {
  return {
    name: 'HEXISTS',
    args: ['HEXISTS', key, field],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function hIncrBySpec(
  key: RedisKey,
  field: RedisKey,
  increment: number,
): CommandSpec<number> {
  return {
    name: 'HINCRBY',
    args: ['HINCRBY', key, field, increment],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function hIncrByFloatSpec(
  key: RedisKey,
  field: RedisKey,
  increment: number,
): CommandSpec<number> {
  return {
    name: 'HINCRBYFLOAT',
    args: ['HINCRBYFLOAT', key, field, increment],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeFloat,
  }
}

export function hKeysSpec(key: RedisKey): CommandSpec<readonly string[]> {
  return {
    name: 'HKEYS',
    args: ['HKEYS', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringArray,
  }
}

export function hValsSpec(key: RedisKey): CommandSpec<readonly string[]> {
  return {
    name: 'HVALS',
    args: ['HVALS', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringArray,
  }
}

export function hLenSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'HLEN',
    args: ['HLEN', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function hExpireSpec(
  key: RedisKey,
  seconds: number,
  fields: readonly RedisKey[],
  opts?: HExpireOptions,
): CommandSpec<readonly number[]> {
  const args: RespArg[] = ['HEXPIRE', key, seconds]
  if (opts?.condition !== undefined) {
    args.push(opts.condition.toUpperCase())
  }
  args.push('FIELDS', fields.length, ...fields)
  return {
    name: 'HEXPIRE',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeIntArray,
  }
}

export function hTtlSpec(
  key: RedisKey,
  fields: readonly RedisKey[],
): CommandSpec<readonly number[]> {
  return {
    name: 'HTTL',
    args: ['HTTL', key, 'FIELDS', fields.length, ...fields],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeIntArray,
  }
}

export function hScanSpec(
  key: RedisKey,
  cursor: string,
  opts?: ScanOptions,
): CommandSpec<PairScanResult> {
  const args: RespArg[] = ['HSCAN', key, cursor]
  if (opts?.match !== undefined) {
    args.push('MATCH', opts.match)
  }
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  return {
    name: 'HSCAN',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodePairScanResult,
  }
}

// ============================================================================
// Lists
// ============================================================================

export function lPushSpec(
  key: RedisKey,
  values: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'LPUSH',
    args: ['LPUSH', key, ...values],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function rPushSpec(
  key: RedisKey,
  values: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'RPUSH',
    args: ['RPUSH', key, ...values],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function lPushXSpec(
  key: RedisKey,
  values: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'LPUSHX',
    args: ['LPUSHX', key, ...values],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function rPushXSpec(
  key: RedisKey,
  values: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'RPUSHX',
    args: ['RPUSHX', key, ...values],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function lPopSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'LPOP',
    args: ['LPOP', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function lPopBytesSpec(key: RedisKey): CommandSpec<Uint8Array | null> {
  return {
    name: 'LPOP',
    args: ['LPOP', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytes,
  }
}

export function lPopCountSpec(
  key: RedisKey,
  count: number,
): CommandSpec<readonly string[] | null> {
  return {
    name: 'LPOP',
    args: ['LPOP', key, count],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableStringArrayOrNull,
  }
}

export function rPopSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'RPOP',
    args: ['RPOP', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function rPopBytesSpec(key: RedisKey): CommandSpec<Uint8Array | null> {
  return {
    name: 'RPOP',
    args: ['RPOP', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableBytes,
  }
}

export function rPopCountSpec(
  key: RedisKey,
  count: number,
): CommandSpec<readonly string[] | null> {
  return {
    name: 'RPOP',
    args: ['RPOP', key, count],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableStringArrayOrNull,
  }
}

export function lMoveSpec(
  source: RedisKey,
  destination: RedisKey,
  whereFrom: ListDirection,
  whereTo: ListDirection,
): CommandSpec<string | null> {
  return {
    name: 'LMOVE',
    args: ['LMOVE', source, destination, whereFrom, whereTo],
    access: 'write',
    blocking: false,
    keys: multiKeys([source, destination]),
    decode: decodeNullableString,
  }
}

export function lRangeSpec(
  key: RedisKey,
  start: number,
  stop: number,
): CommandSpec<readonly string[]> {
  return {
    name: 'LRANGE',
    args: ['LRANGE', key, start, stop],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringArray,
  }
}

export function lRangeBytesSpec(
  key: RedisKey,
  start: number,
  stop: number,
): CommandSpec<readonly Uint8Array[]> {
  return {
    name: 'LRANGE',
    args: ['LRANGE', key, start, stop],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBytesArray,
  }
}

export function lIndexSpec(
  key: RedisKey,
  index: number,
): CommandSpec<string | null> {
  return {
    name: 'LINDEX',
    args: ['LINDEX', key, index],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function lSetSpec(
  key: RedisKey,
  index: number,
  value: RespArg,
): CommandSpec<void> {
  return {
    name: 'LSET',
    args: ['LSET', key, index, value],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeOk,
  }
}

export function lLenSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'LLEN',
    args: ['LLEN', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function lRemSpec(
  key: RedisKey,
  count: number,
  value: RespArg,
): CommandSpec<number> {
  return {
    name: 'LREM',
    args: ['LREM', key, count, value],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function lTrimSpec(
  key: RedisKey,
  start: number,
  stop: number,
): CommandSpec<void> {
  return {
    name: 'LTRIM',
    args: ['LTRIM', key, start, stop],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeOk,
  }
}

export function lPosSpec(
  key: RedisKey,
  element: RespArg,
  opts?: Omit<LPosOptions, 'count'>,
): CommandSpec<number | null> {
  const args: RespArg[] = ['LPOS', key, element]
  if (opts?.rank !== undefined) {
    args.push('RANK', opts.rank)
  }
  if (opts?.maxLen !== undefined) {
    args.push('MAXLEN', opts.maxLen)
  }
  return {
    name: 'LPOS',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableInt,
  }
}

export function lPosCountSpec(
  key: RedisKey,
  element: RespArg,
  opts?: LPosOptions,
): CommandSpec<readonly number[]> {
  const args: RespArg[] = ['LPOS', key, element]
  if (opts?.rank !== undefined) {
    args.push('RANK', opts.rank)
  }
  args.push('COUNT', opts?.count ?? 0)
  if (opts?.maxLen !== undefined) {
    args.push('MAXLEN', opts.maxLen)
  }
  return {
    name: 'LPOS',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeIntArray,
  }
}

export function bLPopSpec(
  keys: readonly RedisKey[],
  timeoutSeconds: number,
): CommandSpec<KeyValuePair | null> {
  return {
    name: 'BLPOP',
    args: ['BLPOP', ...keys, timeoutSeconds],
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeKeyValuePair,
  }
}

export function bRPopSpec(
  keys: readonly RedisKey[],
  timeoutSeconds: number,
): CommandSpec<KeyValuePair | null> {
  return {
    name: 'BRPOP',
    args: ['BRPOP', ...keys, timeoutSeconds],
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeKeyValuePair,
  }
}

export function bLMoveSpec(
  source: RedisKey,
  destination: RedisKey,
  whereFrom: ListDirection,
  whereTo: ListDirection,
  timeoutSeconds: number,
): CommandSpec<string | null> {
  return {
    name: 'BLMOVE',
    args: ['BLMOVE', source, destination, whereFrom, whereTo, timeoutSeconds],
    access: 'write',
    blocking: true,
    keys: multiKeys([source, destination]),
    decode: decodeNullableString,
  }
}

export function bMPopSpec(
  timeoutSeconds: number,
  keys: readonly RedisKey[],
  direction: ListDirection,
  count?: number,
): CommandSpec<BMPopResult | null> {
  const args: RespArg[] = ['BLMPOP', timeoutSeconds, keys.length, ...keys, direction]
  if (count !== undefined) {
    args.push('COUNT', count)
  }
  return {
    name: 'BLMPOP',
    args,
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeBMPopResult,
  }
}

// ============================================================================
// Sets
// ============================================================================

export function sAddSpec(
  key: RedisKey,
  members: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'SADD',
    args: ['SADD', key, ...members],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function sRemSpec(
  key: RedisKey,
  members: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'SREM',
    args: ['SREM', key, ...members],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function sMembersSpec(key: RedisKey): CommandSpec<Set<string>> {
  return {
    name: 'SMEMBERS',
    args: ['SMEMBERS', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringSet,
  }
}

export function sIsMemberSpec(
  key: RedisKey,
  member: RespArg,
): CommandSpec<boolean> {
  return {
    name: 'SISMEMBER',
    args: ['SISMEMBER', key, member],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function sMIsMemberSpec(
  key: RedisKey,
  members: readonly RespArg[],
): CommandSpec<readonly boolean[]> {
  return {
    name: 'SMISMEMBER',
    args: ['SMISMEMBER', key, ...members],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBoolArray,
  }
}

export function sCardSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'SCARD',
    args: ['SCARD', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function sPopSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'SPOP',
    args: ['SPOP', key],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function sRandMemberSpec(key: RedisKey): CommandSpec<string | null> {
  return {
    name: 'SRANDMEMBER',
    args: ['SRANDMEMBER', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function sMoveSpec(
  source: RedisKey,
  destination: RedisKey,
  member: RespArg,
): CommandSpec<boolean> {
  return {
    name: 'SMOVE',
    args: ['SMOVE', source, destination, member],
    access: 'write',
    blocking: false,
    keys: multiKeys([source, destination]),
    decode: decodeBool,
  }
}

export function sUnionSpec(keys: readonly RedisKey[]): CommandSpec<Set<string>> {
  return {
    name: 'SUNION',
    args: ['SUNION', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringSet,
  }
}

export function sUnionStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
): CommandSpec<number> {
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'SUNIONSTORE',
    args: ['SUNIONSTORE', destination, ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function sInterSpec(keys: readonly RedisKey[]): CommandSpec<Set<string>> {
  return {
    name: 'SINTER',
    args: ['SINTER', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringSet,
  }
}

export function sInterStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
): CommandSpec<number> {
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'SINTERSTORE',
    args: ['SINTERSTORE', destination, ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function sDiffSpec(keys: readonly RedisKey[]): CommandSpec<Set<string>> {
  return {
    name: 'SDIFF',
    args: ['SDIFF', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringSet,
  }
}

export function sDiffStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
): CommandSpec<number> {
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'SDIFFSTORE',
    args: ['SDIFFSTORE', destination, ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function sScanSpec(
  key: RedisKey,
  cursor: string,
  opts?: ScanOptions,
): CommandSpec<ScanResult> {
  const args: RespArg[] = ['SSCAN', key, cursor]
  if (opts?.match !== undefined) {
    args.push('MATCH', opts.match)
  }
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  return {
    name: 'SSCAN',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeScanResult,
  }
}

// ============================================================================
// Sorted Sets
// ============================================================================

export function zAddSpec(
  key: RedisKey,
  members: readonly ScoredMember[],
  opts?: ZAddOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['ZADD', key]
  if (opts?.condition === 'nx') {
    args.push('NX')
  } else if (opts?.condition === 'xx') {
    args.push('XX')
  }
  if (opts?.comparison === 'gt') {
    args.push('GT')
  } else if (opts?.comparison === 'lt') {
    args.push('LT')
  }
  if (opts?.ch === true) {
    args.push('CH')
  }
  if (opts?.incr === true) {
    args.push('INCR')
  }
  for (let i = 0; i < members.length; i += 1) {
    const m = members[i]
    if (m !== undefined) {
      args.push(m.score, m.member)
    }
  }
  return {
    name: 'ZADD',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zRemSpec(
  key: RedisKey,
  members: readonly RespArg[],
): CommandSpec<number> {
  return {
    name: 'ZREM',
    args: ['ZREM', key, ...members],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zScoreSpec(
  key: RedisKey,
  member: RespArg,
): CommandSpec<number | null> {
  return {
    name: 'ZSCORE',
    args: ['ZSCORE', key, member],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableFloat,
  }
}

export function zMScoreSpec(
  key: RedisKey,
  members: readonly RespArg[],
): CommandSpec<readonly (number | null)[]> {
  return {
    name: 'ZMSCORE',
    args: ['ZMSCORE', key, ...members],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableFloatArray,
  }
}

export function zRankSpec(
  key: RedisKey,
  member: RespArg,
): CommandSpec<number | null> {
  return {
    name: 'ZRANK',
    args: ['ZRANK', key, member],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableInt,
  }
}

export function zRevRankSpec(
  key: RedisKey,
  member: RespArg,
): CommandSpec<number | null> {
  return {
    name: 'ZREVRANK',
    args: ['ZREVRANK', key, member],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableInt,
  }
}

export function zCardSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'ZCARD',
    args: ['ZCARD', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zCountSpec(
  key: RedisKey,
  min: number | string,
  max: number | string,
): CommandSpec<number> {
  return {
    name: 'ZCOUNT',
    args: ['ZCOUNT', key, min, max],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zLexCountSpec(
  key: RedisKey,
  min: string,
  max: string,
): CommandSpec<number> {
  return {
    name: 'ZLEXCOUNT',
    args: ['ZLEXCOUNT', key, min, max],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zIncrBySpec(
  key: RedisKey,
  increment: number,
  member: RespArg,
): CommandSpec<number> {
  return {
    name: 'ZINCRBY',
    args: ['ZINCRBY', key, increment, member],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeFloat,
  }
}

export function zRangeSpec(
  key: RedisKey,
  start: number | string,
  stop: number | string,
  opts?: ZRangeOptions,
): CommandSpec<readonly string[]> {
  const args: RespArg[] = ['ZRANGE', key, start, stop]
  appendZRangeOptions(args, opts)
  return {
    name: 'ZRANGE',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringArray,
  }
}

export function zRangeWithScoresSpec(
  key: RedisKey,
  start: number | string,
  stop: number | string,
  opts?: ZRangeOptions,
): CommandSpec<readonly ScoredMember[]> {
  const args: RespArg[] = ['ZRANGE', key, start, stop]
  appendZRangeOptions(args, opts)
  args.push('WITHSCORES')
  return {
    name: 'ZRANGE',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeScoredMembers,
  }
}

export function zRangeStoreSpec(
  destination: RedisKey,
  source: RedisKey,
  min: number | string,
  max: number | string,
  opts?: ZRangeOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['ZRANGESTORE', destination, source, min, max]
  appendZRangeOptions(args, opts)
  return {
    name: 'ZRANGESTORE',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys([destination, source]),
    decode: decodeInt,
  }
}

export function zPopMinSpec(
  key: RedisKey,
  count?: number,
): CommandSpec<readonly ScoredMember[]> {
  const args: RespArg[] =
    count !== undefined ? ['ZPOPMIN', key, count] : ['ZPOPMIN', key]
  return {
    name: 'ZPOPMIN',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeScoredMembers,
  }
}

export function zPopMaxSpec(
  key: RedisKey,
  count?: number,
): CommandSpec<readonly ScoredMember[]> {
  const args: RespArg[] =
    count !== undefined ? ['ZPOPMAX', key, count] : ['ZPOPMAX', key]
  return {
    name: 'ZPOPMAX',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeScoredMembers,
  }
}

export function zRemRangeByRankSpec(
  key: RedisKey,
  start: number,
  stop: number,
): CommandSpec<number> {
  return {
    name: 'ZREMRANGEBYRANK',
    args: ['ZREMRANGEBYRANK', key, start, stop],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zRemRangeByScoreSpec(
  key: RedisKey,
  min: number | string,
  max: number | string,
): CommandSpec<number> {
  return {
    name: 'ZREMRANGEBYSCORE',
    args: ['ZREMRANGEBYSCORE', key, min, max],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zRemRangeByLexSpec(
  key: RedisKey,
  min: string,
  max: string,
): CommandSpec<number> {
  return {
    name: 'ZREMRANGEBYLEX',
    args: ['ZREMRANGEBYLEX', key, min, max],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function zUnionSpec(
  keys: readonly RedisKey[],
  opts?: ZAggregateOptions,
): CommandSpec<readonly string[]> {
  const args: RespArg[] = ['ZUNION', keys.length, ...keys]
  appendZAggregateOptions(args, opts)
  return {
    name: 'ZUNION',
    args,
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringArray,
  }
}

export function zUnionStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
  opts?: ZAggregateOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['ZUNIONSTORE', destination, keys.length, ...keys]
  appendZAggregateOptions(args, opts)
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'ZUNIONSTORE',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function zInterSpec(
  keys: readonly RedisKey[],
  opts?: ZAggregateOptions,
): CommandSpec<readonly string[]> {
  const args: RespArg[] = ['ZINTER', keys.length, ...keys]
  appendZAggregateOptions(args, opts)
  return {
    name: 'ZINTER',
    args,
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringArray,
  }
}

export function zInterStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
  opts?: ZAggregateOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['ZINTERSTORE', destination, keys.length, ...keys]
  appendZAggregateOptions(args, opts)
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'ZINTERSTORE',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function zDiffSpec(
  keys: readonly RedisKey[],
): CommandSpec<readonly string[]> {
  return {
    name: 'ZDIFF',
    args: ['ZDIFF', keys.length, ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStringArray,
  }
}

export function zDiffStoreSpec(
  destination: RedisKey,
  keys: readonly RedisKey[],
): CommandSpec<number> {
  const allKeys: RedisKey[] = [destination, ...keys]
  return {
    name: 'ZDIFFSTORE',
    args: ['ZDIFFSTORE', destination, keys.length, ...keys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeInt,
  }
}

export function zScanSpec(
  key: RedisKey,
  cursor: string,
  opts?: ScanOptions,
): CommandSpec<ScoredScanResult> {
  const args: RespArg[] = ['ZSCAN', key, cursor]
  if (opts?.match !== undefined) {
    args.push('MATCH', opts.match)
  }
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  return {
    name: 'ZSCAN',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeScoredScanResult,
  }
}

export function bZPopMinSpec(
  keys: readonly RedisKey[],
  timeoutSeconds: number,
): CommandSpec<KeyedScoredMember | null> {
  return {
    name: 'BZPOPMIN',
    args: ['BZPOPMIN', ...keys, timeoutSeconds],
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeKeyedScoredMember,
  }
}

export function bZPopMaxSpec(
  keys: readonly RedisKey[],
  timeoutSeconds: number,
): CommandSpec<KeyedScoredMember | null> {
  return {
    name: 'BZPOPMAX',
    args: ['BZPOPMAX', ...keys, timeoutSeconds],
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeKeyedScoredMember,
  }
}

// ============================================================================
// Streams
// ============================================================================

export function xAddSpec(
  key: RedisKey,
  fields:
    | ReadonlyMap<RedisKey, RespArg>
    | readonly (readonly [RedisKey, RespArg])[],
  opts?: XAddOptions,
): CommandSpec<string | null> {
  const args: RespArg[] = ['XADD', key]
  if (opts?.noMkStream === true) {
    args.push('NOMKSTREAM')
  }
  if (opts?.trim !== undefined) {
    appendStreamTrim(args, opts.trim)
  }
  args.push(opts?.id ?? '*')
  appendKeyValuePairs(args, fields)
  return {
    name: 'XADD',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableString,
  }
}

export function xReadSpec(
  streams: readonly XReadStream[],
  opts?: XReadOptions,
): CommandSpec<readonly StreamReadResult[]> {
  const args: RespArg[] = ['XREAD']
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  args.push('STREAMS')
  const keys: RedisKey[] = []
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      keys.push(s.key)
      args.push(s.key)
    }
  }
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      args.push(s.id)
    }
  }
  return {
    name: 'XREAD',
    args,
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStreamRead,
  }
}

export function xReadBlockSpec(
  streams: readonly XReadStream[],
  opts: XReadBlockOptions,
): CommandSpec<readonly StreamReadResult[]> {
  const args: RespArg[] = ['XREAD']
  if (opts.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  args.push('BLOCK', opts.blockMs, 'STREAMS')
  const keys: RedisKey[] = []
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      keys.push(s.key)
      args.push(s.key)
    }
  }
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      args.push(s.id)
    }
  }
  return {
    name: 'XREAD',
    args,
    access: 'read',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeStreamRead,
  }
}

export function xReadGroupSpec(
  group: string,
  consumer: string,
  streams: readonly XReadStream[],
  opts?: XReadGroupOptions,
): CommandSpec<readonly StreamReadResult[]> {
  const args: RespArg[] = ['XREADGROUP', 'GROUP', group, consumer]
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  if (opts?.noAck === true) {
    args.push('NOACK')
  }
  args.push('STREAMS')
  const keys: RedisKey[] = []
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      keys.push(s.key)
      args.push(s.key)
    }
  }
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      args.push(s.id)
    }
  }
  return {
    name: 'XREADGROUP',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeStreamRead,
  }
}

export function xReadGroupBlockSpec(
  group: string,
  consumer: string,
  streams: readonly XReadStream[],
  opts: XReadGroupBlockOptions,
): CommandSpec<readonly StreamReadResult[]> {
  const args: RespArg[] = ['XREADGROUP', 'GROUP', group, consumer]
  if (opts.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  args.push('BLOCK', opts.blockMs)
  if (opts.noAck === true) {
    args.push('NOACK')
  }
  args.push('STREAMS')
  const keys: RedisKey[] = []
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      keys.push(s.key)
      args.push(s.key)
    }
  }
  for (let i = 0; i < streams.length; i += 1) {
    const s = streams[i]
    if (s !== undefined) {
      args.push(s.id)
    }
  }
  return {
    name: 'XREADGROUP',
    args,
    access: 'write',
    blocking: true,
    keys: multiKeys(keys),
    decode: decodeStreamRead,
  }
}

export function xRangeSpec(
  key: RedisKey,
  start: string,
  end: string,
  count?: number,
): CommandSpec<readonly StreamEntry[]> {
  const args: RespArg[] = ['XRANGE', key, start, end]
  if (count !== undefined) {
    args.push('COUNT', count)
  }
  return {
    name: 'XRANGE',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStreamEntries,
  }
}

export function xRevRangeSpec(
  key: RedisKey,
  end: string,
  start: string,
  count?: number,
): CommandSpec<readonly StreamEntry[]> {
  const args: RespArg[] = ['XREVRANGE', key, end, start]
  if (count !== undefined) {
    args.push('COUNT', count)
  }
  return {
    name: 'XREVRANGE',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStreamEntries,
  }
}

export function xLenSpec(key: RedisKey): CommandSpec<number> {
  return {
    name: 'XLEN',
    args: ['XLEN', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function xTrimSpec(
  key: RedisKey,
  strategy: StreamTrimStrategy,
): CommandSpec<number> {
  const args: RespArg[] = ['XTRIM', key]
  appendStreamTrim(args, strategy)
  return {
    name: 'XTRIM',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function xDelSpec(
  key: RedisKey,
  ids: readonly string[],
): CommandSpec<number> {
  return {
    name: 'XDEL',
    args: ['XDEL', key, ...ids],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function xGroupCreateSpec(
  key: RedisKey,
  group: string,
  id: string,
  opts?: XGroupCreateOptions,
): CommandSpec<void> {
  const args: RespArg[] = ['XGROUP', 'CREATE', key, group, id]
  if (opts?.mkStream === true) {
    args.push('MKSTREAM')
  }
  if (opts?.entriesRead !== undefined) {
    args.push('ENTRIESREAD', opts.entriesRead)
  }
  return {
    name: 'XGROUP',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeOk,
  }
}

export function xGroupDestroySpec(
  key: RedisKey,
  group: string,
): CommandSpec<boolean> {
  return {
    name: 'XGROUP',
    args: ['XGROUP', 'DESTROY', key, group],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function xGroupCreateConsumerSpec(
  key: RedisKey,
  group: string,
  consumer: string,
): CommandSpec<boolean> {
  return {
    name: 'XGROUP',
    args: ['XGROUP', 'CREATECONSUMER', key, group, consumer],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function xGroupDelConsumerSpec(
  key: RedisKey,
  group: string,
  consumer: string,
): CommandSpec<number> {
  return {
    name: 'XGROUP',
    args: ['XGROUP', 'DELCONSUMER', key, group, consumer],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function xAckSpec(
  key: RedisKey,
  group: string,
  ids: readonly string[],
): CommandSpec<number> {
  return {
    name: 'XACK',
    args: ['XACK', key, group, ...ids],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function xPendingSpec(
  key: RedisKey,
  group: string,
  range?: XPendingRangeOptions,
): CommandSpec<RespValue> {
  const args: RespArg[] = ['XPENDING', key, group]
  if (range !== undefined) {
    if (range.idleMs !== undefined) {
      args.push('IDLE', range.idleMs)
    }
    args.push(range.start, range.end, range.count)
    if (range.consumer !== undefined) {
      args.push(range.consumer)
    }
  }
  return {
    name: 'XPENDING',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeRaw,
  }
}

export function xClaimSpec(
  key: RedisKey,
  group: string,
  consumer: string,
  minIdleMs: number,
  ids: readonly string[],
  opts?: XClaimOptions,
): CommandSpec<RespValue> {
  const args: RespArg[] = ['XCLAIM', key, group, consumer, minIdleMs, ...ids]
  if (opts?.idleMs !== undefined) {
    args.push('IDLE', opts.idleMs)
  }
  if (opts?.timeMs !== undefined) {
    args.push('TIME', opts.timeMs)
  }
  if (opts?.retryCount !== undefined) {
    args.push('RETRYCOUNT', opts.retryCount)
  }
  if (opts?.force === true) {
    args.push('FORCE')
  }
  if (opts?.justId === true) {
    args.push('JUSTID')
  }
  return {
    name: 'XCLAIM',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeRaw,
  }
}

export function xAutoClaimSpec(
  key: RedisKey,
  group: string,
  consumer: string,
  minIdleMs: number,
  start: string,
  opts?: XAutoClaimOptions,
): CommandSpec<XAutoClaimResult> {
  const args: RespArg[] = ['XAUTOCLAIM', key, group, consumer, minIdleMs, start]
  if (opts?.count !== undefined) {
    args.push('COUNT', opts.count)
  }
  if (opts?.justId === true) {
    args.push('JUSTID')
  }
  return {
    name: 'XAUTOCLAIM',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeXAutoClaimResult,
  }
}

export function xInfoStreamSpec(key: RedisKey): CommandSpec<RespValue> {
  return {
    name: 'XINFO',
    args: ['XINFO', 'STREAM', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeRaw,
  }
}

export function xInfoGroupsSpec(key: RedisKey): CommandSpec<RespValue> {
  return {
    name: 'XINFO',
    args: ['XINFO', 'GROUPS', key],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeRaw,
  }
}

export function xInfoConsumersSpec(
  key: RedisKey,
  group: string,
): CommandSpec<RespValue> {
  return {
    name: 'XINFO',
    args: ['XINFO', 'CONSUMERS', key, group],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeRaw,
  }
}

// ============================================================================
// Geo & HyperLogLog
// ============================================================================

export function geoAddSpec(
  key: RedisKey,
  members: readonly GeoMember[],
  opts?: GeoAddOptions,
): CommandSpec<number> {
  const args: RespArg[] = ['GEOADD', key]
  if (opts?.condition === 'nx') {
    args.push('NX')
  } else if (opts?.condition === 'xx') {
    args.push('XX')
  }
  if (opts?.ch === true) {
    args.push('CH')
  }
  for (let i = 0; i < members.length; i += 1) {
    const m = members[i]
    if (m !== undefined) {
      args.push(m.longitude, m.latitude, m.member)
    }
  }
  return {
    name: 'GEOADD',
    args,
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeInt,
  }
}

export function geoPosSpec(
  key: RedisKey,
  members: readonly string[],
): CommandSpec<readonly (GeoCoord | null)[]> {
  return {
    name: 'GEOPOS',
    args: ['GEOPOS', key, ...members],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeGeoPos,
  }
}

export function geoDistSpec(
  key: RedisKey,
  member1: string,
  member2: string,
  unit?: GeoUnit,
): CommandSpec<number | null> {
  const args: RespArg[] = ['GEODIST', key, member1, member2]
  if (unit !== undefined) {
    args.push(unit)
  }
  return {
    name: 'GEODIST',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableFloat,
  }
}

export function geoHashSpec(
  key: RedisKey,
  members: readonly string[],
): CommandSpec<readonly (string | null)[]> {
  return {
    name: 'GEOHASH',
    args: ['GEOHASH', key, ...members],
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeNullableStringArray,
  }
}

export function geoSearchSpec(
  key: RedisKey,
  opts: GeoSearchOptions,
): CommandSpec<readonly string[]> {
  const args: RespArg[] = ['GEOSEARCH', key]
  appendGeoSearchOptions(args, opts)
  return {
    name: 'GEOSEARCH',
    args,
    access: 'read',
    blocking: false,
    keys: singleKey(key),
    decode: decodeStringArray,
  }
}

export function geoSearchStoreSpec(
  destination: RedisKey,
  source: RedisKey,
  opts: GeoSearchOptions,
  storeDist?: boolean,
): CommandSpec<number> {
  const args: RespArg[] = ['GEOSEARCHSTORE', destination, source]
  appendGeoSearchOptions(args, opts)
  if (storeDist === true) {
    args.push('STOREDIST')
  }
  return {
    name: 'GEOSEARCHSTORE',
    args,
    access: 'write',
    blocking: false,
    keys: multiKeys([destination, source]),
    decode: decodeInt,
  }
}

export function pfAddSpec(
  key: RedisKey,
  elements: readonly RespArg[],
): CommandSpec<boolean> {
  return {
    name: 'PFADD',
    args: ['PFADD', key, ...elements],
    access: 'write',
    blocking: false,
    keys: singleKey(key),
    decode: decodeBool,
  }
}

export function pfCountSpec(keys: readonly RedisKey[]): CommandSpec<number> {
  return {
    name: 'PFCOUNT',
    args: ['PFCOUNT', ...keys],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeInt,
  }
}

export function pfMergeSpec(
  destKey: RedisKey,
  sourceKeys: readonly RedisKey[],
): CommandSpec<void> {
  const allKeys: RedisKey[] = [destKey, ...sourceKeys]
  return {
    name: 'PFMERGE',
    args: ['PFMERGE', destKey, ...sourceKeys],
    access: 'write',
    blocking: false,
    keys: multiKeys(allKeys),
    decode: decodeOk,
  }
}

// ============================================================================
// Scripting & Functions
// ============================================================================

export function evalSpec(
  script: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'EVAL',
    args: ['EVAL', script, keys.length, ...keys, ...args],
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function evalShaSpec(
  sha1: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'EVALSHA',
    args: ['EVALSHA', sha1, keys.length, ...keys, ...args],
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function evalRoSpec(
  script: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'EVAL_RO',
    args: ['EVAL_RO', script, keys.length, ...keys, ...args],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function evalShaRoSpec(
  sha1: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'EVALSHA_RO',
    args: ['EVALSHA_RO', sha1, keys.length, ...keys, ...args],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function scriptLoadSpec(script: string): CommandSpec<string> {
  return {
    name: 'SCRIPT',
    args: ['SCRIPT', 'LOAD', script],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function scriptExistsSpec(
  shas: readonly string[],
): CommandSpec<readonly boolean[]> {
  return {
    name: 'SCRIPT',
    args: ['SCRIPT', 'EXISTS', ...shas],
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeBoolArray,
  }
}

export function scriptFlushSpec(mode?: 'ASYNC' | 'SYNC'): CommandSpec<void> {
  const args: RespArg[] =
    mode !== undefined ? ['SCRIPT', 'FLUSH', mode] : ['SCRIPT', 'FLUSH']
  return {
    name: 'SCRIPT',
    args,
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeOk,
  }
}

export function fCallSpec(
  fnName: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'FCALL',
    args: ['FCALL', fnName, keys.length, ...keys, ...args],
    access: 'write',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function fCallRoSpec(
  fnName: string,
  keys: readonly RedisKey[],
  args: readonly RespArg[],
): CommandSpec<RespValue> {
  return {
    name: 'FCALL_RO',
    args: ['FCALL_RO', fnName, keys.length, ...keys, ...args],
    access: 'read',
    blocking: false,
    keys: multiKeys(keys),
    decode: decodeRaw,
  }
}

export function functionLoadSpec(
  code: string,
  replace?: boolean,
): CommandSpec<string> {
  const args: RespArg[] =
    replace === true
      ? ['FUNCTION', 'LOAD', 'REPLACE', code]
      : ['FUNCTION', 'LOAD', code]
  return {
    name: 'FUNCTION',
    args,
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeString,
  }
}

export function functionListSpec(
  libraryName?: string,
): CommandSpec<RespValue> {
  const args: RespArg[] =
    libraryName !== undefined
      ? ['FUNCTION', 'LIST', 'LIBRARYNAME', libraryName]
      : ['FUNCTION', 'LIST']
  return {
    name: 'FUNCTION',
    args,
    access: 'read',
    blocking: false,
    keys: noKeys(),
    decode: decodeRaw,
  }
}

export function functionDeleteSpec(libraryName: string): CommandSpec<void> {
  return {
    name: 'FUNCTION',
    args: ['FUNCTION', 'DELETE', libraryName],
    access: 'admin',
    blocking: false,
    keys: noKeys(),
    decode: decodeOk,
  }
}
