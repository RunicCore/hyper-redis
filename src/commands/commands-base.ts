import type {
  RespArg,
  RespReply,
  RespValue,
  Utf8Decoder,
  Utf8Encoder,
} from '../resp/index.ts'
import {
  aclWhoAmISpec,
  appendSpec,
  bitCountSpec,
  bitFieldSpec,
  bitOpSpec,
  bitPosSpec,
  clientIdSpec,
  clientSetNameSpec,
  configGetSpec,
  configSetSpec,
  copySpec,
  dbSizeSpec,
  decrBySpec,
  decrSpec,
  delSpec,
  dumpSpec,
  echoSpec,
  evalRoSpec,
  evalShaRoSpec,
  evalShaSpec,
  evalSpec,
  existsSpec,
  expireAtSpec,
  expireSpec,
  fCallRoSpec,
  fCallSpec,
  flushDbSpec,
  functionDeleteSpec,
  functionListSpec,
  functionLoadSpec,
  geoAddSpec,
  geoDistSpec,
  geoHashSpec,
  geoPosSpec,
  geoSearchSpec,
  geoSearchStoreSpec,
  getBitSpec,
  getBytesSpec,
  getDelSpec,
  getExSpec,
  getRangeSpec,
  getSpec,
  hDelSpec,
  hExistsSpec,
  hExpireSpec,
  hGetAllBytesSpec,
  hGetAllSpec,
  hGetBytesSpec,
  hGetSpec,
  hIncrByFloatSpec,
  hIncrBySpec,
  hKeysSpec,
  hLenSpec,
  hMGetBytesSpec,
  hMGetSpec,
  hScanSpec,
  hSetNxSpec,
  hSetSpec,
  hTtlSpec,
  hValsSpec,
  incrByBigIntSpec,
  incrByFloatSpec,
  incrBySpec,
  incrSpec,
  infoSpec,
  lIndexSpec,
  lLenSpec,
  lMoveSpec,
  lPopBytesSpec,
  lPopCountSpec,
  lPopSpec,
  lPosCountSpec,
  lPosSpec,
  lPushSpec,
  lPushXSpec,
  lRangeBytesSpec,
  lRangeSpec,
  lRemSpec,
  lSetSpec,
  lTrimSpec,
  mGetBytesSpec,
  mGetSpec,
  mSetNxSpec,
  mSetSpec,
  pExpireAtSpec,
  pExpireSpec,
  pTtlSpec,
  persistSpec,
  pfAddSpec,
  pfCountSpec,
  pfMergeSpec,
  pingSpec,
  rPopBytesSpec,
  rPopCountSpec,
  rPopSpec,
  rPushSpec,
  rPushXSpec,
  renameNxSpec,
  renameSpec,
  restoreSpec,
  roleSpec,
  sAddSpec,
  sCardSpec,
  sDiffSpec,
  sDiffStoreSpec,
  sInterSpec,
  sInterStoreSpec,
  sIsMemberSpec,
  sMIsMemberSpec,
  sMembersSpec,
  sMoveSpec,
  sPopSpec,
  sRandMemberSpec,
  sRemSpec,
  sScanSpec,
  sUnionSpec,
  sUnionStoreSpec,
  scanSpec,
  scriptExistsSpec,
  scriptFlushSpec,
  scriptLoadSpec,
  setBitSpec,
  setGetSpec,
  setRangeSpec,
  setSpec,
  strLenSpec,
  timeSpec,
  ttlSpec,
  typeSpec,
  unlinkSpec,
  xAckSpec,
  xAddSpec,
  xAutoClaimSpec,
  xClaimSpec,
  xDelSpec,
  xGroupCreateConsumerSpec,
  xGroupCreateSpec,
  xGroupDelConsumerSpec,
  xGroupDestroySpec,
  xInfoConsumersSpec,
  xInfoGroupsSpec,
  xInfoStreamSpec,
  xLenSpec,
  xPendingSpec,
  xRangeSpec,
  xReadGroupSpec,
  xReadSpec,
  xRevRangeSpec,
  xTrimSpec,
  zAddSpec,
  zCardSpec,
  zCountSpec,
  zDiffSpec,
  zDiffStoreSpec,
  zIncrBySpec,
  zInterSpec,
  zInterStoreSpec,
  zLexCountSpec,
  zMScoreSpec,
  zPopMaxSpec,
  zPopMinSpec,
  zRangeSpec,
  zRangeStoreSpec,
  zRangeWithScoresSpec,
  zRankSpec,
  zRemRangeByLexSpec,
  zRemRangeByRankSpec,
  zRemRangeByScoreSpec,
  zRemSpec,
  zRevRankSpec,
  zScanSpec,
  zScoreSpec,
  zUnionSpec,
  zUnionStoreSpec,
} from './specs.ts'
import type {
  BitCountRange,
  BitFieldOp,
  BitOpOperation,
  BitPosOptions,
  CommandCallOptions,
  CommandSpec,
  CopyOptions,
  GeoAddOptions,
  GeoCoord,
  GeoMember,
  GeoSearchOptions,
  GeoUnit,
  GetExOptions,
  HExpireOptions,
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
  XReadGroupOptions,
  XReadOptions,
  XReadStream,
  ZAddOptions,
  ZAggregateOptions,
  ZRangeOptions,
} from './types.ts'

import { makeReplyError } from '../errors.ts'
import {
  decodeInt,
  decodeNullableBytes,
  decodeNullableString,
  decodeNullableStringArray,
  decodeOkOrNull,
  decodeReplyForSpec,
  decodeString,
  decodeStringMap,
} from './decoders.ts'

export { decodeReplyForSpec } from './decoders.ts'

export abstract class RedisCommandsBase {
  protected readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  protected readonly textEnc: Utf8Encoder = new TextEncoder()

  protected abstract dispatchSpec(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue>

  protected async sendChecked(
    spec: CommandSpec<unknown>,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    const reply = await this.dispatchSpec(spec, opts)
    if (reply.kind === 'error') {
      throw makeReplyError(reply.prefix, reply.message, spec.name)
    }
    return reply
  }

  async exec<T>(spec: CommandSpec<T>, opts?: CommandCallOptions): Promise<T> {
    const reply = await this.dispatchSpec(spec, opts)
    return decodeReplyForSpec(spec, reply, this.textDec, this.textEnc)
  }

  abstract raw(name: string, ...args: RespArg[]): Promise<RespValue>
  abstract rawWithAttrs(name: string, ...args: RespArg[]): Promise<RespReply>

  // ==========================================================================
  // Strings & Bitmaps
  // ==========================================================================

  async get(key: RedisKey, opts?: CommandCallOptions): Promise<string | null> {
    return decodeNullableString(
      await this.sendChecked(getSpec(key), opts),
      this.textDec,
    )
  }

  async getBytes(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Uint8Array | null> {
    return decodeNullableBytes(
      await this.sendChecked(getBytesSpec(key), opts),
      this.textDec,
      this.textEnc,
    )
  }

  async set(
    key: RedisKey,
    value: RespArg,
    setOpts?: SetOptions,
    callOpts?: CommandCallOptions,
  ): Promise<boolean> {
    return decodeOkOrNull(
      await this.sendChecked(setSpec(key, value, setOpts), callOpts),
      this.textDec,
    )
  }

  setGet(
    key: RedisKey,
    value: RespArg,
    setOpts?: SetOptions,
    callOpts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(setGetSpec(key, value, setOpts), callOpts)
  }

  async mGet(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly (string | null)[]> {
    return decodeNullableStringArray(
      await this.sendChecked(mGetSpec(keys), opts),
      this.textDec,
    )
  }

  mGetBytes(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly (Uint8Array | null)[]> {
    return this.exec(mGetBytesSpec(keys), opts)
  }

  mSet(
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(mSetSpec(entries), opts)
  }

  mSetNx(
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(mSetNxSpec(entries), opts)
  }

  getDel(key: RedisKey, opts?: CommandCallOptions): Promise<string | null> {
    return this.exec(getDelSpec(key), opts)
  }

  getEx(
    key: RedisKey,
    getExOpts?: GetExOptions,
    callOpts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(getExSpec(key, getExOpts), callOpts)
  }

  async incr(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return decodeInt(await this.sendChecked(incrSpec(key), opts))
  }

  incrBy(
    key: RedisKey,
    increment: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(incrBySpec(key, increment), opts)
  }

  incrByBigInt(
    key: RedisKey,
    increment: bigint,
    opts?: CommandCallOptions,
  ): Promise<bigint> {
    return this.exec(incrByBigIntSpec(key, increment), opts)
  }

  incrByFloat(
    key: RedisKey,
    increment: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(incrByFloatSpec(key, increment), opts)
  }

  decr(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(decrSpec(key), opts)
  }

  decrBy(
    key: RedisKey,
    decrement: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(decrBySpec(key, decrement), opts)
  }

  append(
    key: RedisKey,
    value: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(appendSpec(key, value), opts)
  }

  getRange(
    key: RedisKey,
    start: number,
    end: number,
    opts?: CommandCallOptions,
  ): Promise<string> {
    return this.exec(getRangeSpec(key, start, end), opts)
  }

  setRange(
    key: RedisKey,
    offset: number,
    value: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(setRangeSpec(key, offset, value), opts)
  }

  strLen(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(strLenSpec(key), opts)
  }

  setBit(
    key: RedisKey,
    offset: number,
    bit: 0 | 1,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(setBitSpec(key, offset, bit), opts)
  }

  getBit(
    key: RedisKey,
    offset: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(getBitSpec(key, offset), opts)
  }

  bitCount(
    key: RedisKey,
    range?: BitCountRange,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(bitCountSpec(key, range), opts)
  }

  bitOp(
    operation: BitOpOperation,
    destKey: RedisKey,
    sourceKeys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(bitOpSpec(operation, destKey, sourceKeys), opts)
  }

  bitPos(
    key: RedisKey,
    bit: 0 | 1,
    posOpts?: BitPosOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(bitPosSpec(key, bit, posOpts), callOpts)
  }

  bitField(
    key: RedisKey,
    ops: readonly BitFieldOp[],
    opts?: CommandCallOptions,
  ): Promise<readonly (number | null)[]> {
    return this.exec(bitFieldSpec(key, ops), opts)
  }

  // ==========================================================================
  // Keys & Server
  // ==========================================================================

  async del(keys: readonly RedisKey[], opts?: CommandCallOptions): Promise<number> {
    return decodeInt(await this.sendChecked(delSpec(keys), opts))
  }

  unlink(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(unlinkSpec(keys), opts)
  }

  exists(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(existsSpec(keys), opts)
  }

  expire(
    key: RedisKey,
    seconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(expireSpec(key, seconds, condition), opts)
  }

  pExpire(
    key: RedisKey,
    milliseconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(pExpireSpec(key, milliseconds, condition), opts)
  }

  expireAt(
    key: RedisKey,
    unixSeconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(expireAtSpec(key, unixSeconds, condition), opts)
  }

  pExpireAt(
    key: RedisKey,
    unixMilliseconds: number,
    condition?: 'nx' | 'xx' | 'gt' | 'lt',
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(pExpireAtSpec(key, unixMilliseconds, condition), opts)
  }

  ttl(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(ttlSpec(key), opts)
  }

  pTtl(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(pTtlSpec(key), opts)
  }

  persist(key: RedisKey, opts?: CommandCallOptions): Promise<boolean> {
    return this.exec(persistSpec(key), opts)
  }

  type(key: RedisKey, opts?: CommandCallOptions): Promise<string> {
    return this.exec(typeSpec(key), opts)
  }

  rename(
    key: RedisKey,
    newKey: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(renameSpec(key, newKey), opts)
  }

  renameNx(
    key: RedisKey,
    newKey: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(renameNxSpec(key, newKey), opts)
  }

  copy(
    source: RedisKey,
    destination: RedisKey,
    copyOpts?: CopyOptions,
    callOpts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(copySpec(source, destination, copyOpts), callOpts)
  }

  dump(key: RedisKey, opts?: CommandCallOptions): Promise<Uint8Array | null> {
    return this.exec(dumpSpec(key), opts)
  }

  restore(
    key: RedisKey,
    ttlMs: number,
    serialized: Uint8Array,
    restoreOpts?: RestoreOptions,
    callOpts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(restoreSpec(key, ttlMs, serialized, restoreOpts), callOpts)
  }

  scan(
    cursor: string,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): Promise<ScanResult> {
    return this.exec(scanSpec(cursor, scanOpts), callOpts)
  }

  async *scanIter(
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): AsyncGenerator<string, void, undefined> {
    let cursor = '0'
    do {
      const page = await this.scan(cursor, scanOpts, callOpts)
      cursor = page.cursor
      for (let i = 0; i < page.items.length; i += 1) {
        const item = page.items[i]
        if (item !== undefined) {
          yield item
        }
      }
    } while (cursor !== '0')
  }

  async ping(message?: string, opts?: CommandCallOptions): Promise<string> {
    return decodeString(
      await this.sendChecked(pingSpec(message), opts),
      this.textDec,
    )
  }

  echo(message: string, opts?: CommandCallOptions): Promise<string> {
    return this.exec(echoSpec(message), opts)
  }

  dbSize(opts?: CommandCallOptions): Promise<number> {
    return this.exec(dbSizeSpec(), opts)
  }

  flushDb(mode?: 'ASYNC' | 'SYNC', opts?: CommandCallOptions): Promise<void> {
    return this.exec(flushDbSpec(mode), opts)
  }

  info(section?: string, opts?: CommandCallOptions): Promise<string> {
    return this.exec(infoSpec(section), opts)
  }

  time(opts?: CommandCallOptions): Promise<RedisTime> {
    return this.exec(timeSpec(), opts)
  }

  role(opts?: CommandCallOptions): Promise<RedisRole> {
    return this.exec(roleSpec(), opts)
  }

  clientSetName(name: string, opts?: CommandCallOptions): Promise<void> {
    return this.exec(clientSetNameSpec(name), opts)
  }

  clientId(opts?: CommandCallOptions): Promise<number> {
    return this.exec(clientIdSpec(), opts)
  }

  aclWhoAmI(opts?: CommandCallOptions): Promise<string> {
    return this.exec(aclWhoAmISpec(), opts)
  }

  configGet(
    parameter: string,
    opts?: CommandCallOptions,
  ): Promise<Map<string, string>> {
    return this.exec(configGetSpec(parameter), opts)
  }

  configSet(
    parameter: string,
    value: string,
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(configSetSpec(parameter, value), opts)
  }

  // ==========================================================================
  // Hashes
  // ==========================================================================

  hGet(
    key: RedisKey,
    field: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(hGetSpec(key, field), opts)
  }

  hGetBytes(
    key: RedisKey,
    field: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Uint8Array | null> {
    return this.exec(hGetBytesSpec(key, field), opts)
  }

  hSet(
    key: RedisKey,
    entries:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(hSetSpec(key, entries), opts)
  }

  hSetNx(
    key: RedisKey,
    field: RedisKey,
    value: RespArg,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(hSetNxSpec(key, field, value), opts)
  }

  hMGet(
    key: RedisKey,
    fields: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly (string | null)[]> {
    return this.exec(hMGetSpec(key, fields), opts)
  }

  hMGetBytes(
    key: RedisKey,
    fields: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly (Uint8Array | null)[]> {
    return this.exec(hMGetBytesSpec(key, fields), opts)
  }

  async hGetAll(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Map<string, string>> {
    return decodeStringMap(
      await this.sendChecked(hGetAllSpec(key), opts),
      this.textDec,
    )
  }

  hGetAllBytes(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Map<string, Uint8Array>> {
    return this.exec(hGetAllBytesSpec(key), opts)
  }

  hDel(
    key: RedisKey,
    fields: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(hDelSpec(key, fields), opts)
  }

  hExists(
    key: RedisKey,
    field: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(hExistsSpec(key, field), opts)
  }

  hIncrBy(
    key: RedisKey,
    field: RedisKey,
    increment: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(hIncrBySpec(key, field, increment), opts)
  }

  hIncrByFloat(
    key: RedisKey,
    field: RedisKey,
    increment: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(hIncrByFloatSpec(key, field, increment), opts)
  }

  hKeys(key: RedisKey, opts?: CommandCallOptions): Promise<readonly string[]> {
    return this.exec(hKeysSpec(key), opts)
  }

  hVals(key: RedisKey, opts?: CommandCallOptions): Promise<readonly string[]> {
    return this.exec(hValsSpec(key), opts)
  }

  hLen(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(hLenSpec(key), opts)
  }

  hExpire(
    key: RedisKey,
    seconds: number,
    fields: readonly RedisKey[],
    hExpireOpts?: HExpireOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly number[]> {
    return this.exec(hExpireSpec(key, seconds, fields, hExpireOpts), callOpts)
  }

  hTtl(
    key: RedisKey,
    fields: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly number[]> {
    return this.exec(hTtlSpec(key, fields), opts)
  }

  hScan(
    key: RedisKey,
    cursor: string,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): Promise<PairScanResult> {
    return this.exec(hScanSpec(key, cursor, scanOpts), callOpts)
  }

  async *hScanIter(
    key: RedisKey,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): AsyncGenerator<readonly [string, string], void, undefined> {
    let cursor = '0'
    do {
      const page = await this.hScan(key, cursor, scanOpts, callOpts)
      cursor = page.cursor
      for (const entry of page.entries) {
        yield entry
      }
    } while (cursor !== '0')
  }

  // ==========================================================================
  // Lists (non-blocking)
  // ==========================================================================

  lPush(
    key: RedisKey,
    values: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(lPushSpec(key, values), opts)
  }

  rPush(
    key: RedisKey,
    values: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(rPushSpec(key, values), opts)
  }

  lPushX(
    key: RedisKey,
    values: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(lPushXSpec(key, values), opts)
  }

  rPushX(
    key: RedisKey,
    values: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(rPushXSpec(key, values), opts)
  }

  lPop(key: RedisKey, opts?: CommandCallOptions): Promise<string | null> {
    return this.exec(lPopSpec(key), opts)
  }

  lPopBytes(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Uint8Array | null> {
    return this.exec(lPopBytesSpec(key), opts)
  }

  lPopCount(
    key: RedisKey,
    count: number,
    opts?: CommandCallOptions,
  ): Promise<readonly string[] | null> {
    return this.exec(lPopCountSpec(key, count), opts)
  }

  rPop(key: RedisKey, opts?: CommandCallOptions): Promise<string | null> {
    return this.exec(rPopSpec(key), opts)
  }

  rPopBytes(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<Uint8Array | null> {
    return this.exec(rPopBytesSpec(key), opts)
  }

  rPopCount(
    key: RedisKey,
    count: number,
    opts?: CommandCallOptions,
  ): Promise<readonly string[] | null> {
    return this.exec(rPopCountSpec(key, count), opts)
  }

  lMove(
    source: RedisKey,
    destination: RedisKey,
    whereFrom: ListDirection,
    whereTo: ListDirection,
    opts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(lMoveSpec(source, destination, whereFrom, whereTo), opts)
  }

  lRange(
    key: RedisKey,
    start: number,
    stop: number,
    opts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(lRangeSpec(key, start, stop), opts)
  }

  lRangeBytes(
    key: RedisKey,
    start: number,
    stop: number,
    opts?: CommandCallOptions,
  ): Promise<readonly Uint8Array[]> {
    return this.exec(lRangeBytesSpec(key, start, stop), opts)
  }

  lIndex(
    key: RedisKey,
    index: number,
    opts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(lIndexSpec(key, index), opts)
  }

  lSet(
    key: RedisKey,
    index: number,
    value: RespArg,
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(lSetSpec(key, index, value), opts)
  }

  lLen(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(lLenSpec(key), opts)
  }

  lRem(
    key: RedisKey,
    count: number,
    value: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(lRemSpec(key, count, value), opts)
  }

  lTrim(
    key: RedisKey,
    start: number,
    stop: number,
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(lTrimSpec(key, start, stop), opts)
  }

  lPos(
    key: RedisKey,
    element: RespArg,
    posOpts?: Omit<LPosOptions, 'count'>,
    callOpts?: CommandCallOptions,
  ): Promise<number | null> {
    return this.exec(lPosSpec(key, element, posOpts), callOpts)
  }

  lPosCount(
    key: RedisKey,
    element: RespArg,
    posOpts?: LPosOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly number[]> {
    return this.exec(lPosCountSpec(key, element, posOpts), callOpts)
  }

  // ==========================================================================
  // Sets
  // ==========================================================================

  sAdd(
    key: RedisKey,
    members: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(sAddSpec(key, members), opts)
  }

  sRem(
    key: RedisKey,
    members: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(sRemSpec(key, members), opts)
  }

  sMembers(key: RedisKey, opts?: CommandCallOptions): Promise<Set<string>> {
    return this.exec(sMembersSpec(key), opts)
  }

  sIsMember(
    key: RedisKey,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(sIsMemberSpec(key, member), opts)
  }

  sMIsMember(
    key: RedisKey,
    members: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<readonly boolean[]> {
    return this.exec(sMIsMemberSpec(key, members), opts)
  }

  sCard(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(sCardSpec(key), opts)
  }

  sPop(key: RedisKey, opts?: CommandCallOptions): Promise<string | null> {
    return this.exec(sPopSpec(key), opts)
  }

  sRandMember(
    key: RedisKey,
    opts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(sRandMemberSpec(key), opts)
  }

  sMove(
    source: RedisKey,
    destination: RedisKey,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(sMoveSpec(source, destination, member), opts)
  }

  sUnion(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<Set<string>> {
    return this.exec(sUnionSpec(keys), opts)
  }

  sUnionStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(sUnionStoreSpec(destination, keys), opts)
  }

  sInter(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<Set<string>> {
    return this.exec(sInterSpec(keys), opts)
  }

  sInterStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(sInterStoreSpec(destination, keys), opts)
  }

  sDiff(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<Set<string>> {
    return this.exec(sDiffSpec(keys), opts)
  }

  sDiffStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(sDiffStoreSpec(destination, keys), opts)
  }

  sScan(
    key: RedisKey,
    cursor: string,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): Promise<ScanResult> {
    return this.exec(sScanSpec(key, cursor, scanOpts), callOpts)
  }

  async *sScanIter(
    key: RedisKey,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): AsyncGenerator<string, void, undefined> {
    let cursor = '0'
    do {
      const page = await this.sScan(key, cursor, scanOpts, callOpts)
      cursor = page.cursor
      for (let i = 0; i < page.items.length; i += 1) {
        const item = page.items[i]
        if (item !== undefined) {
          yield item
        }
      }
    } while (cursor !== '0')
  }

  // ==========================================================================
  // Sorted Sets (non-blocking)
  // ==========================================================================

  zAdd(
    key: RedisKey,
    members: readonly ScoredMember[],
    zAddOpts?: ZAddOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zAddSpec(key, members, zAddOpts), callOpts)
  }

  zRem(
    key: RedisKey,
    members: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zRemSpec(key, members), opts)
  }

  zScore(
    key: RedisKey,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number | null> {
    return this.exec(zScoreSpec(key, member), opts)
  }

  zMScore(
    key: RedisKey,
    members: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<readonly (number | null)[]> {
    return this.exec(zMScoreSpec(key, members), opts)
  }

  zRank(
    key: RedisKey,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number | null> {
    return this.exec(zRankSpec(key, member), opts)
  }

  zRevRank(
    key: RedisKey,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number | null> {
    return this.exec(zRevRankSpec(key, member), opts)
  }

  zCard(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(zCardSpec(key), opts)
  }

  zCount(
    key: RedisKey,
    min: number | string,
    max: number | string,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zCountSpec(key, min, max), opts)
  }

  zLexCount(
    key: RedisKey,
    min: string,
    max: string,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zLexCountSpec(key, min, max), opts)
  }

  zIncrBy(
    key: RedisKey,
    increment: number,
    member: RespArg,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zIncrBySpec(key, increment, member), opts)
  }

  zRange(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    rangeOpts?: ZRangeOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(zRangeSpec(key, start, stop, rangeOpts), callOpts)
  }

  zRangeWithScores(
    key: RedisKey,
    start: number | string,
    stop: number | string,
    rangeOpts?: ZRangeOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly ScoredMember[]> {
    return this.exec(zRangeWithScoresSpec(key, start, stop, rangeOpts), callOpts)
  }

  zRangeStore(
    destination: RedisKey,
    source: RedisKey,
    min: number | string,
    max: number | string,
    rangeOpts?: ZRangeOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(
      zRangeStoreSpec(destination, source, min, max, rangeOpts),
      callOpts,
    )
  }

  zPopMin(
    key: RedisKey,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<readonly ScoredMember[]> {
    return this.exec(zPopMinSpec(key, count), opts)
  }

  zPopMax(
    key: RedisKey,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<readonly ScoredMember[]> {
    return this.exec(zPopMaxSpec(key, count), opts)
  }

  zRemRangeByRank(
    key: RedisKey,
    start: number,
    stop: number,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zRemRangeByRankSpec(key, start, stop), opts)
  }

  zRemRangeByScore(
    key: RedisKey,
    min: number | string,
    max: number | string,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zRemRangeByScoreSpec(key, min, max), opts)
  }

  zRemRangeByLex(
    key: RedisKey,
    min: string,
    max: string,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zRemRangeByLexSpec(key, min, max), opts)
  }

  zUnion(
    keys: readonly RedisKey[],
    aggOpts?: ZAggregateOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(zUnionSpec(keys, aggOpts), callOpts)
  }

  zUnionStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    aggOpts?: ZAggregateOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zUnionStoreSpec(destination, keys, aggOpts), callOpts)
  }

  zInter(
    keys: readonly RedisKey[],
    aggOpts?: ZAggregateOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(zInterSpec(keys, aggOpts), callOpts)
  }

  zInterStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    aggOpts?: ZAggregateOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zInterStoreSpec(destination, keys, aggOpts), callOpts)
  }

  zDiff(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(zDiffSpec(keys), opts)
  }

  zDiffStore(
    destination: RedisKey,
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(zDiffStoreSpec(destination, keys), opts)
  }

  zScan(
    key: RedisKey,
    cursor: string,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): Promise<ScoredScanResult> {
    return this.exec(zScanSpec(key, cursor, scanOpts), callOpts)
  }

  async *zScanIter(
    key: RedisKey,
    scanOpts?: ScanOptions,
    callOpts?: CommandCallOptions,
  ): AsyncGenerator<ScoredMember, void, undefined> {
    let cursor = '0'
    do {
      const page = await this.zScan(key, cursor, scanOpts, callOpts)
      cursor = page.cursor
      for (let i = 0; i < page.items.length; i += 1) {
        const item = page.items[i]
        if (item !== undefined) {
          yield item
        }
      }
    } while (cursor !== '0')
  }

  // ==========================================================================
  // Streams (non-blocking)
  // ==========================================================================

  xAdd(
    key: RedisKey,
    fields:
      | ReadonlyMap<RedisKey, RespArg>
      | readonly (readonly [RedisKey, RespArg])[],
    xAddOpts?: XAddOptions,
    callOpts?: CommandCallOptions,
  ): Promise<string | null> {
    return this.exec(xAddSpec(key, fields, xAddOpts), callOpts)
  }

  xRead(
    streams: readonly XReadStream[],
    readOpts?: XReadOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.exec(xReadSpec(streams, readOpts), callOpts)
  }

  xReadGroup(
    group: string,
    consumer: string,
    streams: readonly XReadStream[],
    readOpts?: XReadGroupOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly StreamReadResult[]> {
    return this.exec(
      xReadGroupSpec(group, consumer, streams, readOpts),
      callOpts,
    )
  }

  xRange(
    key: RedisKey,
    start: string,
    end: string,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<readonly StreamEntry[]> {
    return this.exec(xRangeSpec(key, start, end, count), opts)
  }

  xRevRange(
    key: RedisKey,
    end: string,
    start: string,
    count?: number,
    opts?: CommandCallOptions,
  ): Promise<readonly StreamEntry[]> {
    return this.exec(xRevRangeSpec(key, end, start, count), opts)
  }

  xLen(key: RedisKey, opts?: CommandCallOptions): Promise<number> {
    return this.exec(xLenSpec(key), opts)
  }

  xTrim(
    key: RedisKey,
    strategy: StreamTrimStrategy,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(xTrimSpec(key, strategy), opts)
  }

  xDel(
    key: RedisKey,
    ids: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(xDelSpec(key, ids), opts)
  }

  xGroupCreate(
    key: RedisKey,
    group: string,
    id: string,
    groupOpts?: XGroupCreateOptions,
    callOpts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(xGroupCreateSpec(key, group, id, groupOpts), callOpts)
  }

  xGroupDestroy(
    key: RedisKey,
    group: string,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(xGroupDestroySpec(key, group), opts)
  }

  xGroupCreateConsumer(
    key: RedisKey,
    group: string,
    consumer: string,
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(xGroupCreateConsumerSpec(key, group, consumer), opts)
  }

  xGroupDelConsumer(
    key: RedisKey,
    group: string,
    consumer: string,
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(xGroupDelConsumerSpec(key, group, consumer), opts)
  }

  xAck(
    key: RedisKey,
    group: string,
    ids: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(xAckSpec(key, group, ids), opts)
  }

  xPending(
    key: RedisKey,
    group: string,
    range?: XPendingRangeOptions,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(xPendingSpec(key, group, range), opts)
  }

  xClaim(
    key: RedisKey,
    group: string,
    consumer: string,
    minIdleMs: number,
    ids: readonly string[],
    claimOpts?: XClaimOptions,
    callOpts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(
      xClaimSpec(key, group, consumer, minIdleMs, ids, claimOpts),
      callOpts,
    )
  }

  xAutoClaim(
    key: RedisKey,
    group: string,
    consumer: string,
    minIdleMs: number,
    start: string,
    autoClaimOpts?: XAutoClaimOptions,
    callOpts?: CommandCallOptions,
  ): Promise<XAutoClaimResult> {
    return this.exec(
      xAutoClaimSpec(key, group, consumer, minIdleMs, start, autoClaimOpts),
      callOpts,
    )
  }

  xInfoStream(key: RedisKey, opts?: CommandCallOptions): Promise<RespValue> {
    return this.exec(xInfoStreamSpec(key), opts)
  }

  xInfoGroups(key: RedisKey, opts?: CommandCallOptions): Promise<RespValue> {
    return this.exec(xInfoGroupsSpec(key), opts)
  }

  xInfoConsumers(
    key: RedisKey,
    group: string,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(xInfoConsumersSpec(key, group), opts)
  }

  // ==========================================================================
  // Geo & HyperLogLog
  // ==========================================================================

  geoAdd(
    key: RedisKey,
    members: readonly GeoMember[],
    geoOpts?: GeoAddOptions,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(geoAddSpec(key, members, geoOpts), callOpts)
  }

  geoPos(
    key: RedisKey,
    members: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<readonly (GeoCoord | null)[]> {
    return this.exec(geoPosSpec(key, members), opts)
  }

  geoDist(
    key: RedisKey,
    member1: string,
    member2: string,
    unit?: GeoUnit,
    opts?: CommandCallOptions,
  ): Promise<number | null> {
    return this.exec(geoDistSpec(key, member1, member2, unit), opts)
  }

  geoHash(
    key: RedisKey,
    members: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<readonly (string | null)[]> {
    return this.exec(geoHashSpec(key, members), opts)
  }

  geoSearch(
    key: RedisKey,
    searchOpts: GeoSearchOptions,
    callOpts?: CommandCallOptions,
  ): Promise<readonly string[]> {
    return this.exec(geoSearchSpec(key, searchOpts), callOpts)
  }

  geoSearchStore(
    destination: RedisKey,
    source: RedisKey,
    searchOpts: GeoSearchOptions,
    storeDist?: boolean,
    callOpts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(
      geoSearchStoreSpec(destination, source, searchOpts, storeDist),
      callOpts,
    )
  }

  pfAdd(
    key: RedisKey,
    elements: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<boolean> {
    return this.exec(pfAddSpec(key, elements), opts)
  }

  pfCount(
    keys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<number> {
    return this.exec(pfCountSpec(keys), opts)
  }

  pfMerge(
    destKey: RedisKey,
    sourceKeys: readonly RedisKey[],
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(pfMergeSpec(destKey, sourceKeys), opts)
  }

  // ==========================================================================
  // Scripting & Functions
  // ==========================================================================

  eval(
    script: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(evalSpec(script, keys, args), opts)
  }

  evalSha(
    sha1: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(evalShaSpec(sha1, keys, args), opts)
  }

  evalRo(
    script: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(evalRoSpec(script, keys, args), opts)
  }

  evalShaRo(
    sha1: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(evalShaRoSpec(sha1, keys, args), opts)
  }

  scriptLoad(script: string, opts?: CommandCallOptions): Promise<string> {
    return this.exec(scriptLoadSpec(script), opts)
  }

  scriptExists(
    shas: readonly string[],
    opts?: CommandCallOptions,
  ): Promise<readonly boolean[]> {
    return this.exec(scriptExistsSpec(shas), opts)
  }

  scriptFlush(
    mode?: 'ASYNC' | 'SYNC',
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(scriptFlushSpec(mode), opts)
  }

  fCall(
    fnName: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(fCallSpec(fnName, keys, args), opts)
  }

  fCallRo(
    fnName: string,
    keys: readonly RedisKey[],
    args: readonly RespArg[],
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(fCallRoSpec(fnName, keys, args), opts)
  }

  functionLoad(
    code: string,
    replace?: boolean,
    opts?: CommandCallOptions,
  ): Promise<string> {
    return this.exec(functionLoadSpec(code, replace), opts)
  }

  functionList(
    libraryName?: string,
    opts?: CommandCallOptions,
  ): Promise<RespValue> {
    return this.exec(functionListSpec(libraryName), opts)
  }

  functionDelete(
    libraryName: string,
    opts?: CommandCallOptions,
  ): Promise<void> {
    return this.exec(functionDeleteSpec(libraryName), opts)
  }
}
