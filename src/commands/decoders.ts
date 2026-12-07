import {
  ERR_INT_OVERFLOW,
  ERR_UNEXPECTED_REPLY,
  RedisProtocolError,
  makeReplyError,
} from '../errors.ts'
import type { RespValue, Utf8Decoder, Utf8Encoder } from '../resp/index.ts'
import type {
  BMPopResult,
  CommandSpec,
  GeoCoord,
  KeyValueBytesPair,
  KeyValuePair,
  KeyedScoredMember,
  PairScanResult,
  RedisRole,
  RedisTime,
  ScanResult,
  ScoredMember,
  ScoredScanResult,
  StreamEntry,
  StreamReadResult,
  XAutoClaimResult,
} from './types.ts'

function unexpectedReply(expected: string, reply: RespValue): RedisProtocolError {
  return new RedisProtocolError(
    ERR_UNEXPECTED_REPLY,
    `Expected ${expected}, got RESP ${reply.kind}`,
  )
}

function parseStrictFloat(text: string): number {
  const lower = text.toLowerCase()
  if (lower === 'inf' || lower === '+inf') {
    return Number.POSITIVE_INFINITY
  }
  if (lower === '-inf') {
    return Number.NEGATIVE_INFINITY
  }
  if (lower === 'nan') {
    return Number.NaN
  }

  const len = text.length
  if (len === 0) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      'Expected float string, got empty string',
    )
  }

  let i = 0
  const first = text.charCodeAt(0)
  if (first === 0x2b || first === 0x2d) {
    i += 1
  }

  let hasDigits = false
  while (i < len) {
    const ch = text.charCodeAt(i)
    if (ch >= 0x30 && ch <= 0x39) {
      hasDigits = true
      i += 1
    } else {
      break
    }
  }

  if (i < len && text.charCodeAt(i) === 0x2e) {
    i += 1
    while (i < len) {
      const ch = text.charCodeAt(i)
      if (ch >= 0x30 && ch <= 0x39) {
        hasDigits = true
        i += 1
      } else {
        break
      }
    }
  }

  if (!hasDigits) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      `Invalid float string: ${text}`,
    )
  }

  if (i < len) {
    const exp = text.charCodeAt(i)
    if (exp === 0x65 || exp === 0x45) {
      i += 1
      if (i < len) {
        const sign = text.charCodeAt(i)
        if (sign === 0x2b || sign === 0x2d) {
          i += 1
        }
      }
      let hasExpDigits = false
      while (i < len) {
        const ch = text.charCodeAt(i)
        if (ch >= 0x30 && ch <= 0x39) {
          hasExpDigits = true
          i += 1
        } else {
          break
        }
      }
      if (!hasExpDigits) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          `Invalid float exponent: ${text}`,
        )
      }
    }
  }

  if (i !== len) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      `Invalid float string: ${text}`,
    )
  }

  const value = Number(text)
  if (Number.isNaN(value)) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      `Invalid float value: ${text}`,
    )
  }
  return value
}

function parseStrictInt(text: string): number {
  const len = text.length
  if (len === 0) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      'Expected integer string, got empty string',
    )
  }
  let i = 0
  if (text.charCodeAt(0) === 0x2d) {
    i = 1
    if (len === 1) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `Invalid integer string: ${text}`,
      )
    }
  }
  for (; i < len; i += 1) {
    const ch = text.charCodeAt(i)
    if (ch < 0x30 || ch > 0x39) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `Invalid integer string: ${text}`,
      )
    }
  }
  const value = Number(text)
  if (!Number.isSafeInteger(value)) {
    throw new RedisProtocolError(
      ERR_INT_OVERFLOW,
      `Integer string overflows safe integer range: ${text}`,
    )
  }
  return value
}

function decodeIntOrStringInt(reply: RespValue, dec?: Utf8Decoder): number {
  if (reply.kind === 'integer') {
    return reply.value
  }
  if (reply.kind === 'bigint') {
    throw new RedisProtocolError(
      ERR_INT_OVERFLOW,
      `Integer reply ${reply.value.toString()} exceeds safe JS integer range`,
    )
  }
  if (reply.kind === 'bulk' || reply.kind === 'verbatim') {
    return parseStrictInt(decodeRespBytesToUtf8(reply.bytes, dec))
  }
  if (reply.kind === 'simple') {
    return parseStrictInt(reply.value)
  }
  throw unexpectedReply('integer or numeric string', reply)
}

export function decodeRespBytesToUtf8(
  bytes: Uint8Array,
  dec?: Utf8Decoder,
): string {
  return (dec ?? new TextDecoder('utf-8')).decode(bytes)
}

export function decodeOk(reply: RespValue, dec?: Utf8Decoder): void {
  if (reply.kind === 'simple' && reply.value === 'OK') {
    return
  }
  if (
    reply.kind === 'bulk' &&
    decodeRespBytesToUtf8(reply.bytes, dec) === 'OK'
  ) {
    return
  }
  throw unexpectedReply('OK status reply', reply)
}

export function decodeOkOrNull(reply: RespValue, dec?: Utf8Decoder): boolean {
  if (reply.kind === 'null') {
    return false
  }
  decodeOk(reply, dec)
  return true
}

export function decodeString(reply: RespValue, dec?: Utf8Decoder): string {
  switch (reply.kind) {
    case 'simple':
      return reply.value
    case 'bulk':
    case 'verbatim':
      return decodeRespBytesToUtf8(reply.bytes, dec)
    default:
      throw unexpectedReply('string', reply)
  }
}

export function decodeNullableString(
  reply: RespValue,
  dec?: Utf8Decoder,
): string | null {
  if (reply.kind === 'null') {
    return null
  }
  return decodeString(reply, dec)
}

export function decodeBytes(
  reply: RespValue,
  _dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): Uint8Array {
  switch (reply.kind) {
    case 'bulk':
    case 'verbatim':
      return reply.bytes
    case 'simple':
      return (enc ?? new TextEncoder()).encode(reply.value)
    default:
      throw unexpectedReply('bytes', reply)
  }
}

export function decodeNullableBytes(
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): Uint8Array | null {
  if (reply.kind === 'null') {
    return null
  }
  return decodeBytes(reply, dec, enc)
}

export function decodeInt(reply: RespValue): number {
  if (reply.kind === 'integer') {
    return reply.value
  }
  if (reply.kind === 'bigint') {
    throw new RedisProtocolError(
      ERR_INT_OVERFLOW,
      `Integer reply ${reply.value.toString()} exceeds safe JS integer range`,
    )
  }
  throw unexpectedReply('integer', reply)
}

export function decodeNullableInt(reply: RespValue): number | null {
  if (reply.kind === 'null') {
    return null
  }
  return decodeInt(reply)
}

export function decodeBigInt(reply: RespValue): bigint {
  if (reply.kind === 'bigint') {
    return reply.value
  }
  if (reply.kind === 'integer') {
    return BigInt(reply.value)
  }
  throw unexpectedReply('integer or bigint', reply)
}

export function decodeBool(reply: RespValue): boolean {
  if (reply.kind === 'boolean') {
    return reply.value
  }
  if (reply.kind === 'integer') {
    if (reply.value === 1) {
      return true
    }
    if (reply.value === 0) {
      return false
    }
  }
  throw unexpectedReply('boolean or 0/1 integer', reply)
}

export function decodeFloat(reply: RespValue, dec?: Utf8Decoder): number {
  switch (reply.kind) {
    case 'double':
    case 'integer':
      return reply.value
    case 'simple':
      return parseStrictFloat(reply.value)
    case 'bulk':
    case 'verbatim':
      return parseStrictFloat(decodeRespBytesToUtf8(reply.bytes, dec))
    default:
      throw unexpectedReply('float', reply)
  }
}

export function decodeNullableFloat(
  reply: RespValue,
  dec?: Utf8Decoder,
): number | null {
  if (reply.kind === 'null') {
    return null
  }
  return decodeFloat(reply, dec)
}

export function decodeStringArray(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly string[] {
  if (reply.kind !== 'array' && reply.kind !== 'set') {
    throw unexpectedReply('array or set', reply)
  }
  const out: string[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeString(item, dec))
  }
  return out
}

export function decodeNullableStringArrayOrNull(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly string[] | null {
  if (reply.kind === 'null') {
    return null
  }
  return decodeStringArray(reply, dec)
}

export function decodeBytesArray(
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): readonly Uint8Array[] {
  if (reply.kind !== 'array' && reply.kind !== 'set') {
    throw unexpectedReply('array or set', reply)
  }
  const out: Uint8Array[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeBytes(item, dec, enc))
  }
  return out
}

export function decodeNullableStringArray(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly (string | null)[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array', reply)
  }
  const out: (string | null)[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeNullableString(item, dec))
  }
  return out
}

export function decodeNullableBytesArray(
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): readonly (Uint8Array | null)[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array', reply)
  }
  const out: (Uint8Array | null)[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeNullableBytes(item, dec, enc))
  }
  return out
}

export function decodeIntArray(reply: RespValue): readonly number[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array', reply)
  }
  const out: number[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeInt(item))
  }
  return out
}

export function decodeBoolArray(reply: RespValue): readonly boolean[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array', reply)
  }
  const out: boolean[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeBool(item))
  }
  return out
}

export function decodeNullableFloatArray(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly (number | null)[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array', reply)
  }
  const out: (number | null)[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeNullableFloat(item, dec))
  }
  return out
}

export function decodeStringMap(
  reply: RespValue,
  dec?: Utf8Decoder,
): Map<string, string> {
  const out = new Map<string, string>()
  if (reply.kind === 'map') {
    for (let i = 0; i < reply.entries.length; i += 1) {
      const entry = reply.entries[i]
      if (entry === undefined) {
        continue
      }
      out.set(decodeString(entry.key, dec), decodeString(entry.value, dec))
    }
    return out
  }
  if (reply.kind === 'array') {
    if (reply.items.length % 2 !== 0) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `Expected even-length array for map, got length ${reply.items.length}`,
      )
    }
    for (let i = 0; i < reply.items.length; i += 2) {
      const key = reply.items[i]
      const val = reply.items[i + 1]
      if (key === undefined || val === undefined) {
        continue
      }
      out.set(decodeString(key, dec), decodeString(val, dec))
    }
    return out
  }
  throw unexpectedReply('map or even-length array', reply)
}

export function decodeBytesMap(
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): Map<string, Uint8Array> {
  const out = new Map<string, Uint8Array>()
  if (reply.kind === 'map') {
    for (let i = 0; i < reply.entries.length; i += 1) {
      const entry = reply.entries[i]
      if (entry === undefined) {
        continue
      }
      out.set(
        decodeString(entry.key, dec),
        decodeBytes(entry.value, dec, enc),
      )
    }
    return out
  }
  if (reply.kind === 'array') {
    if (reply.items.length % 2 !== 0) {
      throw new RedisProtocolError(
        ERR_UNEXPECTED_REPLY,
        `Expected even-length array for bytes map, got length ${reply.items.length}`,
      )
    }
    for (let i = 0; i < reply.items.length; i += 2) {
      const key = reply.items[i]
      const val = reply.items[i + 1]
      if (key === undefined || val === undefined) {
        continue
      }
      out.set(decodeString(key, dec), decodeBytes(val, dec, enc))
    }
    return out
  }
  throw unexpectedReply('map or even-length array', reply)
}

export function decodeStringSet(
  reply: RespValue,
  dec?: Utf8Decoder,
): Set<string> {
  if (reply.kind !== 'set' && reply.kind !== 'array') {
    throw unexpectedReply('set or array', reply)
  }
  const out = new Set<string>()
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.add(decodeString(item, dec))
  }
  return out
}

export function decodeScoredMembers(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly ScoredMember[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array of scored members', reply)
  }
  const items = reply.items
  if (items.length === 0) {
    return []
  }

  const first = items[0]
  if (first !== undefined && first.kind === 'array') {
    // RESP3 nested [[member, score], ...]
    const out: ScoredMember[] = []
    for (let i = 0; i < items.length; i += 1) {
      const pair = items[i]
      if (pair === undefined || pair.kind !== 'array' || pair.items.length !== 2) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 2-element [member, score] pair',
        )
      }
      const memberVal = pair.items[0]
      const scoreVal = pair.items[1]
      if (memberVal === undefined || scoreVal === undefined) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 2-element [member, score] pair',
        )
      }
      out.push({
        member: decodeString(memberVal, dec),
        score: decodeFloat(scoreVal, dec),
      })
    }
    return out
  }

  // RESP2 flat alternating [member, score, ...]
  if (items.length % 2 !== 0) {
    throw new RedisProtocolError(
      ERR_UNEXPECTED_REPLY,
      `Expected even-length flat scored array, got length ${items.length}`,
    )
  }
  const out: ScoredMember[] = []
  for (let i = 0; i < items.length; i += 2) {
    const memberVal = items[i]
    const scoreVal = items[i + 1]
    if (memberVal === undefined || scoreVal === undefined) {
      continue
    }
    out.push({
      member: decodeString(memberVal, dec),
      score: decodeFloat(scoreVal, dec),
    })
  }
  return out
}

export function decodeScanResult(
  reply: RespValue,
  dec?: Utf8Decoder,
): ScanResult {
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('2-element SCAN array', reply)
  }
  const cursorVal = reply.items[0]
  const itemsVal = reply.items[1]
  if (cursorVal === undefined || itemsVal === undefined) {
    throw unexpectedReply('2-element SCAN array', reply)
  }
  return {
    cursor: decodeString(cursorVal, dec),
    items: decodeStringArray(itemsVal, dec),
  }
}

export function decodePairScanResult(
  reply: RespValue,
  dec?: Utf8Decoder,
): PairScanResult {
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('2-element HSCAN array', reply)
  }
  const cursorVal = reply.items[0]
  const entriesVal = reply.items[1]
  if (cursorVal === undefined || entriesVal === undefined) {
    throw unexpectedReply('2-element HSCAN array', reply)
  }
  return {
    cursor: decodeString(cursorVal, dec),
    entries: decodeStringMap(entriesVal, dec),
  }
}

export function decodeScoredScanResult(
  reply: RespValue,
  dec?: Utf8Decoder,
): ScoredScanResult {
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('2-element ZSCAN array', reply)
  }
  const cursorVal = reply.items[0]
  const itemsVal = reply.items[1]
  if (cursorVal === undefined || itemsVal === undefined) {
    throw unexpectedReply('2-element ZSCAN array', reply)
  }
  return {
    cursor: decodeString(cursorVal, dec),
    items: decodeScoredMembers(itemsVal, dec),
  }
}

export function decodeStreamEntries(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly StreamEntry[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('stream entries array', reply)
  }
  const out: StreamEntry[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined || item.kind === 'null') {
      continue
    }
    if (item.kind !== 'array' || item.items.length !== 2) {
      throw unexpectedReply('2-element stream entry [id, fields]', item)
    }
    const idVal = item.items[0]
    const fieldsVal = item.items[1]
    if (idVal === undefined || fieldsVal === undefined) {
      throw unexpectedReply('2-element stream entry [id, fields]', item)
    }
    const fields =
      fieldsVal.kind === 'null'
        ? new Map<string, string>()
        : decodeStringMap(fieldsVal, dec)
    out.push({
      id: decodeString(idVal, dec),
      fields,
    })
  }
  return out
}

export function decodeStreamRead(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly StreamReadResult[] {
  if (reply.kind === 'null') {
    return []
  }
  if (reply.kind === 'map') {
    const out: StreamReadResult[] = []
    for (let i = 0; i < reply.entries.length; i += 1) {
      const entry = reply.entries[i]
      if (entry === undefined) {
        continue
      }
      out.push({
        stream: decodeString(entry.key, dec),
        entries: decodeStreamEntries(entry.value, dec),
      })
    }
    return out
  }
  if (reply.kind === 'array') {
    const out: StreamReadResult[] = []
    for (let i = 0; i < reply.items.length; i += 1) {
      const item = reply.items[i]
      if (item === undefined || item.kind !== 'array' || item.items.length !== 2) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 2-element [stream, entries] item in XREAD reply',
        )
      }
      const streamVal = item.items[0]
      const entriesVal = item.items[1]
      if (streamVal === undefined || entriesVal === undefined) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 2-element [stream, entries] item in XREAD reply',
        )
      }
      out.push({
        stream: decodeString(streamVal, dec),
        entries: decodeStreamEntries(entriesVal, dec),
      })
    }
    return out
  }
  throw unexpectedReply('null, map, or array for XREAD', reply)
}

export function decodeXAutoClaimResult(
  reply: RespValue,
  dec?: Utf8Decoder,
): XAutoClaimResult {
  if (reply.kind !== 'array' || reply.items.length < 2) {
    throw unexpectedReply('XAUTOCLAIM array', reply)
  }
  const nextIdVal = reply.items[0]
  const entriesVal = reply.items[1]
  if (nextIdVal === undefined || entriesVal === undefined) {
    throw unexpectedReply('XAUTOCLAIM array', reply)
  }
  const deletedVal = reply.items[2]
  const deletedIds =
    deletedVal !== undefined && deletedVal.kind === 'array'
      ? decodeStringArray(deletedVal, dec)
      : []
  return {
    nextId: decodeString(nextIdVal, dec),
    entries: decodeStreamEntries(entriesVal, dec),
    deletedIds,
  }
}

export function decodeGeoPos(
  reply: RespValue,
  dec?: Utf8Decoder,
): readonly (GeoCoord | null)[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array for GEOPOS', reply)
  }
  const out: (GeoCoord | null)[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined || item.kind === 'null') {
      out.push(null)
      continue
    }
    if (item.kind !== 'array' || item.items.length !== 2) {
      throw unexpectedReply('2-element [lon, lat] pair', item)
    }
    const lonVal = item.items[0]
    const latVal = item.items[1]
    if (lonVal === undefined || latVal === undefined) {
      throw unexpectedReply('2-element [lon, lat] pair', item)
    }
    out.push({
      longitude: decodeFloat(lonVal, dec),
      latitude: decodeFloat(latVal, dec),
    })
  }
  return out
}

export function decodeRole(reply: RespValue, dec?: Utf8Decoder): RedisRole {
  if (reply.kind !== 'array' || reply.items.length < 2) {
    throw unexpectedReply('ROLE array', reply)
  }
  const roleVal = reply.items[0]
  if (roleVal === undefined) {
    throw unexpectedReply('ROLE array', reply)
  }
  const role = decodeString(roleVal, dec)
  if (role === 'master') {
    if (reply.items.length < 3) {
      throw unexpectedReply('master ROLE array of length 3', reply)
    }
    const offsetVal = reply.items[1]
    const replicasVal = reply.items[2]
    if (
      offsetVal === undefined ||
      replicasVal === undefined ||
      replicasVal.kind !== 'array'
    ) {
      throw unexpectedReply('master ROLE array', reply)
    }
    const replicas: {
      readonly host: string
      readonly port: number
      readonly offset: number
    }[] = []
    for (let i = 0; i < replicasVal.items.length; i += 1) {
      const rep = replicasVal.items[i]
      if (rep === undefined || rep.kind !== 'array' || rep.items.length < 3) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 3-element replica tuple in master ROLE',
        )
      }
      const hostVal = rep.items[0]
      const portVal = rep.items[1]
      const repOffsetVal = rep.items[2]
      if (
        hostVal === undefined ||
        portVal === undefined ||
        repOffsetVal === undefined
      ) {
        throw new RedisProtocolError(
          ERR_UNEXPECTED_REPLY,
          'Expected 3-element replica tuple in master ROLE',
        )
      }
      replicas.push({
        host: decodeString(hostVal, dec),
        port: decodeIntOrStringInt(portVal, dec),
        offset: decodeIntOrStringInt(repOffsetVal, dec),
      })
    }
    return {
      kind: 'master',
      replicationOffset: decodeIntOrStringInt(offsetVal, dec),
      replicas,
    }
  }
  if (role === 'slave') {
    if (reply.items.length < 5) {
      throw unexpectedReply('slave ROLE array of length 5', reply)
    }
    const hostVal = reply.items[1]
    const portVal = reply.items[2]
    const stateVal = reply.items[3]
    const offsetVal = reply.items[4]
    if (
      hostVal === undefined ||
      portVal === undefined ||
      stateVal === undefined ||
      offsetVal === undefined
    ) {
      throw unexpectedReply('slave ROLE array', reply)
    }
    return {
      kind: 'slave',
      host: decodeString(hostVal, dec),
      port: decodeIntOrStringInt(portVal, dec),
      state: decodeString(stateVal, dec),
      offset: decodeIntOrStringInt(offsetVal, dec),
    }
  }
  if (role === 'sentinel') {
    const mastersVal = reply.items[1]
    if (mastersVal === undefined) {
      throw unexpectedReply('sentinel ROLE array', reply)
    }
    return {
      kind: 'sentinel',
      masters: decodeStringArray(mastersVal, dec),
    }
  }
  throw new RedisProtocolError(
    ERR_UNEXPECTED_REPLY,
    `Unknown Redis ROLE kind: ${role}`,
  )
}

export function decodeTime(reply: RespValue, dec?: Utf8Decoder): RedisTime {
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('2-element TIME array', reply)
  }
  const secVal = reply.items[0]
  const usecVal = reply.items[1]
  if (secVal === undefined || usecVal === undefined) {
    throw unexpectedReply('2-element TIME array', reply)
  }
  return {
    seconds: decodeIntOrStringInt(secVal, dec),
    microseconds: decodeIntOrStringInt(usecVal, dec),
  }
}

export function decodeBitField(reply: RespValue): readonly (number | null)[] {
  if (reply.kind !== 'array') {
    throw unexpectedReply('array for BITFIELD', reply)
  }
  const out: (number | null)[] = []
  for (let i = 0; i < reply.items.length; i += 1) {
    const item = reply.items[i]
    if (item === undefined) {
      continue
    }
    out.push(decodeNullableInt(item))
  }
  return out
}

export function decodeKeyValuePair(
  reply: RespValue,
  dec?: Utf8Decoder,
): KeyValuePair | null {
  if (reply.kind === 'null') {
    return null
  }
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('null or 2-element [key, value] array', reply)
  }
  const keyVal = reply.items[0]
  const valueVal = reply.items[1]
  if (keyVal === undefined || valueVal === undefined) {
    throw unexpectedReply('2-element [key, value] array', reply)
  }
  return {
    key: decodeString(keyVal, dec),
    value: decodeString(valueVal, dec),
  }
}

export function decodeKeyValueBytesPair(
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): KeyValueBytesPair | null {
  if (reply.kind === 'null') {
    return null
  }
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('null or 2-element [key, bytes] array', reply)
  }
  const keyVal = reply.items[0]
  const valueVal = reply.items[1]
  if (keyVal === undefined || valueVal === undefined) {
    throw unexpectedReply('2-element [key, bytes] array', reply)
  }
  return {
    key: decodeString(keyVal, dec),
    value: decodeBytes(valueVal, dec, enc),
  }
}

export function decodeKeyedScoredMember(
  reply: RespValue,
  dec?: Utf8Decoder,
): KeyedScoredMember | null {
  if (reply.kind === 'null') {
    return null
  }
  if (reply.kind !== 'array' || reply.items.length !== 3) {
    throw unexpectedReply('null or 3-element [key, member, score] array', reply)
  }
  const keyVal = reply.items[0]
  const memberVal = reply.items[1]
  const scoreVal = reply.items[2]
  if (keyVal === undefined || memberVal === undefined || scoreVal === undefined) {
    throw unexpectedReply('3-element [key, member, score] array', reply)
  }
  return {
    key: decodeString(keyVal, dec),
    member: decodeString(memberVal, dec),
    score: decodeFloat(scoreVal, dec),
  }
}

export function decodeBMPopResult(
  reply: RespValue,
  dec?: Utf8Decoder,
): BMPopResult | null {
  if (reply.kind === 'null') {
    return null
  }
  if (reply.kind !== 'array' || reply.items.length !== 2) {
    throw unexpectedReply('null or 2-element [key, elements] array', reply)
  }
  const keyVal = reply.items[0]
  const elementsVal = reply.items[1]
  if (keyVal === undefined || elementsVal === undefined) {
    throw unexpectedReply('2-element [key, elements] array', reply)
  }
  return {
    key: decodeString(keyVal, dec),
    elements: decodeStringArray(elementsVal, dec),
  }
}

export function decodeRaw(reply: RespValue): RespValue {
  return reply
}

export function decodeReplyForSpec<T>(
  spec: CommandSpec<T>,
  reply: RespValue,
  dec?: Utf8Decoder,
  enc?: Utf8Encoder,
): T {
  if (reply.kind === 'error') {
    throw makeReplyError(reply.prefix, reply.message, spec.name)
  }
  return spec.decode(reply, dec, enc)
}
