import { U8x16 } from '#simd'
import {
  ERR_INVALID_PREFIX,
  ERR_INVALID_PROTOCOL,
  ERR_LIMIT_EXCEEDED,
  RedisProtocolError,
  assertNever,
  splitRespError,
} from '../errors.ts'
import type {
  RespDecoderLimits,
  RespMapEntry,
  RespReply,
  RespValue,
  Utf8Decoder,
} from './types.ts'

const DEFAULT_MAX_NESTING_DEPTH = 64
const DEFAULT_MAX_BULK_BYTES = 536_870_912
const DEFAULT_MAX_COLLECTION_LEN = 16_777_216

const SHRINK_THRESHOLD = 65_536
const SHRINK_TARGET = 16_384
const COMPACT_THRESHOLD = 4_096
const SLAB_SIZE = 16_384
const MAX_SLAB_ITEM = 4_096

const BYTE_CR = 0x0d // '\r'
const BYTE_LF = 0x0a // '\n'
const BYTE_PLUS = 0x2b // '+'
const BYTE_MINUS = 0x2d // '-'
const BYTE_COLON = 0x3a // ':'
const BYTE_DOLLAR = 0x24 // '$'
const BYTE_STAR = 0x2a // '*'
const BYTE_UNDERSCORE = 0x5f // '_'
const BYTE_HASH = 0x23 // '#'
const BYTE_COMMA = 0x2c // ','
const BYTE_LPAREN = 0x28 // '('
const BYTE_BANG = 0x21 // '!'
const BYTE_EQUALS = 0x3d // '='
const BYTE_PERCENT = 0x25 // '%'
const BYTE_TILDE = 0x7e // '~'
const BYTE_PIPE = 0x7c // '|'
const BYTE_GT = 0x3e // '>'



type DecoderFrame =
  | {
      readonly kind: 'array'
      readonly target: number
      readonly items: RespValue[]
    }
  | {
      readonly kind: 'set'
      readonly target: number
      readonly items: RespValue[]
    }
  | {
      readonly kind: 'push'
      readonly target: number
      readonly items: RespValue[]
    }
  | {
      readonly kind: 'map'
      readonly target: number
      readonly entries: RespMapEntry[]
      pendingKey: RespValue | null
    }
  | {
      readonly kind: 'attr'
      readonly target: number
      readonly entries: RespMapEntry[]
      pendingKey: RespValue | null
    }

type PendingBulk =
  | { readonly kind: 'none' }
  | { readonly kind: 'bulk'; readonly length: number }
  | { readonly kind: 'bulk-error'; readonly length: number }
  | { readonly kind: 'verbatim'; readonly length: number }

type StepResult =
  | { readonly kind: 'need-more' }
  | {
      readonly kind: 'progress'
      readonly nextPos: number
      readonly reply: RespReply | null
    }

function findLineFeed(buf: Uint8Array, start: number, end: number): number {
  if (start >= end) {
    return -1
  }
  const idx = start >= buf.length ? -1 : U8x16.findByte(buf, start, BYTE_LF)
  return idx < 0 || idx >= end ? -1 : idx
}

function isDigit(b: number): boolean {
  return b >= 0x30 && b <= 0x39
}

function matchAscii3(
  buf: Uint8Array,
  start: number,
  c0: number,
  c1: number,
  c2: number,
): boolean {
  return buf[start] === c0 && buf[start + 1] === c1 && buf[start + 2] === c2
}

export class RespDecoder {
  private buf: Uint8Array = new Uint8Array(0)
  private readPos = 0
  private writePos = 0
  private readonly emptyBytes: Uint8Array = new Uint8Array(0)
  private slab: Uint8Array = new Uint8Array(0)
  private slabOffset = 0
  private readonly textDec: Utf8Decoder = new TextDecoder('utf-8')
  private readonly maxNestingDepth: number
  private readonly maxBulkBytes: number
  private readonly maxCollectionLen: number
  private readonly returnBuffers: boolean
  private readonly stack: DecoderFrame[] = []
  private pendingBulk: PendingBulk = { kind: 'none' }
  private pendingAttrs: readonly RespMapEntry[] | null = null
  private corrupted = false

  constructor(limits?: RespDecoderLimits) {
    this.maxNestingDepth = limits?.maxNestingDepth ?? DEFAULT_MAX_NESTING_DEPTH
    this.maxBulkBytes = limits?.maxBulkBytes ?? DEFAULT_MAX_BULK_BYTES
    this.maxCollectionLen = limits?.maxCollectionLen ?? DEFAULT_MAX_COLLECTION_LEN
    this.returnBuffers = limits?.returnBuffers ?? true
  }

  get bufferByteLength(): number {
    return this.buf.byteLength
  }

  reset(): void {
    this.buf = new Uint8Array(0)
    this.readPos = 0
    this.writePos = 0
    this.slab = new Uint8Array(0)
    this.slabOffset = 0
    this.stack.length = 0
    this.pendingBulk = { kind: 'none' }
    this.pendingAttrs = null
    this.corrupted = false
  }

  private copyOwnedBytes(
    buf: Uint8Array,
    start: number,
    end: number,
  ): Uint8Array {
    const len = end - start
    if (len <= 0) {
      return this.emptyBytes
    }
    if (len <= MAX_SLAB_ITEM) {
      if (this.slab.byteLength - this.slabOffset < len) {
        this.slab = new Uint8Array(SLAB_SIZE)
        this.slabOffset = 0
      }
      const out = this.slab.subarray(this.slabOffset, this.slabOffset + len)
      out.set(buf.subarray(start, end))
      this.slabOffset += len
      return out
    }
    const out = new Uint8Array(len)
    out.set(buf.subarray(start, end))
    return out
  }

  decodeAll(chunk: Uint8Array): RespReply[] {
    const replies: RespReply[] = []
    this.feed(chunk, (reply) => {
      replies.push(reply)
    })
    return replies
  }

  feed(chunk: Uint8Array, onReply: (reply: RespReply) => void): void {
    if (this.corrupted) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'RESP decoder is corrupted',
      )
    }
    if (chunk.byteLength === 0 && this.writePos === this.readPos) {
      return
    }

    const usingFastPath = this.writePos === 0
    let src: Uint8Array
    let pos: number
    let end: number

    if (usingFastPath) {
      src = chunk
      pos = 0
      end = chunk.byteLength
    } else {
      this.appendToBuffer(chunk)
      src = this.buf
      pos = this.readPos
      end = this.writePos
    }

    try {
      while (pos < end) {
        let step: StepResult
        try {
          step = this.parseStep(src, pos, end)
        } catch (err) {
          this.corrupted = true
          throw err
        }
        if (step.kind === 'need-more') {
          break
        }
        pos = step.nextPos
        if (step.reply !== null) {
          onReply(step.reply)
        }
      }
    } finally {
      if (!this.corrupted) {
        if (usingFastPath) {
          const rem = end - pos
          if (rem > 0) {
            this.storeTail(src, pos, end)
          } else if (this.buf.byteLength > SHRINK_THRESHOLD) {
            this.buf = new Uint8Array(0)
          }
        } else {
          this.readPos = pos
          this.compactOrShrink()
        }
      }
    }
  }

  private appendToBuffer(chunk: Uint8Array): void {
    const needed = chunk.byteLength
    if (needed === 0) {
      return
    }
    const rem = this.writePos - this.readPos
    if (this.buf.byteLength - this.writePos >= needed) {
      this.buf.set(chunk, this.writePos)
      this.writePos += needed
      return
    }
    if (this.readPos > 0 && this.buf.byteLength - rem >= needed) {
      this.buf.copyWithin(0, this.readPos, this.writePos)
      this.readPos = 0
      this.writePos = rem
      this.buf.set(chunk, this.writePos)
      this.writePos += needed
      return
    }
    const total = rem + needed
    let nextCap = this.buf.byteLength === 0 ? COMPACT_THRESHOLD : this.buf.byteLength
    while (nextCap < total) {
      nextCap *= 2
    }
    const next = new Uint8Array(nextCap)
    if (rem > 0) {
      next.set(this.buf.subarray(this.readPos, this.writePos), 0)
    }
    next.set(chunk, rem)
    this.buf = next
    this.readPos = 0
    this.writePos = total
  }

  private storeTail(src: Uint8Array, pos: number, end: number): void {
    const rem = end - pos
    if (
      this.buf.byteLength < rem ||
      (this.buf.byteLength > SHRINK_THRESHOLD && rem <= SHRINK_TARGET)
    ) {
      const cap =
        rem <= COMPACT_THRESHOLD
          ? COMPACT_THRESHOLD
          : rem <= SHRINK_TARGET
            ? SHRINK_TARGET
            : rem
      this.buf = new Uint8Array(cap)
    }
    this.buf.set(src.subarray(pos, end), 0)
    this.readPos = 0
    this.writePos = rem
  }

  private compactOrShrink(): void {
    if (this.readPos === this.writePos) {
      if (this.buf.byteLength > SHRINK_THRESHOLD) {
        this.buf = new Uint8Array(0)
      }
      this.readPos = 0
      this.writePos = 0
      return
    }
    if (this.readPos > 0) {
      const rem = this.writePos - this.readPos
      if (this.buf.byteLength > SHRINK_THRESHOLD && rem <= SHRINK_TARGET) {
        const next = new Uint8Array(SHRINK_TARGET)
        next.set(this.buf.subarray(this.readPos, this.writePos), 0)
        this.buf = next
        this.readPos = 0
        this.writePos = rem
      } else if (
        this.readPos >= COMPACT_THRESHOLD ||
        this.readPos * 2 >= this.buf.byteLength
      ) {
        this.buf.copyWithin(0, this.readPos, this.writePos)
        this.readPos = 0
        this.writePos = rem
      }
    }
  }

  private parseStep(buf: Uint8Array, pos: number, end: number): StepResult {
    if (this.pendingBulk.kind !== 'none') {
      const pending = this.pendingBulk
      const need = pending.length + 2
      const avail = end - pos
      if (avail === pending.length + 1 && buf[pos + pending.length] !== BYTE_CR) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Missing CR after RESP bulk payload',
        )
      }
      if (avail < need) {
        return { kind: 'need-more' }
      }
      const cr = buf[pos + pending.length]
      const lf = buf[pos + pending.length + 1]
      if (cr !== BYTE_CR || lf !== BYTE_LF) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Missing CRLF after RESP bulk payload',
        )
      }
      const nextPos = pos + need
      this.pendingBulk = { kind: 'none' }

      switch (pending.kind) {
        case 'bulk': {
          if (!this.returnBuffers) {
            const value = this.textDec.decode(
              buf.subarray(pos, pos + pending.length),
            )
            return {
              kind: 'progress',
              nextPos,
              reply: this.deliverValue({ kind: 'simple', value }),
            }
          }
          const bytes = this.copyOwnedBytes(buf, pos, pos + pending.length)
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'bulk', bytes }),
          }
        }
        case 'bulk-error': {
          const text = this.textDec.decode(
            buf.subarray(pos, pos + pending.length),
          )
          const { prefix, message } = splitRespError(text)
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'error', prefix, message }),
          }
        }
        case 'verbatim': {
          const b0 = buf[pos]
          const b1 = buf[pos + 1]
          const b2 = buf[pos + 2]
          const sep = buf[pos + 3]
          if (
            b0 === undefined ||
            b1 === undefined ||
            b2 === undefined ||
            sep !== BYTE_COLON ||
            b0 >= 0x80 ||
            b1 >= 0x80 ||
            b2 >= 0x80
          ) {
            throw new RedisProtocolError(
              ERR_INVALID_PROTOCOL,
              'Invalid RESP3 verbatim string format header',
            )
          }
          const format = String.fromCharCode(b0, b1, b2)
          const bytes = this.copyOwnedBytes(buf, pos + 4, pos + pending.length)
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'verbatim', format, bytes }),
          }
        }
        default:
          return assertNever(pending)
      }
    }

    const prefix = buf[pos]
    if (prefix === undefined) {
      return { kind: 'need-more' }
    }

    const nlIdx = findLineFeed(buf, pos + 1, end)
    if (nlIdx === -1) {
      return { kind: 'need-more' }
    }
    if (nlIdx === pos + 1 || buf[nlIdx - 1] !== BYTE_CR) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Missing CR before LF in RESP line',
      )
    }

    const lineStart = pos + 1
    const lineEnd = nlIdx - 1
    const nextPos = nlIdx + 1

    switch (prefix) {
      case BYTE_PLUS: {
        const value = this.textDec.decode(buf.subarray(lineStart, lineEnd))
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue({ kind: 'simple', value }),
        }
      }
      case BYTE_MINUS: {
        const text = this.textDec.decode(buf.subarray(lineStart, lineEnd))
        const { prefix: errPrefix, message } = splitRespError(text)
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue({
            kind: 'error',
            prefix: errPrefix,
            message,
          }),
        }
      }
      case BYTE_COLON: {
        const val = this.parseInteger(buf, lineStart, lineEnd)
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue(val),
        }
      }
      case BYTE_DOLLAR: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          true,
          this.maxBulkBytes,
          'bulk string',
        )
        if (len === -1) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'null' }),
          }
        }
        this.pendingBulk = { kind: 'bulk', length: len }
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_STAR: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          true,
          this.maxCollectionLen,
          'array',
        )
        if (len === -1) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'null' }),
          }
        }
        this.checkNestingDepth()
        if (len === 0) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'array', items: [] }),
          }
        }
        this.stack.push({ kind: 'array', target: len, items: [] })
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_UNDERSCORE: {
        if (lineEnd !== lineStart) {
          throw new RedisProtocolError(
            ERR_INVALID_PROTOCOL,
            'Invalid RESP3 null payload (expected empty line)',
          )
        }
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue({ kind: 'null' }),
        }
      }
      case BYTE_HASH: {
        if (lineEnd - lineStart !== 1) {
          throw new RedisProtocolError(
            ERR_INVALID_PROTOCOL,
            'Invalid RESP3 boolean payload',
          )
        }
        const ch = buf[lineStart]
        if (ch === 0x74) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'boolean', value: true }),
          }
        }
        if (ch === 0x66) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'boolean', value: false }),
          }
        }
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Invalid RESP3 boolean payload (expected t or f)',
        )
      }
      case BYTE_COMMA: {
        const value = this.parseDouble(buf, lineStart, lineEnd)
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue({ kind: 'double', value }),
        }
      }
      case BYTE_LPAREN: {
        const value = this.parseBigInt(buf, lineStart, lineEnd)
        return {
          kind: 'progress',
          nextPos,
          reply: this.deliverValue({ kind: 'bigint', value }),
        }
      }
      case BYTE_BANG: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxBulkBytes,
          'bulk error',
        )
        this.pendingBulk = { kind: 'bulk-error', length: len }
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_EQUALS: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxBulkBytes,
          'verbatim string',
        )
        if (len < 4) {
          throw new RedisProtocolError(
            ERR_INVALID_PROTOCOL,
            `Invalid RESP3 verbatim string length: ${len} (minimum 4)`,
          )
        }
        this.pendingBulk = { kind: 'verbatim', length: len }
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_PERCENT: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxCollectionLen,
          'map',
        )
        this.checkNestingDepth()
        if (len === 0) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'map', entries: [] }),
          }
        }
        this.stack.push({
          kind: 'map',
          target: len,
          entries: [],
          pendingKey: null,
        })
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_TILDE: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxCollectionLen,
          'set',
        )
        this.checkNestingDepth()
        if (len === 0) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'set', items: [] }),
          }
        }
        this.stack.push({ kind: 'set', target: len, items: [] })
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_PIPE: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxCollectionLen,
          'attribute',
        )
        this.checkNestingDepth()
        if (len === 0) {
          if (this.stack.length === 0 && this.pendingAttrs === null) {
            this.pendingAttrs = []
          }
          return { kind: 'progress', nextPos, reply: null }
        }
        this.stack.push({
          kind: 'attr',
          target: len,
          entries: [],
          pendingKey: null,
        })
        return { kind: 'progress', nextPos, reply: null }
      }
      case BYTE_GT: {
        const len = this.parseLength(
          buf,
          lineStart,
          lineEnd,
          false,
          this.maxCollectionLen,
          'push',
        )
        this.checkNestingDepth()
        if (len === 0) {
          return {
            kind: 'progress',
            nextPos,
            reply: this.deliverValue({ kind: 'push', items: [] }),
          }
        }
        this.stack.push({ kind: 'push', target: len, items: [] })
        return { kind: 'progress', nextPos, reply: null }
      }
      default:
        throw new RedisProtocolError(
          ERR_INVALID_PREFIX,
          `Unknown RESP prefix byte: 0x${prefix.toString(16)}`,
        )
    }
  }

  private checkNestingDepth(): void {
    if (this.stack.length >= this.maxNestingDepth) {
      throw new RedisProtocolError(
        ERR_LIMIT_EXCEEDED,
        `RESP nesting depth exceeded limit of ${this.maxNestingDepth}`,
      )
    }
  }

  private parseLength(
    buf: Uint8Array,
    start: number,
    end: number,
    allowNegOne: boolean,
    maxAllowed: number,
    label: string,
  ): number {
    if (start >= end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        `Empty RESP ${label} length`,
      )
    }
    const first = buf[start]
    if (first === BYTE_MINUS) {
      if (allowNegOne && end - start === 2 && buf[start + 1] === 0x31) {
        return -1
      }
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        `Invalid negative RESP ${label} length`,
      )
    }

    let value = 0
    let exceeded = false
    for (let i = start; i < end; i += 1) {
      const b = buf[i]
      if (b === undefined || !isDigit(b)) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          `Invalid RESP ${label} length`,
        )
      }
      if (!exceeded) {
        value = value * 10 + (b - 0x30)
        if (value > maxAllowed) {
          exceeded = true
        }
      }
    }
    if (exceeded) {
      throw new RedisProtocolError(
        ERR_LIMIT_EXCEEDED,
        `RESP ${label} length exceeded limit of ${maxAllowed}`,
      )
    }
    return value
  }

  private parseInteger(buf: Uint8Array, start: number, end: number): RespValue {
    if (start >= end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Empty RESP integer payload',
      )
    }
    let p = start
    let neg = false
    if (buf[p] === BYTE_MINUS) {
      neg = true
      p += 1
    }
    if (p >= end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Invalid RESP integer payload',
      )
    }
    const digits = end - p
    if (digits <= 15) {
      let acc = 0
      for (let i = p; i < end; i += 1) {
        const b = buf[i]
        if (b === undefined || !isDigit(b)) {
          throw new RedisProtocolError(
            ERR_INVALID_PROTOCOL,
            'Invalid RESP integer payload',
          )
        }
        acc = acc * 10 + (b - 0x30)
      }
      const value = neg ? (acc === 0 ? 0 : -acc) : acc
      return { kind: 'integer', value }
    }

    for (let i = p; i < end; i += 1) {
      const b = buf[i]
      if (b === undefined || !isDigit(b)) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Invalid RESP integer payload',
        )
      }
    }
    const big = BigInt(this.textDec.decode(buf.subarray(start, end)))
    const minSafe = BigInt(Number.MIN_SAFE_INTEGER)
    const maxSafe = BigInt(Number.MAX_SAFE_INTEGER)
    if (big >= minSafe && big <= maxSafe) {
      return { kind: 'integer', value: Number(big) }
    }
    return { kind: 'bigint', value: big }
  }

  private parseBigInt(buf: Uint8Array, start: number, end: number): bigint {
    if (start >= end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Empty RESP3 bignum payload',
      )
    }
    let p = start
    if (buf[p] === BYTE_MINUS) {
      p += 1
    }
    if (p >= end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Invalid RESP3 bignum payload',
      )
    }
    for (let i = p; i < end; i += 1) {
      const b = buf[i]
      if (b === undefined || !isDigit(b)) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Invalid RESP3 bignum payload',
        )
      }
    }
    return BigInt(this.textDec.decode(buf.subarray(start, end)))
  }

  private parseDouble(buf: Uint8Array, start: number, end: number): number {
    const len = end - start
    if (len <= 0) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Empty RESP3 double payload',
      )
    }
    // Special literals: inf, +inf, -inf, nan
    if (len === 3) {
      if (matchAscii3(buf, start, 0x69, 0x6e, 0x66)) {
        return Number.POSITIVE_INFINITY
      }
      if (matchAscii3(buf, start, 0x6e, 0x61, 0x6e)) {
        return Number.NaN
      }
    } else if (len === 4) {
      const sign = buf[start]
      if (
        sign === BYTE_PLUS &&
        matchAscii3(buf, start + 1, 0x69, 0x6e, 0x66)
      ) {
        return Number.POSITIVE_INFINITY
      }
      if (
        sign === BYTE_MINUS &&
        matchAscii3(buf, start + 1, 0x69, 0x6e, 0x66)
      ) {
        return Number.NEGATIVE_INFINITY
      }
    }

    let p = start
    const first = buf[p]
    if (first === BYTE_PLUS || first === BYTE_MINUS) {
      p += 1
    }

    let intDigits = 0
    while (p < end) {
      const b = buf[p]
      if (b !== undefined && isDigit(b)) {
        intDigits += 1
        p += 1
      } else {
        break
      }
    }

    let fracDigits = 0
    if (p < end && buf[p] === 0x2e) {
      p += 1
      while (p < end) {
        const b = buf[p]
        if (b !== undefined && isDigit(b)) {
          fracDigits += 1
          p += 1
        } else {
          break
        }
      }
    }

    if (intDigits === 0 && fracDigits === 0) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Invalid RESP3 double payload',
      )
    }

    if (p < end && (buf[p] === 0x65 || buf[p] === 0x45)) {
      p += 1
      if (p < end && (buf[p] === BYTE_PLUS || buf[p] === BYTE_MINUS)) {
        p += 1
      }
      let expDigits = 0
      while (p < end) {
        const b = buf[p]
        if (b !== undefined && isDigit(b)) {
          expDigits += 1
          p += 1
        } else {
          break
        }
      }
      if (expDigits === 0) {
        throw new RedisProtocolError(
          ERR_INVALID_PROTOCOL,
          'Invalid RESP3 double exponent',
        )
      }
    }

    if (p !== end) {
      throw new RedisProtocolError(
        ERR_INVALID_PROTOCOL,
        'Invalid trailing characters in RESP3 double payload',
      )
    }

    return Number(this.textDec.decode(buf.subarray(start, end)))
  }

  private deliverValue(val: RespValue): RespReply | null {
    let current: RespValue = val
    while (this.stack.length > 0) {
      const top = this.stack[this.stack.length - 1]
      if (top === undefined) {
        break
      }
      switch (top.kind) {
        case 'array': {
          top.items.push(current)
          if (top.items.length < top.target) {
            return null
          }
          this.stack.pop()
          current = { kind: 'array', items: top.items }
          break
        }
        case 'set': {
          top.items.push(current)
          if (top.items.length < top.target) {
            return null
          }
          this.stack.pop()
          current = { kind: 'set', items: top.items }
          break
        }
        case 'push': {
          top.items.push(current)
          if (top.items.length < top.target) {
            return null
          }
          this.stack.pop()
          current = { kind: 'push', items: top.items }
          break
        }
        case 'map': {
          if (top.pendingKey === null) {
            top.pendingKey = current
            return null
          }
          top.entries.push({ key: top.pendingKey, value: current })
          top.pendingKey = null
          if (top.entries.length < top.target) {
            return null
          }
          this.stack.pop()
          current = { kind: 'map', entries: top.entries }
          break
        }
        case 'attr': {
          if (top.pendingKey === null) {
            top.pendingKey = current
            return null
          }
          top.entries.push({ key: top.pendingKey, value: current })
          top.pendingKey = null
          if (top.entries.length < top.target) {
            return null
          }
          this.stack.pop()
          if (this.stack.length === 0) {
            if (this.pendingAttrs === null) {
              this.pendingAttrs = top.entries
            } else {
              this.pendingAttrs = [...this.pendingAttrs, ...top.entries]
            }
          }
          return null
        }
        default:
          return assertNever(top)
      }
    }
    const attrs = this.pendingAttrs
    this.pendingAttrs = null
    return { value: current, attrs }
  }
}
