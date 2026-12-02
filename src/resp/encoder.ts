import type { RespArg, Utf8Encoder } from './types.ts'

const BYTE_STAR = 0x2a // '*'
const BYTE_DOLLAR = 0x24 // '$'
const BYTE_ZERO = 0x30 // '0'
const BYTE_CR = 0x0d // '\r'
const BYTE_LF = 0x0a // '\n'

const INITIAL_SCRATCH_BYTES = 4_096
const MAX_RETAINED_SCRATCH_BYTES = 65_536

function asciiDecimalLength(n: number): number {
  if (n < 10) return 1
  let len = 1
  let v = n
  while (v >= 10) {
    v = Math.floor(v / 10)
    len += 1
  }
  return len
}

function writeAsciiDecimal(
  out: Uint8Array,
  offset: number,
  n: number,
): number {
  const digits = asciiDecimalLength(n)
  let v = n
  for (let i = offset + digits - 1; i >= offset; i -= 1) {
    out[i] = BYTE_ZERO + (v % 10)
    v = Math.floor(v / 10)
  }
  return offset + digits
}

function argToString(arg: string | number | bigint): string {
  if (typeof arg === 'string') {
    return arg
  }
  if (typeof arg === 'number') {
    if (Number.isNaN(arg)) {
      return 'nan'
    }
    if (arg === Number.POSITIVE_INFINITY) {
      return '+inf'
    }
    if (arg === Number.NEGATIVE_INFINITY) {
      return '-inf'
    }
    return String(arg)
  }
  return arg.toString(10)
}

export class RespEncoder {
  private readonly textEnc: Utf8Encoder = new TextEncoder()
  private scratch: Uint8Array = new Uint8Array(INITIAL_SCRATCH_BYTES)

  private ensureCapacity(required: number): void {
    if (this.scratch.byteLength >= required) {
      return
    }
    let nextCap =
      this.scratch.byteLength === 0
        ? INITIAL_SCRATCH_BYTES
        : this.scratch.byteLength
    while (nextCap < required) {
      nextCap *= 2
    }
    const next = new Uint8Array(nextCap)
    next.set(this.scratch)
    this.scratch = next
  }

  private writeCommand(args: readonly RespArg[], startPos: number): number {
    let validCount = 0
    for (let i = 0; i < args.length; i += 1) {
      if (args[i] !== undefined) {
        validCount += 1
      }
    }

    let pos = startPos
    this.ensureCapacity(pos + 1 + asciiDecimalLength(validCount) + 2)
    this.scratch[pos] = BYTE_STAR
    pos = writeAsciiDecimal(this.scratch, pos + 1, validCount)
    this.scratch[pos] = BYTE_CR
    this.scratch[pos + 1] = BYTE_LF
    pos += 2

    for (let i = 0; i < args.length; i += 1) {
      const arg = args[i]
      if (arg === undefined) {
        continue
      }
      if (arg instanceof Uint8Array) {
        const len = arg.byteLength
        this.ensureCapacity(pos + 1 + asciiDecimalLength(len) + 2 + len + 2)
        this.scratch[pos] = BYTE_DOLLAR
        pos = writeAsciiDecimal(this.scratch, pos + 1, len)
        this.scratch[pos] = BYTE_CR
        this.scratch[pos + 1] = BYTE_LF
        pos += 2
        this.scratch.set(arg, pos)
        pos += len
        this.scratch[pos] = BYTE_CR
        this.scratch[pos + 1] = BYTE_LF
        pos += 2
        continue
      }

      const str = argToString(arg)
      if (str.length === 0) {
        this.ensureCapacity(pos + 6)
        this.scratch[pos] = BYTE_DOLLAR
        this.scratch[pos + 1] = BYTE_ZERO
        this.scratch[pos + 2] = BYTE_CR
        this.scratch[pos + 3] = BYTE_LF
        this.scratch[pos + 4] = BYTE_CR
        this.scratch[pos + 5] = BYTE_LF
        pos += 6
        continue
      }

      const maxBytes = str.length * 3
      const maxDigits = asciiDecimalLength(maxBytes)
      const headerMaxLen = 1 + maxDigits + 2
      this.ensureCapacity(pos + headerMaxLen + maxBytes + 2)

      const payloadStart = pos + headerMaxLen
      const encoded = this.textEnc.encodeInto(
        str,
        this.scratch.subarray(payloadStart),
      )
      const written = encoded.written ?? 0
      const actualDigits = asciiDecimalLength(written)
      const diff = maxDigits - actualDigits
      if (diff > 0) {
        this.scratch.copyWithin(
          payloadStart - diff,
          payloadStart,
          payloadStart + written,
        )
      }

      this.scratch[pos] = BYTE_DOLLAR
      pos = writeAsciiDecimal(this.scratch, pos + 1, written)
      this.scratch[pos] = BYTE_CR
      this.scratch[pos + 1] = BYTE_LF
      pos += 2 + written
      this.scratch[pos] = BYTE_CR
      this.scratch[pos + 1] = BYTE_LF
      pos += 2
    }

    return pos
  }

  private finish(pos: number): Uint8Array {
    const out = this.scratch.slice(0, pos)
    if (this.scratch.byteLength > MAX_RETAINED_SCRATCH_BYTES) {
      this.scratch = new Uint8Array(INITIAL_SCRATCH_BYTES)
    }
    return out
  }

  encodeCommand(args: readonly RespArg[]): Uint8Array {
    const end = this.writeCommand(args, 0)
    return this.finish(end)
  }

  encodeBatch(commands: readonly (readonly RespArg[])[]): Uint8Array {
    let pos = 0
    for (let c = 0; c < commands.length; c += 1) {
      const args = commands[c]
      if (args !== undefined) {
        pos = this.writeCommand(args, pos)
      }
    }
    return this.finish(pos)
  }
}
