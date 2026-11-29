import type { RespArg, Utf8Encoder } from './types.ts'

const BYTE_STAR = 0x2a // '*'
const BYTE_DOLLAR = 0x24 // '$'
const BYTE_CR = 0x0d // '\r'
const BYTE_LF = 0x0a // '\n'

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
    out[i] = 0x30 + (v % 10)
    v = Math.floor(v / 10)
  }
  return offset + digits
}

export class RespEncoder {
  private readonly textEnc: Utf8Encoder = new TextEncoder()

  private encodeArgBytes(arg: RespArg): Uint8Array {
    if (arg instanceof Uint8Array) {
      return arg
    }
    if (typeof arg === 'string') {
      return this.textEnc.encode(arg)
    }
    if (typeof arg === 'number') {
      if (Number.isNaN(arg)) {
        return this.textEnc.encode('nan')
      }
      if (arg === Number.POSITIVE_INFINITY) {
        return this.textEnc.encode('+inf')
      }
      if (arg === Number.NEGATIVE_INFINITY) {
        return this.textEnc.encode('-inf')
      }
      return this.textEnc.encode(String(arg))
    }
    return this.textEnc.encode(arg.toString(10))
  }

  encodeCommand(args: readonly RespArg[]): Uint8Array {
    const count = args.length
    const payloads: Uint8Array[] = []
    let totalBytes = 1 + asciiDecimalLength(count) + 2

    for (let i = 0; i < count; i += 1) {
      const arg = args[i]
      if (arg === undefined) {
        continue
      }
      const bytes = this.encodeArgBytes(arg)
      payloads.push(bytes)
      totalBytes += 1 + asciiDecimalLength(bytes.byteLength) + 2 + bytes.byteLength + 2
    }

    const out = new Uint8Array(totalBytes)
    let pos = 0
    out[pos] = BYTE_STAR
    pos += 1
    pos = writeAsciiDecimal(out, pos, payloads.length)
    out[pos] = BYTE_CR
    out[pos + 1] = BYTE_LF
    pos += 2

    for (let i = 0; i < payloads.length; i += 1) {
      const payload = payloads[i]
      if (payload === undefined) {
        continue
      }
      out[pos] = BYTE_DOLLAR
      pos += 1
      pos = writeAsciiDecimal(out, pos, payload.byteLength)
      out[pos] = BYTE_CR
      out[pos + 1] = BYTE_LF
      pos += 2
      out.set(payload, pos)
      pos += payload.byteLength
      out[pos] = BYTE_CR
      out[pos + 1] = BYTE_LF
      pos += 2
    }

    return out
  }

  encodeBatch(commands: readonly (readonly RespArg[])[]): Uint8Array {
    const cmdPayloads: Uint8Array[][] = []
    let totalBytes = 0

    for (let c = 0; c < commands.length; c += 1) {
      const args = commands[c]
      if (args === undefined) {
        continue
      }
      const payloads: Uint8Array[] = []
      totalBytes += 1 + asciiDecimalLength(args.length) + 2
      for (let i = 0; i < args.length; i += 1) {
        const arg = args[i]
        if (arg === undefined) {
          continue
        }
        const bytes = this.encodeArgBytes(arg)
        payloads.push(bytes)
        totalBytes += 1 + asciiDecimalLength(bytes.byteLength) + 2 + bytes.byteLength + 2
      }
      cmdPayloads.push(payloads)
    }

    const out = new Uint8Array(totalBytes)
    let pos = 0

    for (let c = 0; c < cmdPayloads.length; c += 1) {
      const payloads = cmdPayloads[c]
      if (payloads === undefined) {
        continue
      }
      out[pos] = BYTE_STAR
      pos += 1
      pos = writeAsciiDecimal(out, pos, payloads.length)
      out[pos] = BYTE_CR
      out[pos + 1] = BYTE_LF
      pos += 2

      for (let i = 0; i < payloads.length; i += 1) {
        const payload = payloads[i]
        if (payload === undefined) {
          continue
        }
        out[pos] = BYTE_DOLLAR
        pos += 1
        pos = writeAsciiDecimal(out, pos, payload.byteLength)
        out[pos] = BYTE_CR
        out[pos + 1] = BYTE_LF
        pos += 2
        out.set(payload, pos)
        pos += payload.byteLength
        out[pos] = BYTE_CR
        out[pos + 1] = BYTE_LF
        pos += 2
      }
    }

    return out
  }
}
