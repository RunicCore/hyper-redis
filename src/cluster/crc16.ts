import type { KeySpec, RedisKey } from '../commands/types.ts'
import { assertNever } from '../errors.ts'
import type { Utf8Encoder } from '../resp/index.ts'

export const CLUSTER_SLOTS = 16384

export type CommandSlotResult =
  | { readonly kind: 'none' }
  | { readonly kind: 'slot'; readonly slot: number }
  | { readonly kind: 'cross-slot' }

/**
 * Pure scalar CRC16-CCITT (XMODEM: poly 0x1021, init 0x0000).
 * Zero module-level heap tables for multi-realm safety.
 */
export function crc16Ccitt(
  bytes: Uint8Array,
  start = 0,
  end = bytes.length,
): number {
  const s = start < 0 ? 0 : start
  const e = end > bytes.length ? bytes.length : end
  let crc = 0
  for (let i = s; i < e; i += 1) {
    const b = bytes[i]
    if (b === undefined) {
      continue
    }
    crc ^= b << 8
    for (let bit = 0; bit < 8; bit += 1) {
      if ((crc & 0x8000) !== 0) {
        crc = ((crc << 1) ^ 0x1021) & 0xffff
      } else {
        crc = (crc << 1) & 0xffff
      }
    }
  }
  return crc
}

/**
 * Zero-allocation ASCII fast path for CRC16-CCITT over a string slice.
 * Returns -1 if any code unit is non-ASCII (>= 0x80).
 */
function crc16AsciiRange(str: string, start: number, end: number): number {
  let crc = 0
  for (let i = start; i < end; i += 1) {
    const ch = str.charCodeAt(i)
    if (ch >= 0x80) {
      return -1
    }
    crc ^= ch << 8
    for (let bit = 0; bit < 8; bit += 1) {
      if ((crc & 0x8000) !== 0) {
        crc = ((crc << 1) ^ 0x1021) & 0xffff
      } else {
        crc = (crc << 1) & 0xffff
      }
    }
  }
  return crc
}

export function keySlot(
  key: RedisKey,
  textEnc?: Utf8Encoder,
  scratch?: Uint8Array,
): number {
  if (typeof key === 'string') {
    const len = key.length
    let hashStart = 0
    let hashEnd = len

    let open = -1
    for (let i = 0; i < len; i += 1) {
      if (key.charCodeAt(i) === 0x7b) {
        open = i
        break
      }
    }
    if (open !== -1) {
      for (let j = open + 1; j < len; j += 1) {
        if (key.charCodeAt(j) === 0x7d) {
          if (j > open + 1) {
            hashStart = open + 1
            hashEnd = j
          }
          break
        }
      }
    }

    const asciiCrc = crc16AsciiRange(key, hashStart, hashEnd)
    if (asciiCrc !== -1) {
      return asciiCrc & 0x3fff
    }

    const slice =
      hashStart === 0 && hashEnd === len
        ? key
        : key.slice(hashStart, hashEnd)
    const enc = textEnc ?? new TextEncoder()
    const maxBytes = slice.length * 3
    if (scratch !== undefined && scratch.byteLength >= maxBytes) {
      const encoded = enc.encodeInto(slice, scratch)
      const written = encoded.written ?? 0
      return crc16Ccitt(scratch, 0, written) & 0x3fff
    }
    const buf = new Uint8Array(maxBytes)
    const encoded = enc.encodeInto(slice, buf)
    const written = encoded.written ?? 0
    return crc16Ccitt(buf, 0, written) & 0x3fff
  }

  const len = key.length
  let open = -1
  for (let i = 0; i < len; i += 1) {
    if (key[i] === 0x7b) {
      open = i
      break
    }
  }

  if (open !== -1) {
    for (let j = open + 1; j < len; j += 1) {
      if (key[j] === 0x7d) {
        if (j > open + 1) {
          return crc16Ccitt(key, open + 1, j) & 0x3fff
        }
        break
      }
    }
  }

  return crc16Ccitt(key, 0, len) & 0x3fff
}

export function extractCommandSlot(
  keys: KeySpec,
  textEnc?: Utf8Encoder,
  scratch?: Uint8Array,
): CommandSlotResult {
  switch (keys.kind) {
    case 'none':
      return { kind: 'none' }

    case 'single':
      return { kind: 'slot', slot: keySlot(keys.key, textEnc, scratch) }

    case 'multi': {
      const list = keys.keys
      if (list.length === 0) {
        return { kind: 'none' }
      }
      const first = list[0]
      if (first === undefined) {
        return { kind: 'none' }
      }
      const expected = keySlot(first, textEnc, scratch)
      for (let i = 1; i < list.length; i += 1) {
        const k = list[i]
        if (k !== undefined && keySlot(k, textEnc, scratch) !== expected) {
          return { kind: 'cross-slot' }
        }
      }
      return { kind: 'slot', slot: expected }
    }

    default:
      return assertNever(keys)
  }
}
