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

export function keySlot(key: RedisKey, textEnc?: Utf8Encoder): number {
  const bytes =
    typeof key === 'string'
      ? (textEnc ?? new TextEncoder()).encode(key)
      : key
  const len = bytes.length

  let open = -1
  for (let i = 0; i < len; i += 1) {
    if (bytes[i] === 0x7b) {
      open = i
      break
    }
  }

  if (open !== -1) {
    for (let j = open + 1; j < len; j += 1) {
      if (bytes[j] === 0x7d) {
        if (j > open + 1) {
          return crc16Ccitt(bytes, open + 1, j) & 0x3fff
        }
        break
      }
    }
  }

  return crc16Ccitt(bytes, 0, len) & 0x3fff
}

export function extractCommandSlot(
  keys: KeySpec,
  textEnc?: Utf8Encoder,
): CommandSlotResult {
  switch (keys.kind) {
    case 'none':
      return { kind: 'none' }

    case 'single':
      return { kind: 'slot', slot: keySlot(keys.key, textEnc) }

    case 'multi': {
      const list = keys.keys
      if (list.length === 0) {
        return { kind: 'none' }
      }
      const first = list[0]
      if (first === undefined) {
        return { kind: 'none' }
      }
      const expected = keySlot(first, textEnc)
      for (let i = 1; i < list.length; i += 1) {
        const k = list[i]
        if (k !== undefined && keySlot(k, textEnc) !== expected) {
          return { kind: 'cross-slot' }
        }
      }
      return { kind: 'slot', slot: expected }
    }

    default:
      return assertNever(keys)
  }
}
