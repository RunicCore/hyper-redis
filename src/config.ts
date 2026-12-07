import {
  ERR_INVALID_CONFIG,
  RedisConnectionError,
  assertNever,
} from './errors.ts'
import type { Utf8Decoder, Utf8Encoder } from './resp/index.ts'

export interface RedisTlsOptions {
  readonly ca?: string | Uint8Array | readonly (string | Uint8Array)[]
  readonly cert?: string | Uint8Array
  readonly key?: string | Uint8Array
  readonly passphrase?: string
  readonly servername?: string
  readonly rejectUnauthorized?: boolean
  readonly alpnProtocols?: readonly string[]
  readonly checkServerIdentity?: (
    hostname: string,
    cert: { readonly raw?: Uint8Array },
  ) => Error | undefined
}

export type RedisEndpoint =
  | { readonly kind: 'tcp'; readonly host: string; readonly port: number }
  | { readonly kind: 'unix'; readonly path: string }
  | {
      readonly kind: 'tls'
      readonly host: string
      readonly port: number
      readonly tls: RedisTlsOptions
    }

export interface RedisConfig {
  readonly url?: string
  readonly host?: string
  readonly port?: number
  readonly path?: string
  readonly tls?: boolean | RedisTlsOptions
  readonly username?: string
  readonly password?: string
  readonly db?: number
  readonly clientName?: string
  readonly protocol?: 2 | 3
  readonly allowResp2Fallback?: boolean
  readonly connectTimeoutMs?: number
  readonly commandTimeoutMs?: number
  readonly noDelay?: boolean
  readonly keepAlive?: boolean
  readonly keepAliveInitialDelayMs?: number
  readonly family?: 4 | 6
  readonly offlineQueue?: boolean
  readonly maxOfflineQueue?: number
  readonly autoPipelining?: boolean
  readonly reconnect?: boolean
  readonly maxReconnectAttempts?: number
  readonly reconnectBaseDelayMs?: number
  readonly reconnectMaxDelayMs?: number
  readonly readOnly?: boolean
  readonly lazyConnect?: boolean
  readonly drainTimeoutMs?: number
  readonly maxNestingDepth?: number
  readonly maxBulkBytes?: number
  readonly maxCollectionLen?: number
}

export interface ResolvedRedisConfig {
  readonly endpoint: RedisEndpoint
  readonly username: string | undefined
  readonly password: string | undefined
  readonly db: number
  readonly clientName: string | undefined
  readonly protocol: 2 | 3
  readonly allowResp2Fallback: boolean
  readonly connectTimeoutMs: number
  readonly commandTimeoutMs: number
  readonly noDelay: boolean
  readonly keepAlive: boolean
  readonly keepAliveInitialDelayMs: number
  readonly family: 4 | 6 | undefined
  readonly offlineQueue: boolean
  readonly maxOfflineQueue: number
  readonly autoPipelining: boolean
  readonly reconnect: boolean
  readonly maxReconnectAttempts: number
  readonly reconnectBaseDelayMs: number
  readonly reconnectMaxDelayMs: number
  readonly readOnly: boolean
  readonly lazyConnect: boolean
  readonly drainTimeoutMs: number
  readonly maxNestingDepth: number
  readonly maxBulkBytes: number
  readonly maxCollectionLen: number
}

export interface ParsedRedisUrl {
  readonly endpoint: RedisEndpoint
  readonly username: string | undefined
  readonly password: string | undefined
  readonly db: number | undefined
  readonly clientName: string | undefined
  readonly protocol: 2 | 3 | undefined
  readonly family: 4 | 6 | undefined
  readonly connectTimeoutMs: number | undefined
  readonly commandTimeoutMs: number | undefined
  readonly readOnly: boolean | undefined
}

const DEFAULT_HOST = '127.0.0.1'
const DEFAULT_PORT = 6379
const DEFAULT_CONNECT_TIMEOUT_MS = 10_000
const DEFAULT_COMMAND_TIMEOUT_MS = 0
const DEFAULT_KEEP_ALIVE_INITIAL_DELAY_MS = 0
const DEFAULT_MAX_OFFLINE_QUEUE = 10_000
const DEFAULT_MAX_RECONNECT_ATTEMPTS = 20
const DEFAULT_RECONNECT_BASE_DELAY_MS = 50
const DEFAULT_RECONNECT_MAX_DELAY_MS = 5_000
const DEFAULT_DRAIN_TIMEOUT_MS = 5_000
const DEFAULT_MAX_NESTING_DEPTH = 64
const DEFAULT_MAX_BULK_BYTES = 536_870_912
const DEFAULT_MAX_COLLECTION_LEN = 16_777_216

function invalidConfig(message: string): RedisConnectionError {
  return new RedisConnectionError(ERR_INVALID_CONFIG, message)
}

function hexValue(ch: number): number {
  if (ch >= 0x30 && ch <= 0x39) return ch - 0x30
  if (ch >= 0x41 && ch <= 0x46) return ch - 0x41 + 10
  if (ch >= 0x61 && ch <= 0x66) return ch - 0x61 + 10
  return -1
}

interface UrlCodec {
  enc: Utf8Encoder | undefined
  dec: Utf8Decoder | undefined
  scratch: Uint8Array | undefined
}

function encodeSegmentIntoBytes(
  segment: string,
  codec: UrlCodec,
  out: number[],
): void {
  if (codec.enc === undefined) {
    codec.enc = new TextEncoder()
  }
  const maxBytes = segment.length * 3
  if (codec.scratch === undefined || codec.scratch.byteLength < maxBytes) {
    codec.scratch = new Uint8Array(maxBytes < 128 ? 128 : maxBytes)
  }
  const encoded = codec.enc.encodeInto(segment, codec.scratch)
  const written = encoded.written ?? 0
  for (let j = 0; j < written; j += 1) {
    const b = codec.scratch[j]
    if (b !== undefined) {
      out.push(b)
    }
  }
}

function percentDecode(input: string, label: string, codec: UrlCodec): string {
  const len = input.length
  let hasPercent = false
  for (let i = 0; i < len; i += 1) {
    if (input.charCodeAt(i) === 0x25) {
      hasPercent = true
      break
    }
  }
  if (!hasPercent) {
    return input
  }

  const bytes: number[] = []
  let runStart = 0
  let i = 0
  while (i < len) {
    if (input.charCodeAt(i) === 0x25) {
      if (i > runStart) {
        encodeSegmentIntoBytes(input.slice(runStart, i), codec, bytes)
      }
      if (i + 2 >= len) {
        throw invalidConfig(`Invalid percent-encoding in ${label}`)
      }
      const hi = hexValue(input.charCodeAt(i + 1))
      const lo = hexValue(input.charCodeAt(i + 2))
      if (hi < 0 || lo < 0) {
        throw invalidConfig(`Invalid percent-encoding in ${label}`)
      }
      bytes.push((hi << 4) | lo)
      i += 3
      runStart = i
    } else {
      i += 1
    }
  }
  if (runStart < len) {
    encodeSegmentIntoBytes(input.slice(runStart), codec, bytes)
  }

  const out = new Uint8Array(bytes.length)
  for (let k = 0; k < bytes.length; k += 1) {
    const b = bytes[k]
    if (b !== undefined) {
      out[k] = b
    }
  }
  if (codec.dec === undefined) {
    codec.dec = new TextDecoder('utf-8', { fatal: true })
  }
  try {
    return codec.dec.decode(out)
  } catch (err) {
    throw new RedisConnectionError(
      ERR_INVALID_CONFIG,
      `Invalid UTF-8 in percent-encoded ${label}`,
      undefined,
      { cause: err },
    )
  }
}

function parseStrictNonNegativeInt(raw: string, label: string): number {
  if (raw.length === 0) {
    throw invalidConfig(`Invalid ${label}: empty integer`)
  }
  let value = 0
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw.charCodeAt(i)
    if (ch < 0x30 || ch > 0x39) {
      throw invalidConfig(`Invalid ${label}: "${raw}"`)
    }
    value = value * 10 + (ch - 0x30)
    if (!Number.isSafeInteger(value)) {
      throw invalidConfig(`Invalid ${label}: "${raw}" out of range`)
    }
  }
  return value
}

function parseStrictPort(raw: string): number {
  const port = parseStrictNonNegativeInt(raw, 'port')
  if (port < 1 || port > 65535) {
    throw invalidConfig(`Port out of range (1..65535): ${port}`)
  }
  return port
}

function parseUserinfo(
  userinfo: string,
  codec: UrlCodec,
): {
  readonly username: string | undefined
  readonly password: string | undefined
} {
  let colonIdx = -1
  for (let i = 0; i < userinfo.length; i += 1) {
    if (userinfo.charCodeAt(i) === 0x3a) {
      colonIdx = i
      break
    }
  }
  if (colonIdx === -1) {
    const decoded = percentDecode(userinfo, 'username', codec)
    return {
      username: decoded.length > 0 ? decoded : undefined,
      password: undefined,
    }
  }
  const rawUser = userinfo.slice(0, colonIdx)
  const rawPass = userinfo.slice(colonIdx + 1)
  const username =
    rawUser.length > 0 ? percentDecode(rawUser, 'username', codec) : undefined
  const password = percentDecode(rawPass, 'password', codec)
  return { username, password }
}

function parseHostPort(hostPort: string): {
  readonly host: string
  readonly port: number
} {
  if (hostPort.length === 0) {
    throw invalidConfig('Missing host in Redis URL')
  }
  if (hostPort.charCodeAt(0) === 0x5b) {
    // IPv6 bracketed host: [::1] or [::1]:6379
    let closeIdx = -1
    for (let i = 1; i < hostPort.length; i += 1) {
      if (hostPort.charCodeAt(i) === 0x5d) {
        closeIdx = i
        break
      }
    }
    if (closeIdx === -1) {
      throw invalidConfig(`Unclosed IPv6 bracket in host: "${hostPort}"`)
    }
    const host = hostPort.slice(1, closeIdx)
    if (host.length === 0) {
      throw invalidConfig('Empty IPv6 host in Redis URL')
    }
    const after = hostPort.slice(closeIdx + 1)
    if (after.length === 0) {
      return { host, port: DEFAULT_PORT }
    }
    if (after.charCodeAt(0) !== 0x3a) {
      throw invalidConfig(`Unexpected characters after IPv6 host: "${hostPort}"`)
    }
    const port = parseStrictPort(after.slice(1))
    return { host, port }
  }

  let colonIdx = -1
  for (let i = 0; i < hostPort.length; i += 1) {
    if (hostPort.charCodeAt(i) === 0x3a) {
      if (colonIdx !== -1) {
        throw invalidConfig(
          `Invalid host/port (wrap IPv6 addresses in brackets): "${hostPort}"`,
        )
      }
      colonIdx = i
    }
  }
  if (colonIdx === -1) {
    return { host: hostPort, port: DEFAULT_PORT }
  }
  const host = hostPort.slice(0, colonIdx)
  if (host.length === 0) {
    throw invalidConfig('Empty host before port in Redis URL')
  }
  const port = parseStrictPort(hostPort.slice(colonIdx + 1))
  return { host, port }
}

function parseBoolParam(raw: string, label: string): boolean {
  if (raw === 'true' || raw === '1') return true
  if (raw === 'false' || raw === '0') return false
  throw invalidConfig(`Invalid boolean for ${label}: "${raw}"`)
}

function redactRedisUrl(rawUrl: string): string {
  let out = rawUrl
  const schemeSepIdx = out.indexOf('://')
  if (schemeSepIdx !== -1) {
    const afterScheme = schemeSepIdx + 3
    let endAuthority = out.length
    for (let i = afterScheme; i < out.length; i += 1) {
      const ch = out.charCodeAt(i)
      if (ch === 0x2f || ch === 0x3f || ch === 0x23) {
        endAuthority = i
        break
      }
    }
    let atIdx = -1
    for (let i = endAuthority - 1; i >= afterScheme; i -= 1) {
      if (out.charCodeAt(i) === 0x40) {
        atIdx = i
        break
      }
    }
    if (atIdx !== -1) {
      out = out.slice(0, afterScheme) + '***' + out.slice(atIdx)
    }
  } else {
    let endAuthority = out.length
    for (let i = 0; i < out.length; i += 1) {
      const ch = out.charCodeAt(i)
      if (ch === 0x2f || ch === 0x3f || ch === 0x23) {
        endAuthority = i
        break
      }
    }
    let atIdx = -1
    for (let i = endAuthority - 1; i >= 0; i -= 1) {
      if (out.charCodeAt(i) === 0x40) {
        atIdx = i
        break
      }
    }
    if (atIdx !== -1) {
      out = '***' + out.slice(atIdx)
    }
  }

  // Also redact password=... in query string if present
  let qIdx = -1
  for (let i = 0; i < out.length; i += 1) {
    if (out.charCodeAt(i) === 0x3f) {
      qIdx = i
      break
    }
  }
  if (qIdx !== -1) {
    let hIdx = out.length
    for (let i = qIdx + 1; i < out.length; i += 1) {
      if (out.charCodeAt(i) === 0x23) {
        hIdx = i
        break
      }
    }
    const queryPart = out.slice(qIdx + 1, hIdx)
    const parts: string[] = []
    let segStart = 0
    while (segStart <= queryPart.length) {
      let ampIdx = queryPart.length
      for (let i = segStart; i < queryPart.length; i += 1) {
        if (queryPart.charCodeAt(i) === 0x26) {
          ampIdx = i
          break
        }
      }
      const seg = queryPart.slice(segStart, ampIdx)
      let eqIdx = -1
      for (let i = 0; i < seg.length; i += 1) {
        if (seg.charCodeAt(i) === 0x3d) {
          eqIdx = i
          break
        }
      }
      if (eqIdx !== -1 && seg.slice(0, eqIdx) === 'password') {
        parts.push('password=***')
      } else {
        parts.push(seg)
      }
      segStart = ampIdx + 1
    }
    out = out.slice(0, qIdx + 1) + parts.join('&') + out.slice(hIdx)
  }

  return out
}

export function parseRedisUrl(rawUrl: string): ParsedRedisUrl {
  const schemeSepIdx = rawUrl.indexOf('://')
  if (schemeSepIdx <= 0) {
    throw invalidConfig(
      `Invalid Redis URL (missing scheme): "${redactRedisUrl(rawUrl)}"`,
    )
  }
  const scheme = rawUrl.slice(0, schemeSepIdx).toLowerCase()
  if (scheme !== 'redis' && scheme !== 'rediss' && scheme !== 'redis+unix') {
    throw invalidConfig(`Unsupported Redis URL scheme: "${scheme}"`)
  }

  const rawRest = rawUrl.slice(schemeSepIdx + 3)
  let hashIdx = -1
  for (let i = 0; i < rawRest.length; i += 1) {
    if (rawRest.charCodeAt(i) === 0x23) {
      hashIdx = i
      break
    }
  }
  const rest = hashIdx === -1 ? rawRest : rawRest.slice(0, hashIdx)

  let queryIdx = -1
  for (let i = 0; i < rest.length; i += 1) {
    if (rest.charCodeAt(i) === 0x3f) {
      queryIdx = i
      break
    }
  }
  const beforeQuery = queryIdx === -1 ? rest : rest.slice(0, queryIdx)
  const queryStr = queryIdx === -1 ? '' : rest.slice(queryIdx + 1)

  const codec: UrlCodec = {
    enc: undefined,
    dec: undefined,
    scratch: undefined,
  }

  let endpoint: RedisEndpoint
  let username: string | undefined
  let password: string | undefined
  let db: number | undefined

  if (scheme === 'redis+unix') {
    let rawPath = beforeQuery
    if (beforeQuery.length > 0 && beforeQuery.charCodeAt(0) !== 0x2f) {
      let atIdx = -1
      let slashIdx = -1
      for (let i = 0; i < beforeQuery.length; i += 1) {
        const ch = beforeQuery.charCodeAt(i)
        if (ch === 0x2f && slashIdx === -1) {
          slashIdx = i
        }
        if (ch === 0x40 && slashIdx === -1) {
          atIdx = i
        }
      }
      if (atIdx !== -1) {
        const parsedUser = parseUserinfo(beforeQuery.slice(0, atIdx), codec)
        username = parsedUser.username
        password = parsedUser.password
        rawPath = beforeQuery.slice(atIdx + 1)
      }
    }
    const decodedPath = percentDecode(rawPath, 'unix socket path', codec)
    if (decodedPath.length === 0) {
      throw invalidConfig('Empty Unix socket path in redis+unix:// URL')
    }
    endpoint = { kind: 'unix', path: decodedPath }
  } else {
    let slashIdx = -1
    for (let i = 0; i < beforeQuery.length; i += 1) {
      if (beforeQuery.charCodeAt(i) === 0x2f) {
        slashIdx = i
        break
      }
    }
    const authority =
      slashIdx === -1 ? beforeQuery : beforeQuery.slice(0, slashIdx)
    const rawPath = slashIdx === -1 ? '' : beforeQuery.slice(slashIdx + 1)

    let atIdx = -1
    for (let i = authority.length - 1; i >= 0; i -= 1) {
      if (authority.charCodeAt(i) === 0x40) {
        atIdx = i
        break
      }
    }
    let hostPort: string
    if (atIdx !== -1) {
      const parsedUser = parseUserinfo(authority.slice(0, atIdx), codec)
      username = parsedUser.username
      password = parsedUser.password
      hostPort = authority.slice(atIdx + 1)
    } else {
      hostPort = authority
    }

    const { host, port } = parseHostPort(hostPort)
    if (rawPath.length > 0) {
      db = parseStrictNonNegativeInt(rawPath, 'database index')
    }
    if (scheme === 'rediss') {
      endpoint = { kind: 'tls', host, port, tls: {} }
    } else {
      endpoint = { kind: 'tcp', host, port }
    }
  }

  let clientName: string | undefined
  let protocol: 2 | 3 | undefined
  let family: 4 | 6 | undefined
  let connectTimeoutMs: number | undefined
  let commandTimeoutMs: number | undefined
  let readOnly: boolean | undefined

  if (queryStr.length > 0) {
    let segStart = 0
    while (segStart <= queryStr.length) {
      let ampIdx = queryStr.length
      for (let i = segStart; i < queryStr.length; i += 1) {
        if (queryStr.charCodeAt(i) === 0x26) {
          ampIdx = i
          break
        }
      }
      const segment = queryStr.slice(segStart, ampIdx)
      if (segment.length > 0) {
        let eqIdx = -1
        for (let i = 0; i < segment.length; i += 1) {
          if (segment.charCodeAt(i) === 0x3d) {
            eqIdx = i
            break
          }
        }
        const key = percentDecode(
          eqIdx === -1 ? segment : segment.slice(0, eqIdx),
          'query key',
          codec,
        )
        const val =
          eqIdx === -1
            ? ''
            : percentDecode(
                segment.slice(eqIdx + 1),
                `query param "${key}"`,
                codec,
              )

        switch (key) {
          case 'db':
            db = parseStrictNonNegativeInt(val, 'db')
            break
          case 'username':
            username = val.length > 0 ? val : undefined
            break
          case 'password':
            password = val
            break
          case 'clientName':
            clientName = val
            break
          case 'protocol':
            if (val === '2') {
              protocol = 2
            } else if (val === '3') {
              protocol = 3
            } else {
              throw invalidConfig(`Invalid protocol: "${val}" (expected 2 or 3)`)
            }
            break
          case 'family':
            if (val === '4') {
              family = 4
            } else if (val === '6') {
              family = 6
            } else {
              throw invalidConfig(`Invalid family: "${val}" (expected 4 or 6)`)
            }
            break
          case 'connectTimeoutMs':
            connectTimeoutMs = parseStrictNonNegativeInt(val, 'connectTimeoutMs')
            break
          case 'commandTimeoutMs':
            commandTimeoutMs = parseStrictNonNegativeInt(val, 'commandTimeoutMs')
            break
          case 'readOnly':
            readOnly = parseBoolParam(val, 'readOnly')
            break
          default:
            break
        }
      }
      segStart = ampIdx + 1
    }
  }

  return {
    endpoint,
    username,
    password,
    db,
    clientName,
    protocol,
    family,
    connectTimeoutMs,
    commandTimeoutMs,
    readOnly,
  }
}

function validateNonNegativeInt(value: number, label: string): number {
  if (!Number.isInteger(value) || value < 0) {
    throw invalidConfig(`Invalid ${label}: expected non-negative integer, got ${value}`)
  }
  return value
}

function validateMinInt(value: number, min: number, label: string): number {
  if (!Number.isInteger(value) || value < min) {
    throw invalidConfig(`Invalid ${label}: expected integer >= ${min}, got ${value}`)
  }
  return value
}

function validatePort(port: number): number {
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw invalidConfig(`Port out of range (1..65535): ${port}`)
  }
  return port
}

export function resolveRedisConfig(input?: RedisConfig): ResolvedRedisConfig {
  const cfg = input ?? {}
  const parsed = cfg.url !== undefined ? parseRedisUrl(cfg.url) : undefined

  let endpoint: RedisEndpoint
  if (cfg.path !== undefined) {
    if (cfg.path.length === 0) {
      throw invalidConfig('Unix socket path must not be empty')
    }
    endpoint = { kind: 'unix', path: cfg.path }
  } else if (
    cfg.host !== undefined ||
    cfg.port !== undefined ||
    cfg.tls !== undefined
  ) {
    const baseHost =
      parsed !== undefined && parsed.endpoint.kind !== 'unix'
        ? parsed.endpoint.host
        : DEFAULT_HOST
    const basePort =
      parsed !== undefined && parsed.endpoint.kind !== 'unix'
        ? parsed.endpoint.port
        : DEFAULT_PORT
    const host = cfg.host ?? baseHost
    if (host.length === 0) {
      throw invalidConfig('Host must not be empty')
    }
    const port = validatePort(cfg.port ?? basePort)
    if (cfg.tls === false) {
      endpoint = { kind: 'tcp', host, port }
    } else if (cfg.tls === true) {
      endpoint = { kind: 'tls', host, port, tls: {} }
    } else if (cfg.tls !== undefined) {
      endpoint = { kind: 'tls', host, port, tls: cfg.tls }
    } else if (parsed !== undefined && parsed.endpoint.kind === 'tls') {
      endpoint = { kind: 'tls', host, port, tls: parsed.endpoint.tls }
    } else {
      endpoint = { kind: 'tcp', host, port }
    }
  } else if (parsed !== undefined) {
    endpoint = parsed.endpoint
  } else {
    endpoint = { kind: 'tcp', host: DEFAULT_HOST, port: DEFAULT_PORT }
  }

  const username = cfg.username ?? parsed?.username
  const password = cfg.password ?? parsed?.password
  const db = validateNonNegativeInt(cfg.db ?? parsed?.db ?? 0, 'db')
  const clientName = cfg.clientName ?? parsed?.clientName
  const protocol = cfg.protocol ?? parsed?.protocol ?? 3
  if (protocol !== 2 && protocol !== 3) {
    throw invalidConfig(`Invalid protocol: ${String(protocol)} (expected 2 or 3)`)
  }
  const allowResp2Fallback = cfg.allowResp2Fallback ?? true
  const connectTimeoutMs = validateNonNegativeInt(
    cfg.connectTimeoutMs ??
      parsed?.connectTimeoutMs ??
      DEFAULT_CONNECT_TIMEOUT_MS,
    'connectTimeoutMs',
  )
  const commandTimeoutMs = validateNonNegativeInt(
    cfg.commandTimeoutMs ??
      parsed?.commandTimeoutMs ??
      DEFAULT_COMMAND_TIMEOUT_MS,
    'commandTimeoutMs',
  )
  const noDelay = cfg.noDelay ?? true
  const keepAlive = cfg.keepAlive ?? true
  const keepAliveInitialDelayMs = validateNonNegativeInt(
    cfg.keepAliveInitialDelayMs ?? DEFAULT_KEEP_ALIVE_INITIAL_DELAY_MS,
    'keepAliveInitialDelayMs',
  )
  const family = cfg.family ?? parsed?.family
  if (family !== undefined && family !== 4 && family !== 6) {
    throw invalidConfig(`Invalid family: ${String(family)} (expected 4 or 6)`)
  }
  const offlineQueue = cfg.offlineQueue ?? true
  const maxOfflineQueue = validateNonNegativeInt(
    cfg.maxOfflineQueue ?? DEFAULT_MAX_OFFLINE_QUEUE,
    'maxOfflineQueue',
  )
  const autoPipelining = cfg.autoPipelining ?? true
  const reconnect = cfg.reconnect ?? true
  const maxReconnectAttempts = validateNonNegativeInt(
    cfg.maxReconnectAttempts ?? DEFAULT_MAX_RECONNECT_ATTEMPTS,
    'maxReconnectAttempts',
  )
  const reconnectBaseDelayMs = validateNonNegativeInt(
    cfg.reconnectBaseDelayMs ?? DEFAULT_RECONNECT_BASE_DELAY_MS,
    'reconnectBaseDelayMs',
  )
  const reconnectMaxDelayMs = validateNonNegativeInt(
    cfg.reconnectMaxDelayMs ?? DEFAULT_RECONNECT_MAX_DELAY_MS,
    'reconnectMaxDelayMs',
  )
  const readOnly = cfg.readOnly ?? parsed?.readOnly ?? false
  const lazyConnect = cfg.lazyConnect ?? false
  const drainTimeoutMs = validateNonNegativeInt(
    cfg.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS,
    'drainTimeoutMs',
  )
  const maxNestingDepth = validateMinInt(
    cfg.maxNestingDepth ?? DEFAULT_MAX_NESTING_DEPTH,
    1,
    'maxNestingDepth',
  )
  const maxBulkBytes = validateNonNegativeInt(
    cfg.maxBulkBytes ?? DEFAULT_MAX_BULK_BYTES,
    'maxBulkBytes',
  )
  const maxCollectionLen = validateNonNegativeInt(
    cfg.maxCollectionLen ?? DEFAULT_MAX_COLLECTION_LEN,
    'maxCollectionLen',
  )

  return {
    endpoint,
    username,
    password,
    db,
    clientName,
    protocol,
    allowResp2Fallback,
    connectTimeoutMs,
    commandTimeoutMs,
    noDelay,
    keepAlive,
    keepAliveInitialDelayMs,
    family,
    offlineQueue,
    maxOfflineQueue,
    autoPipelining,
    reconnect,
    maxReconnectAttempts,
    reconnectBaseDelayMs,
    reconnectMaxDelayMs,
    readOnly,
    lazyConnect,
    drainTimeoutMs,
    maxNestingDepth,
    maxBulkBytes,
    maxCollectionLen,
  }
}

export function formatEndpoint(ep: RedisEndpoint): string {
  switch (ep.kind) {
    case 'unix':
      return `unix://${ep.path}`
    case 'tcp': {
      const host = ep.host.includes(':') ? `[${ep.host}]` : ep.host
      return `tcp://${host}:${ep.port}`
    }
    case 'tls': {
      const host = ep.host.includes(':') ? `[${ep.host}]` : ep.host
      return `tls://${host}:${ep.port}`
    }
    default:
      return assertNever(ep)
  }
}
