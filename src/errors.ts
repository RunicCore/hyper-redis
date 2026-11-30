// Connection error codes (1000-1099)
export const ERR_CONNECT_FAILED = 1001
export const ERR_CONNECTION_CLOSED = 1002
export const ERR_HANDSHAKE_FAILED = 1003
export const ERR_OFFLINE_QUEUE_FULL = 1004
export const ERR_CLIENT_CLOSED = 1005
export const ERR_RECONNECT_LIMIT = 1006
export const ERR_INVALID_CONFIG = 1007
export const ERR_BLOCKING_ON_MULTIPLEXED = 1008

// Protocol error codes (2000-2099)
export const ERR_INVALID_PREFIX = 2001
export const ERR_INVALID_PROTOCOL = 2002
export const ERR_LIMIT_EXCEEDED = 2003
export const ERR_INT_OVERFLOW = 2004
export const ERR_UNEXPECTED_REPLY = 2005

// Timeout error codes (3000-3099)
export const ERR_CONNECT_TIMEOUT = 3001
export const ERR_COMMAND_TIMEOUT = 3002
export const ERR_POOL_ACQUIRE_TIMEOUT = 3003

// Reply error codes (4000-4099)
export const ERR_SERVER_GENERIC = 4000
export const ERR_WRONGTYPE = 4001
export const ERR_NOSCRIPT = 4002
export const ERR_AUTH = 4003
export const ERR_READONLY = 4004
export const ERR_BUSY_OR_LOADING = 4005
export const ERR_CROSSSLOT = 4006
export const ERR_STREAM_GROUP = 4007
export const ERR_EXECABORT = 4008

// Cluster / Sentinel error codes (5000-5099)
export const ERR_NO_HEALTHY_NODE = 5001
export const ERR_MAX_REDIRECTIONS = 5002
export const ERR_CLUSTER_DOWN = 5003
export const ERR_CROSSSLOT_LOCAL = 5004
export const ERR_SENTINEL_NO_MASTER = 5005

// Schema error codes (6000-6099)
export const ERR_SCHEMA_ENCODE = 6001
export const ERR_SCHEMA_JSON = 6002
export const ERR_SCHEMA_DECODE = 6003

export class RedisError extends Error {
  readonly code: number

  constructor(code: number, message: string, options?: ErrorOptions) {
    super(
      message,
      { cause: options !== undefined ? options.cause : undefined },
    )
    this.name = 'RedisError'
    this.code = code
  }
}

export class RedisConnectionError extends RedisError {
  readonly endpoint: string | undefined

  constructor(
    code: number,
    message: string,
    endpoint?: string,
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'RedisConnectionError'
    this.endpoint = endpoint
  }
}

export class RedisProtocolError extends RedisError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'RedisProtocolError'
  }
}

export class RedisTimeoutError extends RedisError {
  readonly command: string | undefined
  readonly timeoutMs: number

  constructor(
    code: number,
    message: string,
    timeoutMs: number,
    command?: string,
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'RedisTimeoutError'
    this.command = command
    this.timeoutMs = timeoutMs
  }
}

export class RedisReplyError extends RedisError {
  readonly prefix: string
  readonly command: string

  constructor(
    code: number,
    prefix: string,
    message: string,
    command: string,
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'RedisReplyError'
    this.prefix = prefix
    this.command = command
  }
}

export class RedisClusterError extends RedisError {
  readonly slot: number | undefined
  readonly attempts: number | undefined

  constructor(
    code: number,
    message: string,
    slot?: number,
    attempts?: number,
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'RedisClusterError'
    this.slot = slot
    this.attempts = attempts
  }
}

export class RedisSchemaError extends RedisError {
  readonly issues: readonly unknown[]

  constructor(
    code: number,
    message: string,
    issues: readonly unknown[],
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'RedisSchemaError'
    this.issues = issues
  }
}

export function assertNever(x: never): never {
  throw new RedisProtocolError(
    ERR_INVALID_PROTOCOL,
    `Unexpected variant: ${String(x)}`,
  )
}

export function splitRespError(text: string): {
  readonly prefix: string
  readonly message: string
} {
  const len = text.length
  let splitIdx = -1
  for (let i = 0; i < len; i += 1) {
    const ch = text.charCodeAt(i)
    if (ch === 0x20 || ch === 0x09) {
      splitIdx = i
      break
    }
  }
  if (splitIdx === -1) {
    return {
      prefix: len > 0 ? text : 'ERR',
      message: text,
    }
  }
  const prefix = splitIdx > 0 ? text.slice(0, splitIdx) : 'ERR'
  const message = text.slice(splitIdx + 1)
  return { prefix, message }
}

export function classifyReplyErrorCode(prefix: string): number {
  switch (prefix) {
    case 'WRONGTYPE':
      return ERR_WRONGTYPE
    case 'NOSCRIPT':
      return ERR_NOSCRIPT
    case 'NOAUTH':
    case 'WRONGPASS':
    case 'NOPERM':
      return ERR_AUTH
    case 'READONLY':
      return ERR_READONLY
    case 'BUSY':
    case 'LOADING':
      return ERR_BUSY_OR_LOADING
    case 'CROSSSLOT':
      return ERR_CROSSSLOT
    case 'BUSYGROUP':
    case 'NOGROUP':
      return ERR_STREAM_GROUP
    case 'EXECABORT':
      return ERR_EXECABORT
    default:
      return ERR_SERVER_GENERIC
  }
}

export function makeReplyError(
  prefix: string,
  message: string,
  command: string,
): RedisReplyError {
  return new RedisReplyError(
    classifyReplyErrorCode(prefix),
    prefix,
    message,
    command,
  )
}
