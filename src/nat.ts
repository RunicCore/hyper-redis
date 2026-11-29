export interface HostPort {
  readonly host: string
  readonly port: number
}

export type NatMap =
  | Readonly<Record<string, HostPort>>
  | ReadonlyMap<string, HostPort>
  | ((host: string, port: number) => HostPort | undefined)

function isReadonlyMap(
  value: Readonly<Record<string, HostPort>> | ReadonlyMap<string, HostPort>,
): value is ReadonlyMap<string, HostPort> {
  return (
    value instanceof Map ||
    ('get' in value && typeof value.get === 'function')
  )
}

export function formatHostPortKey(host: string, port: number): string {
  if (host.includes(':')) {
    if (
      host.length >= 2 &&
      host.charCodeAt(0) === 0x5b &&
      host.charCodeAt(host.length - 1) === 0x5d
    ) {
      return `${host}:${port}`
    }
    return `[${host}]:${port}`
  }
  return `${host}:${port}`
}

export function applyNatMap(
  host: string,
  port: number,
  natMap: NatMap | undefined,
): HostPort {
  if (natMap === undefined) {
    return { host, port }
  }
  if (typeof natMap === 'function') {
    return natMap(host, port) ?? { host, port }
  }

  const formattedKey = formatHostPortKey(host, port)
  const rawKey = `${host}:${port}`

  if (isReadonlyMap(natMap)) {
    const byFormatted = natMap.get(formattedKey)
    if (byFormatted !== undefined) {
      return byFormatted
    }
    if (rawKey !== formattedKey) {
      const byRaw = natMap.get(rawKey)
      if (byRaw !== undefined) {
        return byRaw
      }
    }
    return { host, port }
  }

  const byFormatted = natMap[formattedKey]
  if (byFormatted !== undefined) {
    return byFormatted
  }
  if (rawKey !== formattedKey) {
    const byRaw = natMap[rawKey]
    if (byRaw !== undefined) {
      return byRaw
    }
  }
  return { host, port }
}

function parsePortDigits(raw: string): number | undefined {
  const len = raw.length
  if (len === 0 || len > 5) {
    return undefined
  }
  let value = 0
  for (let i = 0; i < len; i += 1) {
    const ch = raw.charCodeAt(i)
    if (ch < 0x30 || ch > 0x39) {
      return undefined
    }
    value = value * 10 + (ch - 0x30)
  }
  if (value < 1 || value > 65535) {
    return undefined
  }
  return value
}

export function parseHostPort(
  endpoint: string,
  fallbackHost: string,
): HostPort | undefined {
  const lastColon = endpoint.lastIndexOf(':')
  if (lastColon === -1) {
    return undefined
  }

  const rawHost = endpoint.slice(0, lastColon)
  const rawPort = endpoint.slice(lastColon + 1)
  const port = parsePortDigits(rawPort)
  if (port === undefined) {
    return undefined
  }

  if (rawHost.length === 0) {
    if (fallbackHost.length === 0) {
      return undefined
    }
    return { host: fallbackHost, port }
  }

  if (rawHost.charCodeAt(0) === 0x5b) {
    if (rawHost.charCodeAt(rawHost.length - 1) !== 0x5d) {
      return undefined
    }
    const inner = rawHost.slice(1, rawHost.length - 1)
    if (inner.length === 0) {
      return undefined
    }
    return { host: inner, port }
  }

  for (let i = 0; i < rawHost.length; i += 1) {
    const ch = rawHost.charCodeAt(i)
    if (ch === 0x5b || ch === 0x5d) {
      return undefined
    }
  }

  return { host: rawHost, port }
}
