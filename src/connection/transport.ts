import { isIP, connect as netConnect, type Socket } from '#net'
import {
  connect as tlsConnect,
  type PeerCertificate,
  type TLSSocket,
} from '#tls'
import {
  formatEndpoint,
  type RedisTlsOptions,
  type ResolvedRedisConfig,
} from '../config.ts'
import {
  ERR_CONNECT_FAILED,
  ERR_CONNECT_TIMEOUT,
  ERR_HANDSHAKE_FAILED,
  RedisConnectionError,
  RedisTimeoutError,
  assertNever,
} from '../errors.ts'
import type { Utf8Decoder } from '../resp/index.ts'

export interface ConnectedSocket {
  readonly socket: Socket
  readonly tls: TLSSocket | undefined
  readonly endpointLabel: string
}

export type TransportConnector = (
  config: ResolvedRedisConfig,
  signal?: AbortSignal,
) => Promise<ConnectedSocket>

interface DecoderCache {
  dec: Utf8Decoder | undefined
}

function decodeUtf8(bytes: Uint8Array, cache: DecoderCache): string {
  if (cache.dec === undefined) {
    cache.dec = new TextDecoder('utf-8')
  }
  return cache.dec.decode(bytes)
}

function normalizePem(
  value: string | Uint8Array | undefined,
  cache: DecoderCache,
): string | undefined {
  if (value === undefined) {
    return undefined
  }
  if (typeof value === 'string') {
    return value
  }
  return decodeUtf8(value, cache)
}

function normalizeCa(
  ca: RedisTlsOptions['ca'],
  cache: DecoderCache,
): string | undefined {
  if (ca === undefined) {
    return undefined
  }
  if (typeof ca === 'string') {
    return ca
  }
  if (ca instanceof Uint8Array) {
    return decodeUtf8(ca, cache)
  }
  const parts: string[] = []
  for (let i = 0; i < ca.length; i += 1) {
    const item = ca[i]
    if (item === undefined) {
      continue
    }
    parts.push(typeof item === 'string' ? item : decodeUtf8(item, cache))
  }
  return parts.join('\n')
}

function ignoreError(): void {
  // Swallow errors on already-doomed sockets during teardown.
}

function destroyQuietly(socket: Socket): void {
  socket.on('error', ignoreError)
  socket.destroy()
}

export function connectTransport(
  config: ResolvedRedisConfig,
  signal?: AbortSignal,
  textDec?: Utf8Decoder,
): Promise<ConnectedSocket> {
  const endpointLabel = formatEndpoint(config.endpoint)

  if (signal?.aborted) {
    return Promise.reject(
      new RedisConnectionError(
        ERR_CONNECT_FAILED,
        `Connect aborted (${endpointLabel})`,
        endpointLabel,
      ),
    )
  }

  return new Promise<ConnectedSocket>((resolve, reject) => {
    const ep = config.endpoint
    let socket: Socket
    let tlsSocket: TLSSocket | undefined
    let failCode: number

    switch (ep.kind) {
      case 'tcp': {
        socket =
          config.family !== undefined
            ? netConnect({
                host: ep.host,
                port: ep.port,
                noDelay: config.noDelay,
                keepAlive: config.keepAlive,
                keepAliveInitialDelay: config.keepAliveInitialDelayMs,
                family: config.family,
              })
            : netConnect({
                host: ep.host,
                port: ep.port,
                noDelay: config.noDelay,
                keepAlive: config.keepAlive,
                keepAliveInitialDelay: config.keepAliveInitialDelayMs,
              })
        tlsSocket = undefined
        failCode = ERR_CONNECT_FAILED
        break
      }
      case 'unix': {
        socket = netConnect({ path: ep.path })
        tlsSocket = undefined
        failCode = ERR_CONNECT_FAILED
        break
      }
      case 'tls': {
        const tlsOpts = ep.tls
        if (tlsOpts.passphrase !== undefined) {
          reject(
            new RedisConnectionError(
              ERR_HANDSHAKE_FAILED,
              'Encrypted TLS private key passphrase is not supported',
              endpointLabel,
            ),
          )
          return
        }

        const connectOpts: {
          host: string
          port: number
          noDelay: boolean
          keepAlive: boolean
          keepAliveInitialDelay: number
          family?: 4 | 6
          ca?: string
          cert?: string
          key?: string
          servername?: string
          rejectUnauthorized?: boolean
          ALPNProtocols?: string[]
          checkServerIdentity?: (
            hostname: string,
            cert: PeerCertificate,
          ) => Error | undefined
        } = {
          host: ep.host,
          port: ep.port,
          noDelay: config.noDelay,
          keepAlive: config.keepAlive,
          keepAliveInitialDelay: config.keepAliveInitialDelayMs,
        }

        if (config.family !== undefined) {
          connectOpts.family = config.family
        }
        const pemDec: DecoderCache = { dec: textDec }
        const normalizedCa = normalizeCa(tlsOpts.ca, pemDec)
        if (normalizedCa !== undefined) {
          connectOpts.ca = normalizedCa
        }
        const normalizedCert = normalizePem(tlsOpts.cert, pemDec)
        if (normalizedCert !== undefined) {
          connectOpts.cert = normalizedCert
        }
        const normalizedKey = normalizePem(tlsOpts.key, pemDec)
        if (normalizedKey !== undefined) {
          connectOpts.key = normalizedKey
        }
        if (tlsOpts.rejectUnauthorized !== undefined) {
          connectOpts.rejectUnauthorized = tlsOpts.rejectUnauthorized
        }
        if (
          tlsOpts.servername !== undefined &&
          tlsOpts.servername.length > 0
        ) {
          connectOpts.servername = tlsOpts.servername
        } else if (isIP(ep.host) === 0) {
          connectOpts.servername = ep.host
        }
        if (tlsOpts.alpnProtocols !== undefined) {
          connectOpts.ALPNProtocols = [...tlsOpts.alpnProtocols]
        }
        const userCheck = tlsOpts.checkServerIdentity
        if (userCheck !== undefined) {
          connectOpts.checkServerIdentity = (
            hostname: string,
            cert: PeerCertificate,
          ): Error | undefined => userCheck(hostname, cert)
        }

        try {
          const created = tlsConnect(connectOpts)
          socket = created
          tlsSocket = created
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err)
          reject(
            new RedisConnectionError(
              ERR_HANDSHAKE_FAILED,
              `TLS connect failed (${endpointLabel}): ${message}`,
              endpointLabel,
              err instanceof Error ? { cause: err } : undefined,
            ),
          )
          return
        }
        failCode = ERR_HANDSHAKE_FAILED
        break
      }
      default:
        assertNever(ep)
    }

    let settled = false
    let timer: ReturnType<typeof setTimeout> | undefined

    const cleanup = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer)
        timer = undefined
      }
      if (tlsSocket !== undefined) {
        tlsSocket.removeListener('secureConnect', onReady)
      } else {
        socket.removeListener('connect', onReady)
      }
      socket.removeListener('error', onError)
      socket.removeListener('close', onClose)
      if (signal !== undefined) {
        signal.removeEventListener('abort', onAbort)
      }
    }

    const onReady = (): void => {
      if (settled) {
        return
      }
      settled = true
      cleanup()
      resolve({
        socket,
        tls: tlsSocket,
        endpointLabel,
      })
    }

    const onError = (err: Error): void => {
      if (settled) {
        return
      }
      settled = true
      cleanup()
      destroyQuietly(socket)
      reject(
        new RedisConnectionError(
          failCode,
          `Connect failed (${endpointLabel}): ${err.message}`,
          endpointLabel,
          { cause: err },
        ),
      )
    }

    const onClose = (): void => {
      if (settled) {
        return
      }
      settled = true
      cleanup()
      reject(
        new RedisConnectionError(
          failCode,
          `Socket closed before connect completed (${endpointLabel})`,
          endpointLabel,
        ),
      )
    }

    const onAbort = (): void => {
      if (settled) {
        return
      }
      settled = true
      cleanup()
      destroyQuietly(socket)
      reject(
        new RedisConnectionError(
          ERR_CONNECT_FAILED,
          `Connect aborted (${endpointLabel})`,
          endpointLabel,
        ),
      )
    }

    if (tlsSocket !== undefined) {
      tlsSocket.on('secureConnect', onReady)
    } else {
      socket.on('connect', onReady)
    }
    socket.on('error', onError)
    socket.on('close', onClose)

    if (signal !== undefined) {
      signal.addEventListener('abort', onAbort, { once: true })
    }

    if (config.connectTimeoutMs > 0) {
      timer = setTimeout(() => {
        if (settled) {
          return
        }
        settled = true
        cleanup()
        destroyQuietly(socket)
        reject(
          new RedisTimeoutError(
            ERR_CONNECT_TIMEOUT,
            `Connect timed out after ${config.connectTimeoutMs}ms (${endpointLabel})`,
            config.connectTimeoutMs,
          ),
        )
      }, config.connectTimeoutMs)
    }
  })
}
