import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { describe, it } from 'node:test'

import { RedisClient } from '../../src/client/index.ts'
import {
  ERR_CONNECT_TIMEOUT,
  ERR_HANDSHAKE_FAILED,
  RedisConnectionError,
  RedisTimeoutError,
} from '../../src/errors.ts'

const TLS_HOST = process.env['REDIS_TLS_HOST']
const PLAIN_PORT_RAW = process.env['REDIS_PLAIN_PORT']
const MTLS_PORT_RAW = process.env['REDIS_MTLS_PORT']
const WRONGHOST_PORT_RAW = process.env['REDIS_WRONGHOST_PORT']
const UNTRUSTED_PORT_RAW = process.env['REDIS_UNTRUSTED_PORT']
const EXPIRED_PORT_RAW = process.env['REDIS_EXPIRED_PORT']
const CA_FILE = process.env['REDIS_CA_FILE']
const CLIENT_CERT_FILE = process.env['REDIS_CLIENT_CERT_FILE']
const CLIENT_KEY_FILE = process.env['REDIS_CLIENT_KEY_FILE']

const SKIP_REASON =
  TLS_HOST === undefined ||
  MTLS_PORT_RAW === undefined ||
  CA_FILE === undefined ||
  CLIENT_CERT_FILE === undefined ||
  CLIENT_KEY_FILE === undefined
    ? 'REDIS_TLS_* env vars not set (run via test/docker/run-conformance.sh)'
    : false

function parsePort(raw: string | undefined, fallback: number): number {
  if (raw === undefined) {
    return fallback
  }
  const n = Number(raw)
  return Number.isInteger(n) && n > 0 ? n : fallback
}

const HOST = TLS_HOST ?? 'localhost'
const PLAIN_PORT = parsePort(PLAIN_PORT_RAW, 16381)
const MTLS_PORT = parsePort(MTLS_PORT_RAW, 16382)
const WRONGHOST_PORT = parsePort(WRONGHOST_PORT_RAW, 16383)
const UNTRUSTED_PORT = parsePort(UNTRUSTED_PORT_RAW, 16384)
const EXPIRED_PORT = parsePort(EXPIRED_PORT_RAW, 16385)

async function assertHandshakeFailure(client: RedisClient): Promise<void> {
  try {
    await assert.rejects(
      () => client.connect(),
      (err: unknown) => {
        assert.equal(err instanceof RedisConnectionError, true)
        if (err instanceof RedisConnectionError) {
          assert.equal(err.code, ERR_HANDSHAKE_FAILED)
        }
        return true
      },
    )
  } finally {
    await client.close()
  }
}

describe('Live Docker Negative TLS/mTLS Conformance Matrix', { skip: SKIP_REASON }, () => {
  it('connects and PINGs with valid CA + valid mTLS client cert', async () => {
    const ca = readFileSync(CA_FILE ?? '')
    const cert = readFileSync(CLIENT_CERT_FILE ?? '')
    const key = readFileSync(CLIENT_KEY_FILE ?? '')

    const client = new RedisClient({
      host: HOST,
      port: MTLS_PORT,
      tls: { ca, cert, key, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    try {
      await client.connect()
      assert.equal(await client.ping(), 'PONG')
    } finally {
      await client.close()
    }
  })

  it('rejects missing client cert against mTLS-required server with 1003', async () => {
    const ca = readFileSync(CA_FILE ?? '')
    const client = new RedisClient({
      host: HOST,
      port: MTLS_PORT,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    await assertHandshakeFailure(client)
  })

  it('rejects wrong-host cert with default verify-full (1003) and accepts with verify-ca checkServerIdentity', async () => {
    const ca = readFileSync(CA_FILE ?? '')

    // Default verify-full fails
    const strictClient = new RedisClient({
      host: HOST,
      port: WRONGHOST_PORT,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    await assertHandshakeFailure(strictClient)

    // Custom checkServerIdentity (verify-ca) succeeds
    const verifyCaClient = new RedisClient({
      host: HOST,
      port: WRONGHOST_PORT,
      tls: {
        ca,
        rejectUnauthorized: true,
        checkServerIdentity: () => undefined,
      },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    try {
      await verifyCaClient.connect()
      assert.equal(await verifyCaClient.ping(), 'PONG')
    } finally {
      await verifyCaClient.close()
    }
  })

  it('rejects untrusted CA with rejectUnauthorized: true (1003) and connects with rejectUnauthorized: false', async () => {
    const ca = readFileSync(CA_FILE ?? '')

    const strictClient = new RedisClient({
      host: HOST,
      port: UNTRUSTED_PORT,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    await assertHandshakeFailure(strictClient)

    const insecureClient = new RedisClient({
      host: HOST,
      port: UNTRUSTED_PORT,
      tls: { rejectUnauthorized: false },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    try {
      await insecureClient.connect()
      assert.equal(await insecureClient.ping(), 'PONG')
    } finally {
      await insecureClient.close()
    }
  })

  it('rejects expired server cert with rejectUnauthorized: true (1003)', async () => {
    const ca = readFileSync(CA_FILE ?? '')
    const client = new RedisClient({
      host: HOST,
      port: EXPIRED_PORT,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 5_000,
      reconnect: false,
    })
    await assertHandshakeFailure(client)
  })

  it('rejects TLS client against plaintext-only server with 1003 or connect timeout (3001)', async () => {
    const ca = readFileSync(CA_FILE ?? '')
    const client = new RedisClient({
      host: HOST,
      port: PLAIN_PORT,
      tls: { ca, rejectUnauthorized: true },
      connectTimeoutMs: 1_000,
      reconnect: false,
    })
    try {
      await assert.rejects(
        () => client.connect(),
        (err: unknown) => {
          if (err instanceof RedisConnectionError) {
            return err.code === ERR_HANDSHAKE_FAILED
          }
          return (
            err instanceof RedisTimeoutError &&
            err.code === ERR_CONNECT_TIMEOUT
          )
        },
      )
    } finally {
      await client.close()
    }
  })
})
