import { fetch } from '@hyperts/sys/fetch'
import { env, exit } from '@hyperts/sys/process'
import { build, freeze, realmLocal, serve } from '@hyperts/threads'

import { RedisClient } from '../../src/index.ts'
import {
  RedisRealmHandle,
  realmConfigToRedisConfig,
  type RealmRedisConfig,
} from '../../src/realms.ts'

function assertEq<T>(actual: T, expected: T, message: string): void {
  if (actual !== expected) {
    throw new Error(
      `Assertion failed (${message}): expected ${String(expected)}, got ${String(actual)}`,
    )
  }
}

const cfg = freeze(
  build((): RealmRedisConfig => {
    const host = env['REDIS_HOST'] ?? '127.0.0.1'
    const rawPort = env['REDIS_PORT']
    const parsedPort = rawPort !== undefined ? Number(rawPort) : 16379
    const port =
      Number.isInteger(parsedPort) && parsedPort > 0 ? parsedPort : 16379
    const rawPassword = env['REDIS_PASSWORD']
    const password = rawPassword !== undefined ? `${rawPassword}` : ''
    if (password.length > 0) {
      return {
        host,
        port,
        password,
        protocol: 3,
        reconnect: false,
      }
    }
    return {
      host,
      port,
      protocol: 3,
      reconnect: false,
    }
  }),
)

const redis = realmLocal(() => new RedisRealmHandle(cfg))

async function main(): Promise<void> {
  const counterKey = 'hyper-redis:realm-hits'

  // Reset counter before starting the 4-realm server
  const setupClient = new RedisClient(realmConfigToRedisConfig(cfg))
  try {
    await setupClient.connect()
    await setupClient.del([counterKey])
  } finally {
    await setupClient.close()
  }

  const server = await serve({ port: 0, realms: 4 }, async () => {
    const n = await redis.get().client().incr(counterKey)
    return new Response(String(n))
  })

  try {
    const url = `http://127.0.0.1:${server.port}/`
    const requests: Promise<number>[] = []
    for (let i = 0; i < 12; i += 1) {
      requests.push(
        (async (): Promise<number> => {
          const res = await fetch(url)
          assertEq(res.status, 200, `HTTP status[${i}]`)
          const text = await res.text()
          const n = Number(text)
          if (!Number.isInteger(n)) {
            throw new Error(`Expected integer counter response, got "${text}"`)
          }
          return n
        })(),
      )
    }

    const values = await Promise.all(requests)
    values.sort((a, b) => a - b)
    assertEq(values.length, 12, 'response count')
    for (let i = 0; i < 12; i += 1) {
      assertEq(values[i], i + 1, `monotonic counter[${i}]`)
    }
  } finally {
    await server.close()
  }

  const cleanupClient = new RedisClient(realmConfigToRedisConfig(cfg))
  try {
    await cleanupClient.connect()
    await cleanupClient.del([counterKey])
  } finally {
    await cleanupClient.close()
  }

  console.log('hyper-redis native realms (4 realms): ALL PASS')
  exit(0)
}

main().catch((err: unknown) => {
  console.error(err)
  exit(1)
})
