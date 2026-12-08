# hyper-redis

A full-featured, strict TypeScript Redis and Valkey client for **Node.js 24+** and **HyperTS native binaries**, with **zero runtime npm dependencies**.

`hyper-redis` implements RESP2 and RESP3 directly over TCP, TLS/mTLS, and Unix domain sockets with a streaming zero-copy codec, automatic microtask pipelining, typed commands across every core Redis data structure, dedicated Pub/Sub and RESP3 client-side tracking, blocking connection pools, Redis Sentinel high availability, and Redis Cluster horizontal scaling.

## Highlights

- **Streaming SIMD-accelerated RESP2 / RESP3 codec:** Supports all 16 RESP2 and RESP3 wire types using `#simd` (`U8x16.findByte` via `@hyperts/simd` on HyperTS native, zero-dependency scalar fallback on Node 24), pooled/zero-copy bulk decoding (`returnBuffers: false`), reusable `TextEncoder.encodeInto` scratch buffers, bounded memory limits, and strict framing-vs-decode error separation.
- **TCP, TLS/mTLS & Unix sockets:** Full `redis://`, `rediss://`, and `redis+unix://` URL parsing (including IPv6 brackets and percent-decoded credentials), mTLS client certificates, custom CA/SNI/verification hooks, and automatic `HELLO 3` negotiation with RESP2 fallback.
- **Full typed command surface:** Strings, Bitmaps, Keys & Server, Hashes (`Map`), Lists, Sets (`Set`), Sorted Sets, Streams, Geo, HyperLogLog, Lua Scripts & Redis Functions, plus `raw()` / `rawWithAttrs()` escape hatches. Separate text and binary (`*Bytes`) methods avoid ambiguous mode flags.
- **Microtask auto-pipelining & explicit batches:** Concurrent commands on `RedisClient` coalesce into corked socket writes automatically. Explicit `pipeline()` and atomic `multi()` return discriminated `PipelineResult` / `MultiResult` values.
- **Typed Lua scripting (`defineScript`):** Pre-computes SHA-1 digests, attempts `EVALSHA` / `EVALSHA_RO`, and transparently falls back to `EVAL` / `EVAL_RO` on `NOSCRIPT`.
- **Dedicated Pub/Sub & RESP3 tracking:** `RedisSubscriber` supports `SUBSCRIBE`, `PSUBSCRIBE`, and sharded `SSUBSCRIBE` with callback (`onMessage`) and bounded async iterator (`messages()`) APIs plus automatic resubscription on reconnect. `RedisClient.enableTracking()` supports RESP3 client-side cache invalidation.
- **Dedicated blocking client & connection pool:** `DedicatedRedisClient` and `RedisPool` isolate blocking commands (`bLPop`, `bRPop`, `bLMove`, `bMPop`, `bZPopMin`, `bZPopMax`, `xReadBlock`, `xReadGroupBlock`) and `watch()` transactions so they never head-of-line-block multiplexed traffic.
- **High availability & clustering:** `RedisSentinelClient` provides `ROLE`-verified master discovery, live `-READONLY` failover recovery, `+switch-master` event watching, replica read preferences, and NAT mapping. `RedisCluster` provides UTF-8 CRC16 slot routing, `CLUSTER SHARDS` / `SLOTS` discovery, atomic `ASKING` redirection, node-grouped `cluster.pipeline()`, single-slot `cluster.multi()`, `scaleReads`, and sharded Pub/Sub.
- **Pay-only-for-what-you-reach subpaths:** Optional integrations for multi-realm concurrency (`hyper-redis/realms`), dependency injection (`hyper-redis/di`), and validated schema storage (`hyper-redis/schema`) are isolated behind optional peer dependencies.

## Runtime Compatibility Matrix (Node.js vs HyperTS)

| Entrypoint / Feature | Plain Node.js 24+ (no `@hyperts/*`) | HyperTS Native | Notes |
| --- | --- | --- | --- |
| `hyper-redis` (core client, commands, pipeline, multi/watch, scripts, Pub/Sub, tracking, pool, Sentinel, Cluster) | **Yes** | **Yes** | Zero runtime dependencies; `npm run build` produces standalone `dist/` ESM + `.d.ts` without any `@hyperts/*` package. |
| `hyper-redis/realms` (`RedisRealmHandle`, `RedisSentinelRealmHandle`, `RedisClusterRealmHandle`) | **HyperTS only** | **Yes** | Requires `@hyperts/threads` for multi-realm worker threads. Plain Node.js apps use `RedisClient` / `RedisPool` directly. |
| `hyper-redis/di` (`RedisModule`, `REDIS_CLIENT`, `REDIS_POOL`) | Requires `@hyperts/di` | **Yes** | Optional peer dependency `@hyperts/di`; zero decorators and zero build-time `bind<T>` rewrites required. |
| `hyper-redis/schema` (`typedStore`, `TypedRedisStore`) | Requires `@hyperts/schema` + explicit `PlanOf<T>` | **Yes** (auto `plan`) | Omitting the trailing `plan` parameter relies on the HyperTS compiler; plain Node.js callers pass an explicit `PlanOf<T>`. |
| Standalone native binary | **HyperTS only** | **Yes** | Compiled with `@hyperts/compiler` + `@hyperts/sys`. |

## Installation & Standalone Build

```bash
npm install hyper-redis
```

Plain Node.js applications do not need any `@hyperts/*` packages. Optional integrations can be installed only when used:

```bash
# Optional peer packages (install only what you import)
npm install @hyperts/di
npm install @hyperts/schema
npm install @hyperts/threads
```

Building and packing `hyper-redis` for Node.js works standalone with zero `@hyperts/*` packages installed:

```bash
npm run build:core  # emits core dist/ ESM JS + .d.ts with zero @hyperts/* installed
npm run build       # emits all 4 entrypoints (core, realms, di, schema)
npm pack            # creates publishable tarball with dist/, src/, README.md, API.md, LICENSE
npm run verify:pack # verifies unpacked tarball in an isolated Node 24 + tsc nodenext check
```

## Quick Start

```ts
import { createClient } from 'hyper-redis'

const client = createClient({
  url: 'redis://127.0.0.1:6379/0',
  clientName: 'my-service',
  commandTimeoutMs: 5_000,
})

await client.connect()

await client.set('greeting', 'hello', { ttl: { kind: 'ex', value: 60 } })
const value = await client.get('greeting') // 'hello'

await client.hSet('user:42', [
  ['name', 'Ada'],
  ['role', 'admin'],
])
const profile = await client.hGetAll('user:42') // Map { 'name' => 'Ada', 'role' => 'admin' }

// Concurrent calls automatically pipeline over the same socket
const [a, b, count] = await Promise.all([
  client.get('greeting'),
  client.hGet('user:42', 'name'),
  client.incr('page:views'),
])

await client.close()
```

All handles (`RedisClient`, `DedicatedRedisClient`, `RedisSubscriber`, `RedisPool`, `RedisSentinelClient`, `RedisCluster`, `RedisConnection`, and realm handles) implement idempotent `[Symbol.asyncDispose]()` for `await using` blocks:

```ts
import { createClient, RespDecoder, RespEncoder } from 'hyper-redis'

{
  await using client = createClient({ url: 'redis://127.0.0.1:6379/0' })
  await client.connect()
  await client.set('k', 'v')
} // automatically drains and closes on scope exit

// Low-level #simd RESP decoder (zero-copy UTF-8 bulk mode) & encodeInto encoder
const encoder = new RespEncoder() // reuses internal scratch buffer via TextEncoder.encodeInto
const wire = encoder.encodeCommand(['GET', 'k'])
const decoder = new RespDecoder({ returnBuffers: false }) // #simd U8x16.findByte + zero-copy UTF-8
const replies = decoder.decodeAll(wire)
```

## Explicit Pipelines & Transactions

### Pipelines (`pipeline()`)

```ts
const results = await client
  .pipeline()
  .set('counter', '10')
  .incrBy('counter', 5)
  .get('counter')
  .exec()

for (const item of results) {
  if (item.kind === 'ok') {
    console.log('value:', item.value)
  } else {
    console.error('command error:', item.error.code, item.error.message)
  }
}
```

### Atomic Transactions (`multi()`)

```ts
const tx = await client
  .multi()
  .set('balance:alice', '100')
  .decrBy('balance:alice', 25)
  .incrBy('balance:bob', 25)
  .exec()

if (tx.kind === 'ok') {
  console.log(tx.results)
} else {
  console.log('Transaction aborted (watched key modified)')
}
```

## Typed Lua Scripts (`defineScript`)

```ts
import { decodeInt, defineScript } from 'hyper-redis'

const compareAndDelete = defineScript({
  source: `
    if redis.call('GET', KEYS[1]) == ARGV[1] then
      return redis.call('DEL', KEYS[1])
    end
    return 0
  `,
  access: 'write',
  decode: decodeInt,
})

// Runs EVALSHA first and falls back to EVAL automatically on NOSCRIPT
const deleted = await client.runScript(compareAndDelete, ['lock:job-1'], ['token-xyz'])
```

## Pub/Sub & RESP3 Client-Side Tracking

### Dedicated Subscriber (`RedisSubscriber`)

```ts
import { createSubscriber } from 'hyper-redis'

const sub = createSubscriber({ url: 'redis://127.0.0.1:6379' })
await sub.connect()
await sub.subscribe('orders', 'alerts')
await sub.pSubscribe('metrics:*')

// Callback style
const stop = sub.onMessage((msg) => {
  if (msg.kind === 'message') {
    console.log(msg.channel, msg.payload)
  } else if (msg.kind === 'pmessage') {
    console.log(msg.pattern, msg.channel, msg.payload)
  }
})

// Or bounded async iteration with AbortSignal
const ac = new AbortController()
for await (const msg of sub.messages({
  signal: ac.signal,
  maxBuffer: 1024,
  onOverflow: 'drop-oldest',
})) {
  if (msg.kind === 'message') {
    console.log('streamed:', msg.channel, msg.payload)
    break
  }
}

stop()
await sub.close()
```

### RESP3 Client-Side Tracking (`enableTracking`)

```ts
const localCache = new Map<string, string>()

await client.enableTracking({
  mode: 'bcast',
  prefixes: ['user:'],
  noloop: true,
  onInvalidate: (keys) => {
    if (keys === null) {
      // Flush-all signal (e.g. after reconnect)
      localCache.clear()
      return
    }
    for (const key of keys) {
      localCache.delete(key)
    }
  },
})

const raw = await client.get('user:42')
if (raw !== null) {
  localCache.set('user:42', raw)
}
```

## Connection Pool, Blocking Commands & `WATCH`

Blocking commands (`bLPop`, `bRPop`, `bLMove`, `bMPop`, `bZPopMin`, `bZPopMax`, `xReadBlock`, `xReadGroupBlock`) and optimistic-locking `watch()` live on `DedicatedRedisClient` and `RedisPool` so they cannot stall multiplexed requests on `RedisClient`.

```ts
import { createPool, type MultiResult } from 'hyper-redis'

const pool = createPool({
  url: 'redis://127.0.0.1:6379',
  min: 1,
  max: 8,
  idleTimeoutMs: 30_000,
  acquireTimeoutMs: 5_000,
  blockingTimeoutGraceMs: 2_000,
})

// Blocking list pop on an isolated pooled connection
const job = await pool.bLPop(['queue:emails'], 5)
if (job !== null) {
  console.log('popped from', job.key, 'payload:', job.value)
}

// Optimistic locking with WATCH / MULTI / EXEC
const txResult = await pool.watch(
  ['inventory:sku-1'],
  async (conn): Promise<MultiResult> => {
    const stock = Number((await conn.get('inventory:sku-1')) ?? '0')
    if (stock <= 0) {
      return { kind: 'aborted' }
    }
    return conn.multi().decr('inventory:sku-1').exec()
  },
)

await pool.close()
```

## Redis Sentinel

```ts
import { createSentinelClient } from 'hyper-redis'

const sentinel = createSentinelClient({
  sentinels: [
    { host: '127.0.0.1', port: 26379 },
    { host: '127.0.0.1', port: 26380 },
    { host: '127.0.0.1', port: 26381 },
  ],
  masterName: 'mymaster',
  readPreference: 'prefer-replica',
  password: 'redis-password',
  sentinelPassword: 'sentinel-password',
})

await sentinel.connect()
await sentinel.set('config:version', '2')
const version = await sentinel.get('config:version') // routed to a healthy replica when available
await sentinel.close()
```

## Redis Cluster

```ts
import { createCluster } from 'hyper-redis'

const cluster = createCluster({
  rootNodes: [
    { host: '127.0.0.1', port: 7000 },
    { host: '127.0.0.1', port: 7001 },
  ],
  scaleReads: 'replica',
  maxRedirections: 16,
})

await cluster.connect()

await cluster.set('user:{42}:name', 'Ada')
await cluster.set('user:{42}:role', 'admin')

// Cluster pipeline: groups commands by target node, executes concurrently, preserves order
const pipeResults = await cluster
  .pipeline()
  .get('user:{42}:name')
  .get('user:{42}:role')
  .exec()

// Cluster transaction: validates that every key hashes to the same slot
const multiResult = await cluster
  .multi()
  .set('acct:{99}:status', 'active')
  .incr('acct:{99}:seq')
  .exec()

// Node-targeted operations
for (const node of cluster.nodes('master')) {
  const keys = await cluster.onNode(node.id).dbSize()
  console.log(node.addressKey, 'keys:', keys)
}

await cluster.close()
```

## Optional Subpaths

### Multi-Realm Concurrency (`hyper-redis/realms`) — *HyperTS only*

Sockets belong to a single event loop and cannot cross worker realms. `hyper-redis/realms` provides pure-data frozen configuration types and per-realm handles (`RedisRealmHandle`, `RedisSentinelRealmHandle`, `RedisClusterRealmHandle`) that lazily create one client per realm and dispose cleanly when realms shut down.

```ts
import { build, freeze, realmLocal, serve } from '@hyperts/threads'
import { RedisRealmHandle, type RealmRedisConfig } from 'hyper-redis/realms'

const cfg = freeze(
  build((): RealmRedisConfig => ({
    url: 'redis://127.0.0.1:6379',
    commandTimeoutMs: 5_000,
  })),
)

const redis = realmLocal(() => new RedisRealmHandle(cfg))

const server = await serve({ port: 8080, realms: 4 }, async () => {
  const hits = await redis.get().client().incr('hits')
  return new Response(String(hits))
})

// On server.close(), each realm disposes its RedisRealmHandle via [Symbol.asyncDispose]()
```

### Dependency Injection (`hyper-redis/di`)

Requires `@hyperts/di`. Registers `REDIS_CLIENT` or `REDIS_POOL` with automatic `OnApplicationShutdown` cleanup (no decorators required).

```ts
import { Module, start } from '@hyperts/di'
import type { RedisClient } from 'hyper-redis'
import { REDIS_CLIENT, RedisModule } from 'hyper-redis/di'

class AppModule {}
Module({
  imports: [
    RedisModule.forRoot({
      url: 'redis://127.0.0.1:6379',
    }),
  ],
})(AppModule)

const app = await start(AppModule)
const client = app.get<RedisClient>(REDIS_CLIENT)
await client.ping()
await app.close() // triggers ManagedRedisLifecycle.onApplicationShutdown() -> client.close()
```

### Typed Schema Storage (`hyper-redis/schema`)

Requires `@hyperts/schema`. Validates values with `runEncode` before `JSON.stringify` on writes and validates `JSON.parse` + `runDecode` on reads, throwing `RedisSchemaError` (`6001` encode, `6002` corrupt JSON, `6003` decode) with structured `issues`.

```ts
import { typedStore } from 'hyper-redis/schema'

interface Session {
  readonly userId: string
  readonly expiresAt: number
}

// Under the HyperTS compiler, the trailing PlanOf<Session> argument is filled automatically.
// In plain Node.js without the HyperTS compiler, pass an explicit PlanOf<Session> as the 3rd argument.
const sessions = typedStore<Session>(client, { prefix: 'sess:' })

await sessions.set(
  'abc',
  { userId: 'u1', expiresAt: 1790000000 },
  { ttl: { kind: 'ex', value: 3600 } },
)
const session = await sessions.get('abc') // Session | null
const many = await sessions.mGet(['abc', 'def'])
await sessions.del(['abc'])
```

## Using Optional Subpaths Together

### DI + Schema Service

Inject `REDIS_CLIENT` via `hyper-redis/di` and wrap it with `typedStore<T>` from `hyper-redis/schema`:

```ts
import { Module, describeClass, start } from '@hyperts/di'
import type { RedisClient } from 'hyper-redis'
import { REDIS_CLIENT, RedisModule } from 'hyper-redis/di'
import { typedStore, type TypedRedisStore } from 'hyper-redis/schema'

interface Session {
  readonly userId: string
  readonly expiresAt: number
}

class SessionService {
  private readonly store: TypedRedisStore<Session>

  constructor(client: RedisClient) {
    this.store = typedStore<Session>(client, { prefix: 'sess:' })
  }

  save(id: string, session: Session): Promise<boolean> {
    return this.store.set(id, session, { ttl: { kind: 'ex', value: 3600 } })
  }

  load(id: string): Promise<Session | null> {
    return this.store.get(id)
  }
}

describeClass(SessionService, { params: [REDIS_CLIENT] })

class AppModule {}
Module({
  imports: [RedisModule.forRoot({ url: 'redis://127.0.0.1:6379' })],
  providers: [SessionService],
  exports: [SessionService],
})(AppModule)

const app = await start(AppModule)
const sessions = app.get<SessionService>(SessionService)
await sessions.save('s1', { userId: 'u42', expiresAt: 1790000000 })
await app.close()
```

### Realms + Schema Multi-Realm Server

Combine `RedisRealmHandle` from `hyper-redis/realms` with `typedStore<T>` from `hyper-redis/schema` inside a multi-realm `serve({ realms: 4 })` handler:

```ts
import { build, freeze, realmLocal, serve } from '@hyperts/threads'
import { RedisRealmHandle, type RealmRedisConfig } from 'hyper-redis/realms'
import { typedStore } from 'hyper-redis/schema'

interface UserProfile {
  readonly id: string
  readonly name: string
}

const cfg = freeze(
  build((): RealmRedisConfig => ({
    url: 'redis://127.0.0.1:6379',
    commandTimeoutMs: 3_000,
  })),
)

const redis = realmLocal(() => new RedisRealmHandle(cfg))

const server = await serve({ port: 8080, realms: 4 }, async (req) => {
  const id = new URL(req.url).searchParams.get('id') ?? 'anon'
  const profiles = typedStore<UserProfile>(redis.get().client(), {
    prefix: 'profile:',
  })
  const profile = await profiles.get(id)
  if (profile === null) {
    return new Response('Not Found', { status: 404 })
  }
  return Response.json(profile)
})
```

## Benchmarks

Measured head-to-head against `ioredis` (`6.1.1`) on the same live Docker Redis `8.8.0` container (`redis:8.8.0-alpine --save "" --appendonly no`, Apple Silicon macOS, Node.js `v24.21.0`, HyperTS `--release`, 3-round medians after a 500-op warmup at machine load `{3.25, 2.73, 2.30}`):

| Workload | `ioredis` `6.1.1` (Node 24, RESP2) | `hyper-redis` (Node 24, RESP3) | `hyper-redis` (HyperTS Native `--release`, RESP3) |
| --- | ---: | ---: | ---: |
| **1. Sequential `GET` (5,000 ops)** | 796.69 ms *(6,276 ops/s)* | 760.64 ms *(6,573 ops/s, **1.05x**)* | **753.85 ms** *(6,633 ops/s, **1.06x**)* |
| **2. Pipelined `GET` 50×100 (5,000 ops)** | 15.36 ms *(325,435 ops/s)* | 16.49 ms *(303,225 ops/s)* | **13.29 ms** *(376,164 ops/s, **1.16x** vs `ioredis`)* |
| **3. Wide decode (2,000 × 20-field `HGETALL` + 1,000 × 10-key `MGET`, 50,000 items)** | 508.86 ms *(98,259 items/s)* | **487.91 ms** *(102,478 items/s, **1.04x**)* | 489.40 ms *(102,166 items/s, **1.04x**)* |
| **Total wall time** (`/usr/bin/time -p`, warmup + 3 rounds) | 4.15 s | **3.98 s** | 4.51 s |
| **Total client CPU (user + sys)** | 0.46 s + 0.26 s = **0.72 s** | 0.51 s + 0.24 s = **0.75 s** | **0.20 s + 0.23 s = 0.43 s** *(**2.3x** less user CPU, **1.67x** less total CPU than `ioredis`)* |

Notes:
- **Sequential `GET`** and **Wide decode** are ~85% Docker loopback TCP RTT + Redis server latency.
- **Pipelined `GET` 50×100** exercises batch RESP encoding and single-socket incremental RESP decoding; the HyperTS native release binary reaches **376,164 ops/s** (**1.16x** faster than `ioredis`) while using **1.67x less total CPU**.
- **`HGETALL` decoding**: `hyper-redis` negotiates RESP3 and decodes native RESP3 `%` maps directly into `Map<string, string>` using an instance-owned `Utf8Decoder` (zero per-bulk-string `TextDecoder` allocations), while remaining transparent on RESP2 servers.

Run the benchmark locally against any Redis server:

```bash
# Node 24
REDIS_URL="redis://127.0.0.1:6379" node bench/bench-node.ts

# HyperTS Native (--release)
mkdir -p .hyperts
printf '{"extends":"../tsconfig.json","include":[],"files":["../bench/bench-native.ts"]}\n' > .hyperts/tsconfig.bench.json
npx hyperts build .hyperts/tsconfig.bench.json --out .hyperts/out-bench --release
REDIS_URL="redis://127.0.0.1:6379" .hyperts/out-bench/app-release
```

## Development & Test Commands

```bash
npm run build:core        # Build standalone zero-peer Node.js dist/ ESM + .d.ts
npm run build             # Build full dist/ ESM + .d.ts (including ./realms, ./di, ./schema)
npm run typecheck         # Run dual TypeScript checks (native + Node configs)
npm test                  # Run offline unit tests under Node.js 24+
npm run test:conformance  # Run offline RESP2/RESP3, fragmentation, URI, and CRC16 conformance tests
npm run test:integration  # Run Docker integration suites
npm run verify:pack       # Clean-room npm pack + Node 24 ESM + tsc nodenext strict check
```

Docker topology scripts under `test/docker/`:

```bash
./test/docker/run-standalone.sh   # Standalone Redis + TLS/mTLS + Unix socket
./test/docker/run-sentinel.sh     # 1 master + 2 replicas + 3 Sentinels
./test/docker/run-cluster.sh      # 6-node Redis Cluster (3 masters + 3 replicas)
```

## API Reference

See [API.md](./API.md) for the complete class, factory, configuration, command family, unified RESP2/RESP3 return type, and structured numeric error code reference.
