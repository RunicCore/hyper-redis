# hyper-redis API Reference

Complete public API reference for `hyper-redis` and its optional subpaths (`hyper-redis/realms`, `hyper-redis/di`, `hyper-redis/schema`).

---

## Core Entrypoint (`hyper-redis`)

### `createClient` & `RedisClient`

Multiplexed, auto-pipelining Redis client for all non-blocking commands, pipelines, transactions, Lua scripts, and RESP3 client-side tracking.

```ts
import { createClient, RedisClient } from 'hyper-redis'

const client: RedisClient = createClient({
  url: 'redis://127.0.0.1:6379/0',
  clientName: 'api-worker',
  commandTimeoutMs: 5_000,
})

await client.connect()
await client.set('k', 'v', { ttl: { kind: 'ex', value: 30 } })
const v = await client.get('k')
await client.close()

// Or automatic scope-based cleanup via [Symbol.asyncDispose]():
{
  await using scoped = createClient({ url: 'redis://127.0.0.1:6379/0' })
  await scoped.connect()
  await scoped.ping()
}
```

### Low-Level Codec (`RespDecoder` & `RespEncoder`)

- **`RespDecoder(limits?)`**: Uses `#simd` (`U8x16.findByte`) for CRLF line scanning, pooled slab copies for owned `Uint8Array` bulk replies (`returnBuffers: true`, default), and zero-copy UTF-8 bulk string decoding (`{ kind: 'simple', value }`) when `returnBuffers: false`.
- **`RespEncoder`**: Encodes commands (`encodeCommand`) and pipelines (`encodeBatch`) into a reusable internal scratch buffer via `TextEncoder.encodeInto`, eliminating per-argument buffer allocations.

| Member | Signature | Description |
| --- | --- | --- |
| `status` | `ConnectionStateKind` | Current connection state (`'idle' \| 'connecting' \| 'handshaking' \| 'ready' \| 'reconnecting' \| 'closed'`). |
| `negotiatedProtocol` | `2 \| 3` | Active RESP protocol version negotiated during handshake. |
| `config` | `ResolvedRedisConfig` | Normalized immutable connection configuration. |
| `connect(signal?)` | `Promise<void>` | Opens the transport and completes `HELLO` / `AUTH` / `SELECT` handshake. |
| `close()` | `Promise<void>` | Gracefully drains in-flight commands (up to `drainTimeoutMs`), sends `QUIT`, and closes the socket. |
| `disconnect()` | `void` | Immediately destroys the underlying socket without draining. |
| `[Symbol.asyncDispose]()` | `Promise<void>` | Alias for `close()`. |
| `pipeline()` | `RedisPipeline` | Creates an explicit batch pipeline builder. |
| `multi()` | `RedisMulti` | Creates an atomic `MULTI` / `EXEC` transaction builder. |
| `runScript(script, keys, args, opts?)` | `Promise<T>` | Executes a `defineScript` handle via `EVALSHA` (or `EVALSHA_RO`) with automatic `NOSCRIPT` fallback to `EVAL`. |
| `enableTracking(opts)` | `Promise<void>` | Enables RESP3 `CLIENT TRACKING ON` (`mode: 'default' \| 'bcast'`, `prefixes?`, `noloop?`, `onInvalidate`). Re-enables automatically after reconnect after invoking `onInvalidate(null)`. |
| `disableTracking()` | `Promise<void>` | Sends `CLIENT TRACKING OFF` and clears the tracking callback. |
| `duplicateSubscriber()` | `RedisSubscriber` | Creates a dedicated `RedisSubscriber` using the same resolved configuration. |
| `raw(name, ...args)` | `Promise<RespValue>` | Sends an arbitrary command and returns the raw `RespValue`. |
| `rawWithAttrs(name, ...args)` | `Promise<RespReply>` | Sends an arbitrary command and returns `{ value, attrs }`. |
| `exec(spec, opts?)` | `Promise<T>` | Executes any `CommandSpec<T>` (throws `1008` if `spec.blocking === true`). |

---

### `RedisPipeline`

Explicit command pipeline flushed in a single corked batch. Every slot returns a `PipelineResult<unknown>` discriminated union (`{ kind: 'ok', value } | { kind: 'err', error }`).

```ts
const results = await client
  .pipeline()
  .set('a', '1')
  .incr('a')
  .get('a')
  .exec()
```

| Member | Signature | Description |
| --- | --- | --- |
| `length` | `number` | Number of queued commands. |
| `add(spec)` | `this` | Appends any non-blocking `CommandSpec<T>`. Throws `1008` for blocking specs. |
| Fluent builders | `get`, `getBytes`, `set`, `setGet`, `mGet`, `mSet`, `del`, `unlink`, `exists`, `incr`, `incrBy`, `decr`, `decrBy`, `expire`, `pExpire`, `ttl`, `pTtl`, `persist`, `hGet`, `hGetBytes`, `hSet`, `hGetAll`, `hDel`, `hIncrBy`, `lPush`, `rPush`, `lPop`, `rPop`, `lRange`, `lLen`, `sAdd`, `sRem`, `sMembers`, `sIsMember`, `sCard`, `zAdd`, `zRem`, `zScore`, `zRank`, `zRange`, `zRangeWithScores`, `zCard`, `xAdd`, `xRange`, `xLen`, `pfAdd`, `pfCount`, `ping`, `echo`, `raw` | Appends typed commands to the batch. |
| `exec(opts?)` | `Promise<readonly PipelineResult<unknown>[]>` | Flushes all queued commands and decodes each reply in order. |

---

### `RedisMulti`

Atomic `MULTI` / `EXEC` transaction builder. Sends `[MULTI, ...cmds, EXEC]` as one indivisible batch so concurrent callers cannot interleave.

```ts
const res = await client
  .multi()
  .set('acct:1', '100')
  .incrBy('acct:1', 50)
  .exec()

if (res.kind === 'ok') {
  console.log(res.results)
}
```

| Member | Signature | Description |
| --- | --- | --- |
| `length` | `number` | Number of queued commands inside the transaction. |
| `add(spec)` | `this` | Appends a non-blocking `CommandSpec<T>`. |
| Fluent builders | Same builder set as `RedisPipeline` | Appends typed commands to the transaction. |
| `exec(opts?)` | `Promise<MultiResult>` | Returns `{ kind: 'ok', results }` or `{ kind: 'aborted' }` (when a watched key changed). Queue-time syntax errors throw `RedisReplyError (4008)`. |

---

### `defineScript` & `RedisScript<T>`

Defines a reusable, typed Lua script with pre-computed SHA-1 digest and read/write access classification.

```ts
import { decodeNullableString, defineScript } from 'hyper-redis'

const getAndExtend = defineScript({
  source: `
    local v = redis.call('GET', KEYS[1])
    if v then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
    return v
  `,
  access: 'write',
  decode: decodeNullableString,
})

const val = await client.runScript(getAndExtend, ['session:1'], [3600])
```

| Field / Method | Type | Description |
| --- | --- | --- |
| `source` | `string` | Lua script source text. |
| `sha1` | `string` | Hex SHA-1 digest computed once at definition time. |
| `access` | `'read' \| 'write'` | Selects `EVALSHA_RO`/`EVAL_RO` vs `EVALSHA`/`EVAL` and informs Cluster/Sentinel read routing. |
| `decode` | `(reply: RespValue) => T` | Reply decoder invoked on the script return value. |
| `evalShaSpec(keys, args)` | `CommandSpec<T>` | Builds an `EVALSHA` / `EVALSHA_RO` command spec. |
| `evalSpec(keys, args)` | `CommandSpec<T>` | Builds an `EVAL` / `EVAL_RO` command spec. |

---

### `createSubscriber` & `RedisSubscriber`

Dedicated Pub/Sub connection supporting standard channels, pattern subscriptions, and Redis 7+ sharded channels with automatic resubscription on reconnect.

```ts
import { createSubscriber } from 'hyper-redis'

const sub = createSubscriber({ url: 'redis://127.0.0.1:6379' })
await sub.connect()
await sub.subscribe('events')

const unsubscribeListener = sub.onMessage((msg) => {
  if (msg.kind === 'message') {
    console.log(msg.channel, msg.payload)
  }
})

for await (const msg of sub.messages({ maxBuffer: 512, onOverflow: 'drop-oldest' })) {
  console.log(msg)
  break
}

unsubscribeListener()
await sub.close()
```

| Member | Signature | Description |
| --- | --- | --- |
| `status` / `negotiatedProtocol` | `ConnectionStateKind` / `2 \| 3` | Connection state and active RESP protocol. |
| `activeChannels` / `activePatterns` / `activeShardedChannels` | `ReadonlySet<string>` | Currently tracked subscriptions (replayed automatically on reconnect). |
| `connect(signal?)` | `Promise<void>` | Connects and completes handshake. |
| `subscribe(...channels)` / `unsubscribe(...channels)` | `Promise<void>` | Subscribes or unsubscribes standard channels (0 args unsubscribes all). |
| `pSubscribe(...patterns)` / `pUnsubscribe(...patterns)` | `Promise<void>` | Subscribes or unsubscribes glob patterns. |
| `sSubscribe(...channels)` / `sUnsubscribe(...channels)` | `Promise<void>` | Subscribes or unsubscribes sharded Pub/Sub channels. |
| `ping(message?, opts?)` | `Promise<string>` | Sends `PING` (handles RESP2 subscriber `["pong", payload]` replies). |
| `onMessage(listener)` | `() => void` | Registers a message callback and returns a disposer function. |
| `messages(opts?)` | `AsyncGenerator<PubSubMessage, void, undefined>` | Bounded async generator (`signal?`, `maxBuffer?` default `1024`, `onOverflow?: 'drop-oldest' \| 'error'`). |
| `close()` / `disconnect()` / `[Symbol.asyncDispose]()` | `Promise<void>` / `void` | Closes the subscriber and terminates active `messages()` iterators. |

---

### `createDedicatedClient` & `DedicatedRedisClient`

Single-owner connection extending all `RedisCommandsBase` commands with blocking operations and `watch()` optimistic locking. Automatically raises client-side command timeouts to `blockMs + blockingTimeoutGraceMs` (or disables timeout when `blockMs === 0`) so healthy blocking waits never race client deadlines.

```ts
import { createDedicatedClient } from 'hyper-redis'

const conn = createDedicatedClient({ url: 'redis://127.0.0.1:6379' })
await conn.connect()

const item = await conn.bLPop(['jobs'], 5)
const tx = await conn.watch(['counter'], async (c) => {
  const cur = Number((await c.get('counter')) ?? '0')
  return c.multi().set('counter', String(cur + 1)).exec()
})

await conn.close()
```

| Method | Signature | Description |
| --- | --- | --- |
| `isTainted` | `boolean` | `true` if a blocking command or `watch()` aborted/errored and left socket state unsafe to recycle. |
| `bLPop(keys, timeoutSeconds, opts?)` | `Promise<KeyValuePair \| null>` | Blocking left pop. |
| `bRPop(keys, timeoutSeconds, opts?)` | `Promise<KeyValuePair \| null>` | Blocking right pop. |
| `bLMove(src, dst, from, to, timeoutSeconds, opts?)` | `Promise<string \| null>` | Blocking list move. |
| `bMPop(timeoutSeconds, keys, direction, count?, opts?)` | `Promise<BMPopResult \| null>` | Blocking multi-key list pop. |
| `bZPopMin(keys, timeoutSeconds, opts?)` | `Promise<KeyedScoredMember \| null>` | Blocking sorted-set minimum pop. |
| `bZPopMax(keys, timeoutSeconds, opts?)` | `Promise<KeyedScoredMember \| null>` | Blocking sorted-set maximum pop. |
| `xReadBlock(streams, readOpts, callOpts?)` | `Promise<readonly StreamReadResult[]>` | Blocking `XREAD BLOCK`. |
| `xReadGroupBlock(group, consumer, streams, readOpts, callOpts?)` | `Promise<readonly StreamReadResult[]>` | Blocking `XREADGROUP BLOCK`. |
| `watch(keys, fn, opts?)` | `Promise<T>` | Issues `WATCH`, runs `fn(conn)`, cleans up `DISCARD`/`UNWATCH` on early return, or disconnects & taints socket on error/abort. |

---

### `createPool` & `RedisPool`

Bounded pool of `DedicatedRedisClient` instances with idle reaping above `min`, acquire timeouts, `AbortSignal` support, and convenience wrappers for every blocking command and `watch()`.

```ts
import { createPool } from 'hyper-redis'

const pool = createPool({
  url: 'redis://127.0.0.1:6379',
  min: 0,
  max: 8,
  idleTimeoutMs: 30_000,
  acquireTimeoutMs: 5_000,
})

const popped = await pool.bLPop(['jobs'], 2)
const result = await pool.use(async (conn) => {
  return conn.ping()
})

await pool.close()
```

| Member | Signature | Description |
| --- | --- | --- |
| `size` / `idleCount` / `activeCount` / `waitingCount` | `number` | Live pool accounting metrics. |
| `acquire(opts?)` | `Promise<DedicatedRedisClient>` | Acquires a healthy dedicated client (respecting `timeoutMs` and `signal`). |
| `release(client)` | `void` | Returns a healthy client to the pool (or disconnects if tainted/closed). |
| `use(fn, opts?)` | `Promise<T>` | Acquires a client, runs `fn(client)`, and always releases in `finally`. |
| Blocking & `watch` wrappers | `bLPop`, `bRPop`, `bLMove`, `bMPop`, `bZPopMin`, `bZPopMax`, `xReadBlock`, `xReadGroupBlock`, `watch` | Acquire a dedicated client, run the operation, and release automatically. |
| `close()` / `[Symbol.asyncDispose]()` | `Promise<void>` | Rejects waiting callers with `1005`, closes idle clients, drains active clients up to `drainTimeoutMs`, and closes remaining sockets. |

---

### `createSentinelClient` & `RedisSentinelClient`

High-availability client for Redis Sentinel topologies with `ROLE`-verified master discovery, live `-READONLY` failover retry, healthy replica filtering, `+switch-master` Pub/Sub watching (with polling fallback), and NAT mapping.

```ts
import { createSentinelClient } from 'hyper-redis'

const sentinel = createSentinelClient({
  sentinels: [
    { host: '127.0.0.1', port: 26379 },
    { host: '127.0.0.1', port: 26380 },
  ],
  masterName: 'mymaster',
  readPreference: 'prefer-replica',
})

await sentinel.connect()
await sentinel.set('k', 'v')
const v = await sentinel.get('k')
await sentinel.close()
```

| Member | Signature | Description |
| --- | --- | --- |
| `connect(signal?)` | `Promise<void>` | Discovers verified master + healthy replicas and starts event watcher (or poll timer). |
| `refreshTopology()` | `Promise<void>` | Forces coalesced master/replica rediscovery across configured Sentinels. |
| `getMasterAddress()` | `HostPort \| undefined` | Currently verified master endpoint. |
| `getReplicaAddresses()` | `readonly HostPort[]` | Currently connected healthy replica endpoints. |
| `pipeline()` / `multi()` / `runScript(...)` | `RedisPipeline` / `RedisMulti` / `Promise<T>` | Executes against the active verified master. |
| All `RedisCommandsBase` methods | See Command Families | Writes route to master with failover retry; reads follow `readPreference`. |
| `close()` / `disconnect()` / `[Symbol.asyncDispose]()` | `Promise<void>` / `void` | Closes master, replica, and Sentinel watcher connections. |

---

### `createCluster` & `RedisCluster`

Redis Cluster client with UTF-8 CRC16-CCITT hash-slot routing, `CLUSTER SHARDS` (with `CLUSTER SLOTS` fallback), single-flight topology refresh, atomic `ASKING` redirection, node-grouped `ClusterPipeline`, single-slot `ClusterMulti`, `scaleReads`, and `ClusterShardedSubscriber`.

```ts
import { createCluster } from 'hyper-redis'

const cluster = createCluster({
  rootNodes: [{ host: '127.0.0.1', port: 7000 }],
  scaleReads: 'replica',
})

await cluster.connect()
await cluster.set('order:{42}:total', '150')
const total = await cluster.get('order:{42}:total')

const sub = cluster.createShardedSubscriber()
await sub.sSubscribe('notifications:{42}')
await sub.close()
await cluster.close()
```

| Member | Signature | Description |
| --- | --- | --- |
| `connect(signal?)` | `Promise<void>` | Loads initial cluster topology from `rootNodes`. |
| `refreshTopology(force?, signal?)` | `Promise<void>` | Refreshes slot-to-shard mapping (respecting `minRefreshIntervalMs` unless `force = true`). |
| `nodes(role?)` | `readonly ClusterNodeInfo[]` | Lists known `'master' \| 'replica' \| 'all'` nodes. |
| `onNode(nodeIdOrAddress)` | `RedisClient` | Returns the node-specific `RedisClient` for targeted operations (`scan`, `dbSize`, `info`, `flushDb`). |
| `pipeline()` | `ClusterPipeline` | Full fluent builder parity with `RedisPipeline`; groups commands by target node, executes concurrently, retries `MOVED`/`ASK`, and preserves caller order. |
| `multi()` | `ClusterMulti` | Full fluent builder parity with `RedisMulti`; validates all keys hash to one slot (throws `5004` on cross-slot) and executes atomic `MULTI`/`EXEC` with redirection handling. |
| `createShardedSubscriber()` | `ClusterShardedSubscriber` | Manages slot-routed `SSUBSCRIBE` / `SUNSUBSCRIBE` with automatic re-subscription on slot migration; tracked and closed/disconnected automatically by `RedisCluster.close()`/`disconnect()`. |
| `runScript(script, keys, args, opts?)` | `Promise<T>` | Slot-routes `EVALSHA` with automatic `NOSCRIPT` fallback to `EVAL`. |
| `close()` / `disconnect()` / `[Symbol.asyncDispose]()` | `Promise<void>` / `void` | Closes all cached node connections and tracked sharded subscribers. |

---

## Optional Subpaths

### `hyper-redis/realms` *(HyperTS only — requires `@hyperts/threads`)*

```ts
import { build, freeze, realmLocal } from '@hyperts/threads'
import {
  RedisRealmHandle,
  RedisSentinelRealmHandle,
  RedisClusterRealmHandle,
  realmConfigToRedisConfig,
  type RealmRedisConfig,
} from 'hyper-redis/realms'

const cfg = freeze(build((): RealmRedisConfig => ({ url: 'redis://127.0.0.1:6379' })))
const handle = realmLocal(() => new RedisRealmHandle(cfg))
const value = await handle.get().client().get('key')
```

| Export | Description |
| --- | --- |
| `RealmRedisConfig` | Pure-data deep-readonly Redis config (primitives only, compatible with `freeze(build(...))`). |
| `RealmRedisSentinelConfig` | Pure-data deep-readonly Sentinel config with TLS (`tls*`, `sentinelTls*`), `allowResp2Fallback`, `natMap?: readonly (readonly [string, string])[]`, and `failoverRetryAttempts` / `failoverRetryDelayMs` / `pollIntervalMs` / `watchEvents`. |
| `RealmRedisClusterConfig` | Pure-data deep-readonly Cluster config with TLS (`tls*`), `allowResp2Fallback`, `natMap?: readonly (readonly [string, string])[]`, and `minRefreshIntervalMs` / `retryDelayMs`. |
| `realmConfigToRedisConfig(cfg)` | Converts a `Shared<RealmRedisConfig> \| RealmRedisConfig` into a standard `RedisConfig`. |
| `realmSentinelConfigToSentinelConfig(cfg)` | Converts a `Shared<RealmRedisSentinelConfig> \| RealmRedisSentinelConfig` into a standard `RedisSentinelConfig`. |
| `realmClusterConfigToClusterConfig(cfg)` | Converts a `Shared<RealmRedisClusterConfig> \| RealmRedisClusterConfig` into a standard `RedisClusterConfig`. |
| `RedisRealmHandle` | Holds `Shared<RealmRedisConfig>`; provides lazy `client(): RedisClient`, `isClosed`, `close()`, and `[Symbol.asyncDispose]()`. Throws `1005` after close. |
| `RedisSentinelRealmHandle` | Holds `Shared<RealmRedisSentinelConfig>`; provides lazy `client(): RedisSentinelClient`, `isClosed`, `close()`, and `[Symbol.asyncDispose]()`. |
| `RedisClusterRealmHandle` | Holds `Shared<RealmRedisClusterConfig>`; provides lazy `cluster(): RedisCluster`, `isClosed`, `close()`, and `[Symbol.asyncDispose]()`. |

### `hyper-redis/di` *(requires `@hyperts/di`)*

```ts
import { Module, start } from '@hyperts/di'
import type { RedisClient, RedisPool } from 'hyper-redis'
import { REDIS_CLIENT, REDIS_POOL, RedisModule } from 'hyper-redis/di'

class AppModule {}
Module({
  imports: [
    RedisModule.forRoot({ url: 'redis://127.0.0.1:6379' }),
    RedisModule.forPool({ url: 'redis://127.0.0.1:6379', max: 8 }),
  ],
})(AppModule)

const app = await start(AppModule)
const client = app.get<RedisClient>(REDIS_CLIENT)
const pool = app.get<RedisPool>(REDIS_POOL)
await app.close()
```

| Export | Description |
| --- | --- |
| `REDIS_CLIENT` | Injection token `Symbol.for('hyper-redis:client')`. |
| `REDIS_POOL` | Injection token `Symbol.for('hyper-redis:pool')`. |
| `ManagedRedisLifecycle` | `OnApplicationShutdown` provider that calls `client.close()`. |
| `ManagedRedisPoolLifecycle` | `OnApplicationShutdown` provider that calls `pool.close()`. |
| `RedisModule.forRoot(config?)` | Returns a `DynamicModule` providing and exporting `REDIS_CLIENT` with shutdown lifecycle cleanup. |
| `RedisModule.forPool(config?)` | Returns a `DynamicModule` providing and exporting `REDIS_POOL` with shutdown lifecycle cleanup. |

### `hyper-redis/schema` *(requires `@hyperts/schema`)*

```ts
import { typedStore, type TypedRedisStore } from 'hyper-redis/schema'

interface Session {
  readonly userId: string
  readonly expiresAt: number
}

// Trailing PlanOf<Session> is auto-filled by HyperTS; pass explicitly in plain Node.js
const sessions: TypedRedisStore<Session> = typedStore<Session>(client, { prefix: 'sess:' })
await sessions.set('s1', { userId: 'u1', expiresAt: 1790000000 })
const loaded = await sessions.get('s1')
```

| Export | Description |
| --- | --- |
| `RedisStringStore` | Narrow structural interface (`get`, `set`, `mGet`, `del`) satisfied by `RedisClient`, `DedicatedRedisClient`, `RedisSentinelClient`, and `RedisCluster`. |
| `TypedStoreOptions` | `{ readonly prefix?: string }`. |
| `TypedRedisStore<T>` | Provides `get(key, opts?)`, `set(key, value, setOpts?, callOpts?)`, `mGet(keys, opts?)`, and `del(keys, opts?)` with JSON + `@hyperts/schema` validation. |
| `typedStore<T>(store, opts?, plan?)` | Prepares the schema `Program` and returns `TypedRedisStore<T>`. Throws `RedisSchemaError (6003)` if `plan` is omitted outside the HyperTS compiler. |

---

## Configuration Reference

### `RedisConfig`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `url` | `string` | `undefined` | Connection URI (`redis://`, `rediss://`, `redis+unix://`). Explicit fields override URI values. |
| `host` | `string` | `'127.0.0.1'` | Target hostname or IP address. |
| `port` | `number` | `6379` | Target TCP port (`1..65535`). |
| `path` | `string` | `undefined` | Unix domain socket path (takes precedence over `host`/`port`). |
| `tls` | `boolean \| RedisTlsOptions` | `false` (or `true` for `rediss://`) | Enables TLS/mTLS transport. |
| `username` | `string` | `undefined` | Redis ACL username. |
| `password` | `string` | `undefined` | Authentication password. |
| `db` | `number` | `0` | Logical database index (`SELECT`). |
| `clientName` | `string` | `undefined` | Connection name sent via `HELLO ... SETNAME` or `CLIENT SETNAME`. |
| `protocol` | `2 \| 3` | `3` | Preferred RESP protocol version. |
| `allowResp2Fallback` | `boolean` | `true` | Falls back to RESP2 if server rejects `HELLO 3` (`NOPROTO` / unknown command). |
| `connectTimeoutMs` | `number` | `10_000` | Transport connect + handshake deadline in milliseconds (`0` disables). |
| `commandTimeoutMs` | `number` | `0` | Default per-command timeout in milliseconds (`0` disables). |
| `noDelay` | `boolean` | `true` | Enables `TCP_NODELAY`. |
| `keepAlive` | `boolean` | `true` | Enables TCP keep-alive. |
| `keepAliveInitialDelayMs` | `number` | `0` | Initial keep-alive probe delay in milliseconds. |
| `family` | `4 \| 6` | `undefined` | Forces IPv4 or IPv6 DNS resolution. |
| `offlineQueue` | `boolean` | `true` | Queues commands while connecting/reconnecting instead of rejecting immediately. |
| `maxOfflineQueue` | `number` | `10_000` | Maximum queued offline commands before rejecting with `1004`. |
| `autoPipelining` | `boolean` | `true` | Batches same-tick commands via microtask flush + `cork()`/`uncork()`. |
| `reconnect` | `boolean` | `true` | Automatically reconnects with exponential backoff and jitter. |
| `maxReconnectAttempts` | `number` | `20` | Maximum consecutive reconnect attempts before rejecting with `1006`. |
| `reconnectBaseDelayMs` | `number` | `50` | Initial reconnect backoff delay in milliseconds. |
| `reconnectMaxDelayMs` | `number` | `5_000` | Maximum reconnect backoff delay in milliseconds. |
| `readOnly` | `boolean` | `false` | Sends `READONLY` during post-handshake setup (used for replicas). |
| `lazyConnect` | `boolean` | `false` | Accepted for compatibility; connections always start in `'idle'` and connect on explicit `connect()` or the first command. |
| `drainTimeoutMs` | `number` | `5_000` | Maximum time `close()` waits for in-flight commands to settle. |
| `maxNestingDepth` | `number` | `64` | Maximum nested RESP container depth before throwing `2003`. |
| `maxBulkBytes` | `number` | `536_870_912` | Maximum bulk string byte length (512 MiB) before throwing `2003`. |
| `maxCollectionLen` | `number` | `16_777_216` | Maximum RESP array/map/set element count before throwing `2003`. |

### `RedisTlsOptions`

| Option | Type | Description |
| --- | --- | --- |
| `ca` | `string \| Uint8Array \| readonly (string \| Uint8Array)[]` | Custom PEM trust anchor(s). |
| `cert` | `string \| Uint8Array` | Client certificate chain for mTLS. |
| `key` | `string \| Uint8Array` | Client private key for mTLS. |
| `passphrase` | `string` | Optional passphrase for encrypted private key (where supported by host runtime). |
| `servername` | `string` | TLS SNI server name override. |
| `rejectUnauthorized` | `boolean` | Rejects unverified server certificates when `true` (default `true`). |
| `alpnProtocols` | `readonly string[]` | ALPN protocol list. |
| `checkServerIdentity` | `(hostname: string, cert: { readonly raw?: Uint8Array }) => Error \| undefined` | Custom server identity verification hook. |

### `RedisPoolConfig` *(extends `RedisConfig`)*

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `min` | `number` | `0` | Minimum idle connections retained by the idle reaper. |
| `max` | `number` | `8` | Maximum concurrent dedicated connections (`>= 1`, `min <= max`). |
| `idleTimeoutMs` | `number` | `30_000` | Idle duration before connections above `min` are closed. |
| `acquireTimeoutMs` | `number` | `5_000` | Default wait timeout before `acquire()` throws `3003`. |
| `blockingTimeoutGraceMs` | `number` | `2_000` | Extra grace added to server blocking timeouts so client deadlines do not race Redis `null` replies. |

### `RedisSentinelConfig`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `sentinels` | `readonly { readonly host: string; readonly port: number }[]` | *(required)* | List of Sentinel seed nodes. |
| `masterName` | `string` | *(required)* | Monitored master group name. |
| `readPreference` | `'master' \| 'replica' \| 'prefer-replica'` | `'master'` | Read command routing policy. |
| `sentinelUsername` / `sentinelPassword` / `sentinelTls` | `string` / `string` / `boolean \| RedisTlsOptions` | `undefined` | Credentials and TLS settings for Sentinel nodes. |
| `username` / `password` / `db` / `clientName` / `tls` | Same as `RedisConfig` | `undefined` | Credentials, DB, and TLS settings for discovered Redis data nodes. |
| `protocol` / `allowResp2Fallback` | `2 \| 3` / `boolean` | `3` / `true` | Protocol negotiation for data nodes. |
| `connectTimeoutMs` / `commandTimeoutMs` | `number` | `10_000` / `0` | Connection and command timeouts. |
| `natMap` | `NatMap` | `undefined` | Translates internal Sentinel-reported `host:port` endpoints to reachable addresses. |
| `failoverRetryAttempts` | `number` | `3` | Retry count on `-READONLY` or connection drop during failover. |
| `failoverRetryDelayMs` | `number` | `150` | Delay between failover retries in milliseconds. |
| `pollIntervalMs` | `number` | `5_000` | Fallback topology poll interval when event watching is disabled or disconnected. |
| `watchEvents` | `boolean` | `true` | Subscribes to `+switch-master`, `+sdown`, `-sdown`, and `+reboot` on a Sentinel node. |

### `RedisClusterConfig`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `rootNodes` | `readonly { readonly host: string; readonly port: number }[]` | *(required)* | Initial seed nodes for `CLUSTER SHARDS` / `CLUSTER SLOTS` discovery. |
| `scaleReads` | `'master' \| 'replica' \| 'all'` | `'master'` | Read routing across shards (`'replica'` falls back to shard master when a shard has no healthy replicas). |
| `maxRedirections` | `number` | `16` | Maximum `MOVED` / `ASK` / `TRYAGAIN` / `CLUSTERDOWN` hops before throwing `5002` or `5003`. |
| `minRefreshIntervalMs` | `number` | `100` | Minimum cooldown between non-forced topology refreshes. |
| `retryDelayMs` | `number` | `100` | Backoff delay on transient cluster errors or node drops. |
| `natMap` | `NatMap` | `undefined` | Translates internal cluster-advertised `host:port` addresses. |
| `username` / `password` / `clientName` / `tls` | Same as `RedisConfig` | `undefined` | Shared credentials and TLS settings for all cluster nodes. |
| `protocol` / `allowResp2Fallback` | `2 \| 3` / `boolean` | `3` / `true` | Protocol negotiation for cluster nodes. |
| `connectTimeoutMs` / `commandTimeoutMs` | `number` | `10_000` / `0` | Per-node connection and command timeouts. |

---

## Command Families & Unified RESP2 / RESP3 Return Types

Every typed command uses a shared decoder so callers receive the exact same TypeScript return type regardless of whether the connection negotiated RESP3 or fell back to RESP2.

### Command Family Summary

| Family | Methods |
| --- | --- |
| **Strings & Bitmaps** | `get`, `getBytes`, `set`, `setGet`, `mGet`, `mGetBytes`, `mSet`, `mSetNx`, `getDel`, `getEx`, `incr`, `incrBy`, `incrByBigInt`, `incrByFloat`, `decr`, `decrBy`, `append`, `getRange`, `setRange`, `strLen`, `setBit`, `getBit`, `bitCount`, `bitOp`, `bitPos`, `bitField` |
| **Keys & Server** | `del`, `unlink`, `exists`, `expire`, `pExpire`, `expireAt`, `pExpireAt`, `ttl`, `pTtl`, `persist`, `type`, `rename`, `renameNx`, `copy`, `dump`, `restore`, `scan`, `scanIter`, `ping`, `echo`, `dbSize`, `flushDb`, `info`, `time`, `role`, `clientSetName`, `clientId`, `aclWhoAmI`, `configGet`, `configSet` |
| **Hashes** | `hGet`, `hGetBytes`, `hSet`, `hSetNx`, `hMGet`, `hMGetBytes`, `hGetAll`, `hGetAllBytes`, `hDel`, `hExists`, `hIncrBy`, `hIncrByFloat`, `hKeys`, `hVals`, `hLen`, `hExpire`, `hTtl`, `hScan`, `hScanIter` |
| **Lists** | `lPush`, `rPush`, `lPushX`, `rPushX`, `lPop`, `lPopBytes`, `lPopCount`, `rPop`, `rPopBytes`, `rPopCount`, `lMove`, `lRange`, `lRangeBytes`, `lIndex`, `lSet`, `lLen`, `lRem`, `lTrim`, `lPos`, `lPosCount` *(blocking `bLPop`, `bRPop`, `bLMove`, `bMPop` on `DedicatedRedisClient` / `RedisPool`)* |
| **Sets** | `sAdd`, `sRem`, `sMembers`, `sIsMember`, `sMIsMember`, `sCard`, `sPop`, `sRandMember`, `sMove`, `sUnion`, `sUnionStore`, `sInter`, `sInterStore`, `sDiff`, `sDiffStore`, `sScan`, `sScanIter` |
| **Sorted Sets** | `zAdd`, `zRem`, `zScore`, `zMScore`, `zRank`, `zRevRank`, `zCard`, `zCount`, `zLexCount`, `zIncrBy`, `zRange`, `zRangeWithScores`, `zRangeStore`, `zPopMin`, `zPopMax`, `zRemRangeByRank`, `zRemRangeByScore`, `zRemRangeByLex`, `zUnion`, `zUnionStore`, `zInter`, `zInterStore`, `zDiff`, `zDiffStore`, `zScan`, `zScanIter` *(blocking `bZPopMin`, `bZPopMax` on `DedicatedRedisClient` / `RedisPool`)* |
| **Streams** | `xAdd`, `xRead`, `xReadGroup`, `xRange`, `xRevRange`, `xLen`, `xTrim`, `xDel`, `xGroupCreate`, `xGroupDestroy`, `xGroupCreateConsumer`, `xGroupDelConsumer`, `xAck`, `xPending`, `xClaim`, `xAutoClaim`, `xInfoStream`, `xInfoGroups`, `xInfoConsumers` *(blocking `xReadBlock`, `xReadGroupBlock` on `DedicatedRedisClient` / `RedisPool`)* |
| **Geo & HyperLogLog** | `geoAdd`, `geoPos`, `geoDist`, `geoHash`, `geoSearch`, `geoSearchStore`, `pfAdd`, `pfCount`, `pfMerge` |
| **Scripts & Functions** | `defineScript`, `runScript`, `eval`, `evalSha`, `evalRo`, `evalShaRo`, `scriptLoad`, `scriptExists`, `scriptFlush`, `fCall`, `fCallRo`, `functionLoad`, `functionList`, `functionDelete` |
| **Escape Hatches** | `raw`, `rawWithAttrs`, `exec` |

### Unified RESP2 / RESP3 Return Type Normalization

| Semantic Result | RESP3 Wire Form | RESP2 Wire Form | TypeScript Return Type |
| --- | --- | --- | --- |
| Nullable string (`get`, `hGet`, `lPop`) | `bulk` / `simple` / `verbatim` / `null` (`_`) | `bulk` / `simple` / `$-1` | `string \| null` |
| Nullable binary (`getBytes`, `hGetBytes`, `dump`) | `bulk` / `verbatim` / `null` (`_`) | `bulk` / `$-1` | `Uint8Array \| null` |
| Boolean flag (`sIsMember`, `hExists`, `expire`, `set`) | `boolean` (`#t`/`#f`) or `simple` (`+OK`) / `null` | `integer` (`1`/`0`) or `simple` (`+OK`) / `$-1` | `boolean` |
| Safe integer (`incr`, `del`, `lLen`) | `integer` (`:`) | `integer` (`:`) | `number` *(throws `2004` on 64-bit overflow)* |
| Arbitrary-precision integer (`incrByBigInt`) | `integer` (`:`) or `bigint` (`(`) | `integer` (`:`) | `bigint` |
| Floating-point score (`zScore`, `incrByFloat`, `geoDist`) | `double` (`,`) or `null` (`_`) | `bulk` decimal string or `$-1` | `number \| null` |
| Key-value map (`hGetAll`, `configGet`) | `map` (`%`) | Flat even-length `array` (`*`) | `Map<string, string>` (or `Map<string, Uint8Array>` for `*Bytes`) |
| Set collection (`sMembers`, `sUnion`, `sInter`, `sDiff`) | `set` (`~`) | `array` (`*`) | `Set<string>` |
| Scored members (`zRangeWithScores`, `zPopMin`) | Nested `[member, score]` pairs | Flat `[member, score, ...]` pairs | `readonly ScoredMember[]` |
| Stream reads (`xRead`, `xReadGroup`, `xReadBlock`) | `map` of `stream -> entries` or `null` | Nested `[[stream, entries], ...]` or `*-1` | `readonly StreamReadResult[]` |

---

## Structured Numeric Error Catalog (`1000–6099`)

All errors extend `RedisError` (`readonly code: number`).

### Connection Errors (`1000–1099`) — `RedisConnectionError`

Carries `readonly endpoint: string | undefined`.

| Code | Constant | Cause & Remediation |
| --- | --- | --- |
| `1001` | `ERR_CONNECT_FAILED` | TCP, TLS, or Unix socket failed to connect. Verify host, port, socket path, firewall, and TLS settings. |
| `1002` | `ERR_CONNECTION_CLOSED` | Socket closed while commands were in flight or connect was aborted. In-flight commands reject rather than silently retrying non-idempotent writes. |
| `1003` | `ERR_HANDSHAKE_FAILED` | `HELLO`, `AUTH`, `SELECT`, `CLIENT SETNAME`, `READONLY`, or `CLIENT TRACKING` failed during connection setup (or TLS certificate verification failed). Verify credentials, protocol version, and certificates. |
| `1004` | `ERR_OFFLINE_QUEUE_FULL` | Unsent queue exceeded `maxOfflineQueue` (or `offlineQueue: false` while disconnected, or `messages({ onOverflow: 'error' })` overflowed). Raise queue limit or apply backpressure. |
| `1005` | `ERR_CLIENT_CLOSED` | Operation attempted on a closed client, pool, sentinel client, cluster, subscriber, or realm handle. |
| `1006` | `ERR_RECONNECT_LIMIT` | Consecutive reconnect attempts exceeded `maxReconnectAttempts`. Check server availability or increase `maxReconnectAttempts`. |
| `1007` | `ERR_INVALID_CONFIG` | Invalid Redis URL, port, pool bounds, timeout, or Sentinel/Cluster configuration passed to constructor. |
| `1008` | `ERR_BLOCKING_ON_MULTIPLEXED` | A blocking command (`BLPOP`, `BRPOP`, `XREAD BLOCK`, etc.) was sent on multiplexed `RedisClient`, `RedisPipeline`, `RedisMulti`, `RedisSentinelClient`, or `RedisCluster`. Use `DedicatedRedisClient` or `RedisPool`. |

### Protocol Errors (`2000–2099`) — `RedisProtocolError`

| Code | Constant | Cause & Remediation |
| --- | --- | --- |
| `2001` | `ERR_INVALID_PREFIX` | Unknown or corrupted RESP wire prefix byte. Connection is closed immediately to prevent framing desync. |
| `2002` | `ERR_INVALID_PROTOCOL` | Malformed RESP length, missing CRLF, invalid boolean/double/bigint/verbatim framing. Connection is closed immediately. |
| `2003` | `ERR_LIMIT_EXCEEDED` | Incoming frame exceeded `maxNestingDepth`, `maxBulkBytes`, or `maxCollectionLen`. Increase limits if legitimate payloads require it. |
| `2004` | `ERR_INT_OVERFLOW` | Server returned a 64-bit integer outside `[Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER]` for a `number`-typed decoder. Use `incrByBigInt` or `raw()` / `decodeBigInt`. |
| `2005` | `ERR_UNEXPECTED_REPLY` | Server returned a syntactically valid RESP value whose shape did not match the typed command decoder (connection remains synchronized). |

### Timeout Errors (`3000–3099`) — `RedisTimeoutError`

Carries `readonly timeoutMs: number` and `readonly command: string | undefined`.

| Code | Constant | Cause & Remediation |
| --- | --- | --- |
| `3001` | `ERR_CONNECT_TIMEOUT` | Transport connect or handshake exceeded `connectTimeoutMs`. |
| `3002` | `ERR_COMMAND_TIMEOUT` | Command did not receive a reply within `commandTimeoutMs` (or per-call `opts.timeoutMs`). |
| `3003` | `ERR_POOL_ACQUIRE_TIMEOUT` | `RedisPool.acquire()` waited longer than `acquireTimeoutMs` (or per-call `opts.timeoutMs`) for an available connection. |

### Server Reply Errors (`4000–4099`) — `RedisReplyError`

Carries `readonly prefix: string` and `readonly command: string`.

| Code | Constant | Server Prefix(es) | Cause & Remediation |
| --- | --- | --- | --- |
| `4000` | `ERR_SERVER_GENERIC` | `ERR` (and other unrecognized prefixes) | Generic Redis server error reply. Inspect `error.prefix` and `error.message`. |
| `4001` | `ERR_WRONGTYPE` | `WRONGTYPE` | Command executed against a key holding an incompatible Redis data type. |
| `4002` | `ERR_NOSCRIPT` | `NOSCRIPT` | `EVALSHA` / `EVALSHA_RO` referenced a script SHA not loaded in Redis. Use `defineScript` + `runScript` for automatic reload. |
| `4003` | `ERR_AUTH` | `NOAUTH`, `WRONGPASS`, `NOPERM` | Missing/invalid credentials or insufficient ACL permissions. |
| `4004` | `ERR_READONLY` | `READONLY` | Write attempted against a read-only replica (triggers automatic master rediscovery in `RedisSentinelClient`). |
| `4005` | `ERR_BUSY_OR_LOADING` | `BUSY`, `LOADING` | Server is loading its dataset or blocked by a long-running Lua script. Retry after backoff. |
| `4006` | `ERR_CROSSSLOT` | `CROSSSLOT` | Server rejected multi-key command spanning multiple hash slots in Cluster mode. Use `{hashTag}` keys. |
| `4007` | `ERR_STREAM_GROUP` | `BUSYGROUP`, `NOGROUP` | Stream consumer group already exists (`BUSYGROUP`) or does not exist (`NOGROUP`). |
| `4008` | `ERR_EXECABORT` | `EXECABORT` | Transaction aborted due to a syntax or argument error while queueing commands inside `MULTI`. |

### Cluster & Sentinel Errors (`5000–5099`) — `RedisClusterError`

Carries `readonly slot: number | undefined` and `readonly attempts: number | undefined`.

| Code | Constant | Cause & Remediation |
| --- | --- | --- |
| `5001` | `ERR_NO_HEALTHY_NODE` | No reachable seed/master/replica node could satisfy topology discovery, node lookup, or `readPreference: 'replica'`. |
| `5002` | `ERR_MAX_REDIRECTIONS` | `MOVED` / `ASK` redirection chain exceeded `maxRedirections`. Check cluster stability or slot migration state. |
| `5003` | `ERR_CLUSTER_DOWN` | Cluster returned `CLUSTERDOWN` or `TRYAGAIN` across all retry attempts. |
| `5004` | `ERR_CROSSSLOT_LOCAL` | Client-side pre-flight validation detected multi-key command or `cluster.multi()` keys hashing to different slots before hitting the wire. Co-locate keys using `{hashTag}`. |
| `5005` | `ERR_SENTINEL_NO_MASTER` | No Sentinel returned a reachable node verified as `master` via `ROLE`, or failover retries were exhausted. |

### Schema Errors (`6000–6099`) — `RedisSchemaError`

Carries `readonly issues: readonly unknown[]`.

| Code | Constant | Cause & Remediation |
| --- | --- | --- |
| `6001` | `ERR_SCHEMA_ENCODE` | Value passed to `TypedRedisStore.set()` failed `@hyperts/schema` `runEncode` validation. Inspect `error.issues`. |
| `6002` | `ERR_SCHEMA_JSON` | Stored Redis string could not be parsed by `JSON.parse()` during `TypedRedisStore.get()` / `mGet()`. |
| `6003` | `ERR_SCHEMA_DECODE` | Parsed JSON value failed `@hyperts/schema` `runDecode` validation (or `typedStore()` was called without a `PlanOf<T>` outside the HyperTS compiler). Inspect `error.issues`. |
