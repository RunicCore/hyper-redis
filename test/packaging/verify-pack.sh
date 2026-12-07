#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

npm run build

TMP_DIR="$(mktemp -d)"
TARBALL=""
cleanup() {
  if [ -n "$TARBALL" ] && [ -f "$REPO_ROOT/$TARBALL" ]; then
    rm -f "$REPO_ROOT/$TARBALL"
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

TARBALL="$(npm pack --silent | tail -n 1)"
mkdir -p "$TMP_DIR/node_modules/hyper-redis"
tar -xzf "$REPO_ROOT/$TARBALL" -C "$TMP_DIR/node_modules/hyper-redis" --strip-components=1

PKG_DIR="$TMP_DIR/node_modules/hyper-redis"

# (a) Verify zero relative .ts specifiers in dist/**/*.d.ts
node --input-type=module -e '
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

function walk(dir, out) {
  for (const entry of readdirSync(dir)) {
    const p = join(dir, entry);
    if (statSync(p).isDirectory()) {
      walk(p, out);
    } else if (entry.endsWith(".d.ts")) {
      out.push(p);
    }
  }
}

const files = [];
walk(join(process.argv[1], "dist"), files);
if (files.length === 0) {
  throw new Error("No .d.ts files found in unpacked dist/");
}
const bad = [];
for (const f of files) {
  const txt = readFileSync(f, "utf8");
  if (txt.includes(".ts\"") || txt.includes(".ts\x27")) {
    bad.push(f);
  }
}
if (bad.length > 0) {
  throw new Error("Found unrewritten .ts specifiers in: " + bad.join(", "));
}
console.log("OK (a): verified " + files.length + " .d.ts files have zero relative .ts specifiers");
' "$PKG_DIR"

# (b) Verify LICENSE is present
if [ ! -f "$PKG_DIR/LICENSE" ]; then
  echo "FAIL (b): LICENSE missing from unpacked tarball" >&2
  exit 1
fi
echo "OK (b): LICENSE present"

# (c) Verify Node 24 runtime ESM import of hyper-redis works with zero @hyperts/* installed
cat > "$TMP_DIR/package.json" <<'EOF'
{
  "name": "verify-pack-consumer",
  "private": true,
  "type": "module"
}
EOF

(
  cd "$TMP_DIR"
  node --input-type=module --preserve-symlinks --conditions=default -e '
import { createClient, parseRedisUrl, keySlot, RedisClient, RedisCluster, RedisSentinelClient } from "hyper-redis";
const parsed = parseRedisUrl("redis://127.0.0.1:6379/0");
if (parsed.endpoint.kind !== "tcp" || parsed.endpoint.port !== 6379) {
  throw new Error("parseRedisUrl failed");
}
if (keySlot("{user}:1") !== keySlot("{user}:2")) {
  throw new Error("keySlot hash tag mismatch");
}
if (typeof createClient !== "function" || typeof RedisClient !== "function" || typeof RedisCluster !== "function" || typeof RedisSentinelClient !== "function") {
  throw new Error("missing core exports");
}
console.log("OK (c): Node ESM import of hyper-redis succeeded with zero @hyperts/* installed");
'
)

# (d) Verify tsc --module nodenext --moduleResolution nodenext --strict --skipLibCheck false --noEmit
# First: core Node consumer with @types/node linked
mkdir -p "$TMP_DIR/node_modules/@types"
ln -sfn "$REPO_ROOT/node_modules/@types/node" "$TMP_DIR/node_modules/@types/node"

cat > "$TMP_DIR/consumer-core.ts" <<'EOF'
import {
  createClient,
  createCluster,
  createSentinelClient,
  defineScript,
  decodeNullableString,
  type RedisClient,
  type LPosOptions,
} from 'hyper-redis'

const client: RedisClient = createClient({ host: '127.0.0.1', port: 6379 })
const script = defineScript({
  source: 'return redis.call("GET", KEYS[1])',
  access: 'read',
  decode: decodeNullableString,
})
const opts: LPosOptions = { rank: 1, count: 2, maxLen: 100 }
void client
void script
void opts
void createCluster
void createSentinelClient
EOF

cat > "$TMP_DIR/tsconfig.core.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2023",
    "lib": ["ES2023", "ESNext.Disposable"],
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "strict": true,
    "skipLibCheck": false,
    "noEmit": true,
    "types": ["node"]
  },
  "files": ["consumer-core.ts"]
}
EOF

(cd "$TMP_DIR" && "$REPO_ROOT/node_modules/.bin/tsc" -p tsconfig.core.json)
echo "OK (d1): tsc nodenext strict check passed for core entrypoint"

# Second: subpath consumer with @hyperts/{di,schema,threads} linked
mkdir -p "$TMP_DIR/node_modules/@hyperts"
for pkg in di schema threads; do
  ln -sfn "$REPO_ROOT/node_modules/@hyperts/$pkg" "$TMP_DIR/node_modules/@hyperts/$pkg"
done

cat > "$TMP_DIR/consumer-subpaths.ts" <<'EOF'
import { RedisModule, REDIS_CLIENT, REDIS_POOL } from 'hyper-redis/di'
import { typedStore, type TypedRedisStore } from 'hyper-redis/schema'
import {
  RedisRealmHandle,
  RedisSentinelRealmHandle,
  RedisClusterRealmHandle,
  type RealmRedisConfig,
  type RealmRedisSentinelConfig,
  type RealmRedisClusterConfig,
} from 'hyper-redis/realms'

void RedisModule
void REDIS_CLIENT
void REDIS_POOL
void typedStore
void RedisRealmHandle
void RedisSentinelRealmHandle
void RedisClusterRealmHandle
type _T1 = TypedRedisStore<string>
type _T2 = RealmRedisConfig
type _T3 = RealmRedisSentinelConfig
type _T4 = RealmRedisClusterConfig
EOF

cat > "$TMP_DIR/tsconfig.subpaths.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2023",
    "lib": ["ES2023", "ESNext.Disposable"],
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "allowImportingTsExtensions": true,
    "strict": true,
    "skipLibCheck": false,
    "noEmit": true,
    "types": ["node"]
  },
  "files": ["consumer-subpaths.ts"]
}
EOF

(cd "$TMP_DIR" && "$REPO_ROOT/node_modules/.bin/tsc" -p tsconfig.subpaths.json)
echo "OK (d2): tsc nodenext strict check passed for subpath entrypoints (di, schema, realms)"
