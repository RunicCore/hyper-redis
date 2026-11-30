#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

NATIVE_BIN=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --native)
      if [ "$#" -lt 2 ]; then
        echo "Missing argument for --native" >&2
        exit 1
      fi
      NATIVE_BIN="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

REDIS_IMAGE="${REDIS_IMAGE:-redis:7.4-alpine}"
MASTER_NAME="${REDIS_SENTINEL_MASTER_NAME:-mymaster}"
NODE0_PORT="${REDIS_SENTINEL_NODE0_PORT:-16390}"
NODE1_PORT="${REDIS_SENTINEL_NODE1_PORT:-16391}"
NODE2_PORT="${REDIS_SENTINEL_NODE2_PORT:-16392}"
SENT1_PORT="${REDIS_SENTINEL_PORT1:-26379}"
SENT2_PORT="${REDIS_SENTINEL_PORT2:-26380}"
SENT3_PORT="${REDIS_SENTINEL_PORT3:-26381}"

PREFIX="hyper-redis-sent-$$"
NET_NAME="${PREFIX}-net"
C_N0="${PREFIX}-node0"
C_N1="${PREFIX}-node1"
C_N2="${PREFIX}-node2"
C_S1="${PREFIX}-s1"
C_S2="${PREFIX}-s2"
C_S3="${PREFIX}-s3"

TMP_DIR="$(mktemp -d)"
chmod 755 "$TMP_DIR"

cleanup() {
  docker rm -f "$C_S1" "$C_S2" "$C_S3" "$C_N0" "$C_N1" "$C_N2" >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

docker network create "$NET_NAME" >/dev/null

# Start initial master
docker run -d --rm \
  --name "$C_N0" \
  --network "$NET_NAME" \
  -p "127.0.0.1:${NODE0_PORT}:6379" \
  "$REDIS_IMAGE" \
  redis-server --port 6379 --save "" --appendonly no >/dev/null

wait_node() {
  local name="$1"
  for _ in $(seq 1 40); do
    if docker exec "$name" redis-cli ping 2>/dev/null | grep -q "PONG"; then
      return 0
    fi
    sleep 0.25
  done
  echo "Timed out waiting for $name" >&2
  return 1
}

wait_node "$C_N0"
IP_N0="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$C_N0")"

# Start 2 replicas
docker run -d --rm \
  --name "$C_N1" \
  --network "$NET_NAME" \
  -p "127.0.0.1:${NODE1_PORT}:6379" \
  "$REDIS_IMAGE" \
  redis-server --port 6379 --replicaof "$IP_N0" 6379 --save "" --appendonly no >/dev/null

docker run -d --rm \
  --name "$C_N2" \
  --network "$NET_NAME" \
  -p "127.0.0.1:${NODE2_PORT}:6379" \
  "$REDIS_IMAGE" \
  redis-server --port 6379 --replicaof "$IP_N0" 6379 --save "" --appendonly no >/dev/null

wait_node "$C_N1"
wait_node "$C_N2"

IP_N1="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$C_N1")"
IP_N2="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$C_N2")"

# Wait for both replicas to connect to master
for rep in "$C_N1" "$C_N2"; do
  REP_OK=0
  for _ in $(seq 1 40); do
    if docker exec "$rep" redis-cli info replication 2>/dev/null | grep -q "master_link_status:up"; then
      REP_OK=1
      break
    fi
    sleep 0.25
  done
  if [ "$REP_OK" -ne 1 ]; then
    echo "Timed out waiting for replica $rep sync" >&2
    exit 1
  fi
done

# Start 3 Sentinels (writable config directory per Sentinel)
start_sentinel() {
  local name="$1"
  local host_port="$2"
  local dir="$TMP_DIR/$name"
  mkdir -p "$dir"
  chmod 777 "$dir"
  cat > "$dir/sentinel.conf" <<EOF
port 26379
sentinel monitor ${MASTER_NAME} ${IP_N0} 6379 2
sentinel down-after-milliseconds ${MASTER_NAME} 2000
sentinel failover-timeout ${MASTER_NAME} 5000
sentinel parallel-syncs ${MASTER_NAME} 1
EOF
  chmod 666 "$dir/sentinel.conf"

  docker run -d --rm \
    --name "$name" \
    --network "$NET_NAME" \
    -p "127.0.0.1:${host_port}:26379" \
    -v "$dir:/etc/redis" \
    "$REDIS_IMAGE" \
    redis-sentinel /etc/redis/sentinel.conf >/dev/null
}

start_sentinel "$C_S1" "$SENT1_PORT"
start_sentinel "$C_S2" "$SENT2_PORT"
start_sentinel "$C_S3" "$SENT3_PORT"

# Wait for Sentinel quorum (num-other-sentinels >= 2) and replicas (num-slaves >= 2)
QUORUM_OK=0
for _ in $(seq 1 80); do
  OUT="$(docker exec "$C_S1" redis-cli -p 26379 --raw SENTINEL masters 2>/dev/null || true)"
  OTHER_SENT="$(printf '%s\n' "$OUT" | awk '/^num-other-sentinels$/{getline; print; exit}')"
  NUM_SLAVES="$(printf '%s\n' "$OUT" | awk '/^num-slaves$/{getline; print; exit}')"
  if [ -n "$OTHER_SENT" ] && [ -n "$NUM_SLAVES" ] && [ "$OTHER_SENT" -ge 2 ] && [ "$NUM_SLAVES" -ge 2 ]; then
    QUORUM_OK=1
    break
  fi
  sleep 0.25
done

if [ "$QUORUM_OK" -ne 1 ]; then
  echo "Timed out waiting for Sentinel quorum and replicas" >&2
  docker exec "$C_S1" redis-cli -p 26379 SENTINEL masters >&2 || true
  exit 1
fi

REDIS_SENTINEL_NAT_MAP="{\"${IP_N0}:6379\":{\"host\":\"127.0.0.1\",\"port\":${NODE0_PORT}},\"${IP_N1}:6379\":{\"host\":\"127.0.0.1\",\"port\":${NODE1_PORT}},\"${IP_N2}:6379\":{\"host\":\"127.0.0.1\",\"port\":${NODE2_PORT}}}"

export REDIS_SENTINEL_HOST="127.0.0.1"
export REDIS_SENTINEL_PORTS="${SENT1_PORT},${SENT2_PORT},${SENT3_PORT}"
export REDIS_SENTINEL_MASTER_NAME="$MASTER_NAME"
export REDIS_SENTINEL_NAT_MAP

if [ -n "$NATIVE_BIN" ]; then
  "$NATIVE_BIN"
else
  node --test "$REPO_ROOT/test/integration/sentinel.test.ts"
fi
