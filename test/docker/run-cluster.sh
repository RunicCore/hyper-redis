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
BASE_PORT="${REDIS_CLUSTER_BASE_PORT:-17001}"

PREFIX="hyper-redis-cluster-$$"
NET_NAME="${PREFIX}-net"

CONTAINERS=()
PORTS=()
for i in 0 1 2 3 4 5; do
  CONTAINERS+=("${PREFIX}-n${i}")
  PORTS+=("$((BASE_PORT + i))")
done

cleanup() {
  docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create "$NET_NAME" >/dev/null

for i in 0 1 2 3 4 5; do
  docker run -d --rm \
    --name "${CONTAINERS[$i]}" \
    --network "$NET_NAME" \
    -p "127.0.0.1:${PORTS[$i]}:6379" \
    "$REDIS_IMAGE" \
    redis-server \
      --port 6379 \
      --cluster-enabled yes \
      --cluster-config-file nodes.conf \
      --cluster-node-timeout 5000 \
      --appendonly no \
      --save "" >/dev/null
done

IPS=()
for i in 0 1 2 3 4 5; do
  name="${CONTAINERS[$i]}"
  READY=0
  for _ in $(seq 1 40); do
    if docker exec "$name" redis-cli ping 2>/dev/null | grep -q "PONG"; then
      READY=1
      break
    fi
    sleep 0.25
  done
  if [ "$READY" -ne 1 ]; then
    echo "Timed out waiting for cluster node $name" >&2
    exit 1
  fi
  ip="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name")"
  IPS+=("$ip")
done

docker exec "${CONTAINERS[0]}" redis-cli --cluster create \
  "${IPS[0]}:6379" \
  "${IPS[1]}:6379" \
  "${IPS[2]}:6379" \
  "${IPS[3]}:6379" \
  "${IPS[4]}:6379" \
  "${IPS[5]}:6379" \
  --cluster-replicas 1 \
  --cluster-yes >/dev/null

CLUSTER_OK=0
for _ in $(seq 1 80); do
  ALL_OK=1
  for i in 0 1 2 3 4 5; do
    if ! docker exec "${CONTAINERS[$i]}" redis-cli cluster info 2>/dev/null | grep -q "cluster_state:ok"; then
      ALL_OK=0
      break
    fi
  done
  if [ "$ALL_OK" -eq 1 ]; then
    ONLINE_COUNT="$(docker exec "${CONTAINERS[0]}" redis-cli --raw cluster shards 2>/dev/null | grep -cx 'online' || true)"
    SLAVE_COUNT="$(docker exec "${CONTAINERS[0]}" redis-cli cluster nodes 2>/dev/null | grep -c 'slave' || true)"
    if [ "$SLAVE_COUNT" -ge 3 ] && [ "$ONLINE_COUNT" -ge 6 ]; then
      CLUSTER_OK=1
      break
    fi
  fi
  sleep 0.25
done

if [ "$CLUSTER_OK" -ne 1 ]; then
  echo "Timed out waiting for cluster_state:ok on all 6 nodes" >&2
  docker exec "${CONTAINERS[0]}" redis-cli cluster info >&2 || true
  exit 1
fi

NAT_ENTRIES=()
for i in 0 1 2 3 4 5; do
  NAT_ENTRIES+=("\"${IPS[$i]}:6379\":{\"host\":\"127.0.0.1\",\"port\":${PORTS[$i]}}")
done

REDIS_CLUSTER_NAT_MAP="{"
for i in 0 1 2 3 4 5; do
  if [ "$i" -gt 0 ]; then
    REDIS_CLUSTER_NAT_MAP="${REDIS_CLUSTER_NAT_MAP},"
  fi
  REDIS_CLUSTER_NAT_MAP="${REDIS_CLUSTER_NAT_MAP}${NAT_ENTRIES[$i]}"
done
REDIS_CLUSTER_NAT_MAP="${REDIS_CLUSTER_NAT_MAP}}"

export REDIS_CLUSTER_ROOTS="127.0.0.1:${PORTS[0]},127.0.0.1:${PORTS[1]},127.0.0.1:${PORTS[2]}"
export REDIS_CLUSTER_NAT_MAP

if [ -n "$NATIVE_BIN" ]; then
  "$NATIVE_BIN"
else
  node --test "$REPO_ROOT/test/integration/cluster.test.ts"
fi
