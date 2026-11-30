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
REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-16379}"
REDIS_TLS_PORT="${REDIS_TLS_PORT:-16380}"
REDIS_PASSWORD="${REDIS_PASSWORD:-testpass}"
REDIS_ACL_USER="${REDIS_ACL_USER:-appuser}"
REDIS_ACL_PASS="${REDIS_ACL_PASS:-apppass}"

CONTAINER_NAME="hyper-redis-standalone-$$"
TMP_DIR="$(mktemp -d)"
chmod 755 "$TMP_DIR"
mkdir -p "$TMP_DIR/certs" "$TMP_DIR/sock"
chmod 777 "$TMP_DIR/sock"

cleanup() {
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

"$SCRIPT_DIR/gen-certs.sh" "$TMP_DIR/certs"

cat > "$TMP_DIR/users.acl" <<EOF
user default on >${REDIS_PASSWORD} ~* &* +@all
user ${REDIS_ACL_USER} on >${REDIS_ACL_PASS} ~* &* +@all
EOF
chmod 644 "$TMP_DIR/users.acl"

docker run -d --rm \
  --name "$CONTAINER_NAME" \
  -p "127.0.0.1:${REDIS_PORT}:6379" \
  -p "127.0.0.1:${REDIS_TLS_PORT}:6380" \
  -v "$TMP_DIR/certs:/certs:ro" \
  -v "$TMP_DIR/sock:/sock" \
  -v "$TMP_DIR/users.acl:/etc/redis/users.acl:ro" \
  "$REDIS_IMAGE" \
  redis-server \
    --port 6379 \
    --tls-port 6380 \
    --tls-cert-file /certs/server-valid.crt \
    --tls-key-file /certs/server-valid.key \
    --tls-ca-cert-file /certs/ca.crt \
    --tls-auth-clients optional \
    --unixsocket /sock/redis.sock \
    --unixsocketperm 777 \
    --aclfile /etc/redis/users.acl \
    --save "" \
    --appendonly no >/dev/null

READY=0
for _ in $(seq 1 40); do
  if docker exec "$CONTAINER_NAME" redis-cli -a "$REDIS_PASSWORD" ping 2>/dev/null | grep -q "PONG"; then
    if [ -S "$TMP_DIR/sock/redis.sock" ]; then
      READY=1
      break
    fi
  fi
  sleep 0.25
done

if [ "$READY" -ne 1 ]; then
  echo "Timed out waiting for standalone Redis container" >&2
  docker logs "$CONTAINER_NAME" >&2 || true
  exit 1
fi

export REDIS_HOST
export REDIS_PORT
export REDIS_TLS_PORT
export REDIS_UNIX_SOCKET="$TMP_DIR/sock/redis.sock"
export REDIS_PASSWORD
export REDIS_ACL_USER
export REDIS_ACL_PASS
export REDIS_CA_FILE="$TMP_DIR/certs/ca.crt"
export REDIS_CLIENT_CERT_FILE="$TMP_DIR/certs/client.crt"
export REDIS_CLIENT_KEY_FILE="$TMP_DIR/certs/client.key"

if [ -n "$NATIVE_BIN" ]; then
  "$NATIVE_BIN"
else
  node --test "$REPO_ROOT/test/integration/standalone.test.ts"
fi
