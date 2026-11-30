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
REDIS_TLS_HOST="${REDIS_TLS_HOST:-localhost}"
REDIS_PLAIN_PORT="${REDIS_PLAIN_PORT:-16381}"
REDIS_MTLS_PORT="${REDIS_MTLS_PORT:-16382}"
REDIS_WRONGHOST_PORT="${REDIS_WRONGHOST_PORT:-16383}"
REDIS_UNTRUSTED_PORT="${REDIS_UNTRUSTED_PORT:-16384}"
REDIS_EXPIRED_PORT="${REDIS_EXPIRED_PORT:-16385}"

PREFIX="hyper-redis-tls-$$"
C_PLAIN="${PREFIX}-plain"
C_MTLS="${PREFIX}-mtls"
C_WRONGHOST="${PREFIX}-wronghost"
C_UNTRUSTED="${PREFIX}-untrusted"
C_EXPIRED="${PREFIX}-expired"

TMP_DIR="$(mktemp -d)"
chmod 755 "$TMP_DIR"
mkdir -p "$TMP_DIR/certs"

cleanup() {
  docker rm -f "$C_PLAIN" "$C_MTLS" "$C_WRONGHOST" "$C_UNTRUSTED" "$C_EXPIRED" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

"$SCRIPT_DIR/gen-certs.sh" "$TMP_DIR/certs"

# 1. Plaintext-only
docker run -d --rm \
  --name "$C_PLAIN" \
  -p "127.0.0.1:${REDIS_PLAIN_PORT}:6379" \
  "$REDIS_IMAGE" \
  redis-server --port 6379 --save "" --appendonly no >/dev/null

# 2. Valid TLS + mTLS required
docker run -d --rm \
  --name "$C_MTLS" \
  -p "127.0.0.1:${REDIS_MTLS_PORT}:6379" \
  -v "$TMP_DIR/certs:/certs:ro" \
  "$REDIS_IMAGE" \
  redis-server \
    --port 0 \
    --tls-port 6379 \
    --tls-cert-file /certs/server-valid.crt \
    --tls-key-file /certs/server-valid.key \
    --tls-ca-cert-file /certs/ca.crt \
    --tls-auth-clients yes \
    --save "" --appendonly no >/dev/null

# 3. Wrong-host cert (signed by valid CA)
docker run -d --rm \
  --name "$C_WRONGHOST" \
  -p "127.0.0.1:${REDIS_WRONGHOST_PORT}:6379" \
  -v "$TMP_DIR/certs:/certs:ro" \
  "$REDIS_IMAGE" \
  redis-server \
    --port 0 \
    --tls-port 6379 \
    --tls-cert-file /certs/server-wronghost.crt \
    --tls-key-file /certs/server-wronghost.key \
    --tls-ca-cert-file /certs/ca.crt \
    --tls-auth-clients no \
    --save "" --appendonly no >/dev/null

# 4. Untrusted-CA cert
docker run -d --rm \
  --name "$C_UNTRUSTED" \
  -p "127.0.0.1:${REDIS_UNTRUSTED_PORT}:6379" \
  -v "$TMP_DIR/certs:/certs:ro" \
  "$REDIS_IMAGE" \
  redis-server \
    --port 0 \
    --tls-port 6379 \
    --tls-cert-file /certs/server-untrusted.crt \
    --tls-key-file /certs/server-untrusted.key \
    --tls-ca-cert-file /certs/untrusted-ca.crt \
    --tls-auth-clients no \
    --save "" --appendonly no >/dev/null

# 5. Expired cert (signed by valid CA, backdated)
docker run -d --rm \
  --name "$C_EXPIRED" \
  -p "127.0.0.1:${REDIS_EXPIRED_PORT}:6379" \
  -v "$TMP_DIR/certs:/certs:ro" \
  "$REDIS_IMAGE" \
  redis-server \
    --port 0 \
    --tls-port 6379 \
    --tls-cert-file /certs/server-expired.crt \
    --tls-key-file /certs/server-expired.key \
    --tls-ca-cert-file /certs/ca.crt \
    --tls-auth-clients no \
    --save "" --appendonly no >/dev/null

wait_plain() {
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

wait_tls_mtls() {
  local name="$1"
  for _ in $(seq 1 40); do
    if docker exec "$name" redis-cli --tls --cacert /certs/ca.crt --cert /certs/client.crt --key /certs/client.key ping 2>/dev/null | grep -q "PONG"; then
      return 0
    fi
    sleep 0.25
  done
  echo "Timed out waiting for $name" >&2
  return 1
}

wait_tls_insecure() {
  local name="$1"
  for _ in $(seq 1 40); do
    if docker exec "$name" redis-cli --tls --insecure ping 2>/dev/null | grep -q "PONG"; then
      return 0
    fi
    sleep 0.25
  done
  echo "Timed out waiting for $name" >&2
  return 1
}

wait_plain "$C_PLAIN"
wait_tls_mtls "$C_MTLS"
wait_tls_insecure "$C_WRONGHOST"
wait_tls_insecure "$C_UNTRUSTED"
wait_tls_insecure "$C_EXPIRED"

export REDIS_TLS_HOST
export REDIS_PLAIN_PORT
export REDIS_MTLS_PORT
export REDIS_WRONGHOST_PORT
export REDIS_UNTRUSTED_PORT
export REDIS_EXPIRED_PORT
export REDIS_CA_FILE="$TMP_DIR/certs/ca.crt"
export REDIS_CLIENT_CERT_FILE="$TMP_DIR/certs/client.crt"
export REDIS_CLIENT_KEY_FILE="$TMP_DIR/certs/client.key"

if [ -n "$NATIVE_BIN" ]; then
  "$NATIVE_BIN"
else
  node --test "$REPO_ROOT/test/integration/tls-matrix.test.ts"
fi
