#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 1 ]; then
  echo "Usage: $0 <output-dir>" >&2
  exit 1
fi

OUT_DIR="$1"
mkdir -p "$OUT_DIR"

WORK_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

# 1. Valid Root CA
openssl genrsa -out "$OUT_DIR/ca.key" 2048 2>/dev/null
openssl req -x509 -new -nodes \
  -key "$OUT_DIR/ca.key" \
  -sha256 -days 365 \
  -subj "/CN=hyper-redis-test-ca" \
  -out "$OUT_DIR/ca.crt" 2>/dev/null

# 2. Separate Untrusted CA
openssl genrsa -out "$OUT_DIR/untrusted-ca.key" 2048 2>/dev/null
openssl req -x509 -new -nodes \
  -key "$OUT_DIR/untrusted-ca.key" \
  -sha256 -days 365 \
  -subj "/CN=hyper-redis-untrusted-ca" \
  -out "$OUT_DIR/untrusted-ca.crt" 2>/dev/null

# Extension configs
cat > "$WORK_DIR/ext-valid.cnf" <<'EOF'
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
EOF

cat > "$WORK_DIR/ext-wronghost.cnf" <<'EOF'
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:wrong.example.test
EOF

cat > "$WORK_DIR/ext-client.cnf" <<'EOF'
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth
EOF

# 3. Valid server cert (SAN=localhost, 127.0.0.1)
openssl genrsa -out "$OUT_DIR/server-valid.key" 2048 2>/dev/null
openssl req -new -key "$OUT_DIR/server-valid.key" \
  -subj "/CN=localhost" \
  -out "$WORK_DIR/server-valid.csr" 2>/dev/null
openssl x509 -req \
  -in "$WORK_DIR/server-valid.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/server-valid.crt" \
  -days 365 -sha256 \
  -extfile "$WORK_DIR/ext-valid.cnf" 2>/dev/null

# 4. Wrong-host server cert (SAN=wrong.example.test, signed by valid CA)
openssl genrsa -out "$OUT_DIR/server-wronghost.key" 2048 2>/dev/null
openssl req -new -key "$OUT_DIR/server-wronghost.key" \
  -subj "/CN=wrong.example.test" \
  -out "$WORK_DIR/server-wronghost.csr" 2>/dev/null
openssl x509 -req \
  -in "$WORK_DIR/server-wronghost.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/server-wronghost.crt" \
  -days 365 -sha256 \
  -extfile "$WORK_DIR/ext-wronghost.cnf" 2>/dev/null

# 5. Untrusted-CA server cert (SAN=localhost, 127.0.0.1, signed by untrusted CA)
openssl genrsa -out "$OUT_DIR/server-untrusted.key" 2048 2>/dev/null
openssl req -new -key "$OUT_DIR/server-untrusted.key" \
  -subj "/CN=localhost" \
  -out "$WORK_DIR/server-untrusted.csr" 2>/dev/null
openssl x509 -req \
  -in "$WORK_DIR/server-untrusted.csr" \
  -CA "$OUT_DIR/untrusted-ca.crt" \
  -CAkey "$OUT_DIR/untrusted-ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/server-untrusted.crt" \
  -days 365 -sha256 \
  -extfile "$WORK_DIR/ext-valid.cnf" 2>/dev/null

# 6. Expired server cert (SAN=localhost, 127.0.0.1, backdated 2020-01-01..2020-01-02)
mkdir -p "$WORK_DIR/ca-db/newcerts"
: > "$WORK_DIR/ca-db/index.txt"
echo "1000" > "$WORK_DIR/ca-db/serial"

cat > "$WORK_DIR/ca.cnf" <<EOF
[ ca ]
default_ca = CA_default

[ CA_default ]
dir               = $WORK_DIR/ca-db
database          = \$dir/index.txt
new_certs_dir     = \$dir/newcerts
serial            = \$dir/serial
certificate       = $OUT_DIR/ca.crt
private_key       = $OUT_DIR/ca.key
default_md        = sha256
policy            = policy_loose
x509_extensions   = v3_expired
unique_subject    = no

[ policy_loose ]
commonName = supplied

[ v3_expired ]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
EOF

openssl genrsa -out "$OUT_DIR/server-expired.key" 2048 2>/dev/null
openssl req -new -key "$OUT_DIR/server-expired.key" \
  -subj "/CN=localhost" \
  -out "$WORK_DIR/server-expired.csr" 2>/dev/null
openssl ca -batch \
  -config "$WORK_DIR/ca.cnf" \
  -startdate 20200101000000Z \
  -enddate 20200102000000Z \
  -in "$WORK_DIR/server-expired.csr" \
  -out "$OUT_DIR/server-expired.crt" 2>/dev/null

# 7. Client mTLS cert (signed by valid CA)
openssl genrsa -out "$OUT_DIR/client.key" 2048 2>/dev/null
openssl req -new -key "$OUT_DIR/client.key" \
  -subj "/CN=hyper-redis-client" \
  -out "$WORK_DIR/client.csr" 2>/dev/null
openssl x509 -req \
  -in "$WORK_DIR/client.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/client.crt" \
  -days 365 -sha256 \
  -extfile "$WORK_DIR/ext-client.cnf" 2>/dev/null

# Make readable by non-root redis user inside Docker containers
chmod 644 "$OUT_DIR"/*.crt "$OUT_DIR"/*.key
rm -f "$OUT_DIR"/*.srl
