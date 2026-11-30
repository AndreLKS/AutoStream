#!/usr/bin/env bash
set -euo pipefail

# AutoStream mTLS PKI Generator (RNF-01 / ISO/SAE 21434)
# Generates Root CA, EMQX server cert, API Gateway client cert, and N per-VIN vehicle client certs.
# Prefers the high-speed Go certgen tool (500 ECDSA P-256 certs in <1s) with OpenSSL fallback.

OUT_DIR="${1:-certs}"
VEHICLE_COUNT="${2:-500}"
MODE="${3:-auto}" # auto | go | openssl

if [[ "$MODE" == "go" ]] || { [[ "$MODE" == "auto" ]] && command -v go >/dev/null 2>&1; }; then
  echo "[PKI] Generating mTLS PKI via Go certgen (${VEHICLE_COUNT} vehicles -> ${OUT_DIR})..."
  go run ./cmd/certgen -out "${OUT_DIR}" -vehicles "${VEHICLE_COUNT}"
  exit 0
fi

echo "[PKI] Generating mTLS PKI via OpenSSL (${VEHICLE_COUNT} vehicles -> ${OUT_DIR})..."
mkdir -p "${OUT_DIR}/vehicles" "${OUT_DIR}/rogue"

# 1. Root CA (ECDSA P-256)
openssl ecparam -name prime256v1 -genkey -noout -out "${OUT_DIR}/ca.key"
openssl req -x509 -new -nodes -key "${OUT_DIR}/ca.key" -sha256 -days 1825 \
  -subj "/C=BR/O=AutoStream OEM PKI/CN=AutoStream Automotive Root CA" \
  -out "${OUT_DIR}/ca.pem"

# 2. EMQX Server Certificate with SANs
cat > "${OUT_DIR}/emqx-ext.cnf" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:emqx,DNS:localhost,DNS:emqx.autostream.local,IP:127.0.0.1
EOF

openssl ecparam -name prime256v1 -genkey -noout -out "${OUT_DIR}/emqx.key"
openssl req -new -key "${OUT_DIR}/emqx.key" \
  -subj "/C=BR/O=AutoStream Cloud Broker/CN=emqx" \
  -out "${OUT_DIR}/emqx.csr"
openssl x509 -req -in "${OUT_DIR}/emqx.csr" -CA "${OUT_DIR}/ca.pem" -CAkey "${OUT_DIR}/ca.key" \
  -CAcreateserial -out "${OUT_DIR}/emqx.pem" -days 365 -sha256 -extfile "${OUT_DIR}/emqx-ext.cnf"

# 3. API Gateway Service Certificate
cat > "${OUT_DIR}/client-ext.cnf" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF

openssl ecparam -name prime256v1 -genkey -noout -out "${OUT_DIR}/api-gateway.key"
openssl req -new -key "${OUT_DIR}/api-gateway.key" \
  -subj "/C=BR/O=AutoStream Cloud Services/CN=autostream-api-gateway" \
  -out "${OUT_DIR}/api-gateway.csr"
openssl x509 -req -in "${OUT_DIR}/api-gateway.csr" -CA "${OUT_DIR}/ca.pem" -CAkey "${OUT_DIR}/ca.key" \
  -CAcreateserial -out "${OUT_DIR}/api-gateway.pem" -days 365 -sha256 -extfile "${OUT_DIR}/client-ext.cnf"

# 4. Per-VIN Vehicle Client Certificates
VINS_JSON=""
for i in $(seq 1 "${VEHICLE_COUNT}"); do
  VIN=$(printf "1ATSM2026EV%06d" "${i}")
  openssl ecparam -name prime256v1 -genkey -noout -out "${OUT_DIR}/vehicles/${VIN}.key"
  openssl req -new -key "${OUT_DIR}/vehicles/${VIN}.key" \
    -subj "/C=BR/O=AutoStream Connected Fleet/CN=${VIN}" \
    -out "${OUT_DIR}/vehicles/${VIN}.csr"
  openssl x509 -req -in "${OUT_DIR}/vehicles/${VIN}.csr" -CA "${OUT_DIR}/ca.pem" -CAkey "${OUT_DIR}/ca.key" \
    -CAcreateserial -out "${OUT_DIR}/vehicles/${VIN}.pem" -days 365 -sha256 -extfile "${OUT_DIR}/client-ext.cnf" 2>/dev/null
  rm -f "${OUT_DIR}/vehicles/${VIN}.csr"
  if [[ -n "${VINS_JSON}" ]]; then VINS_JSON="${VINS_JSON},"; fi
  VINS_JSON="${VINS_JSON}\"${VIN}\""
done

cat > "${OUT_DIR}/vehicles/manifest.json" <<EOF
{
  "generated_at": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")",
  "count": ${VEHICLE_COUNT},
  "ca_file": "ca.pem",
  "vins": [${VINS_JSON}]
}
EOF

rm -f "${OUT_DIR}"/*.csr "${OUT_DIR}"/*.cnf "${OUT_DIR}"/*.srl
chmod 644 "${OUT_DIR}"/*.key "${OUT_DIR}"/vehicles/*.key
echo "[PKI] Done. Generated ${VEHICLE_COUNT} vehicle certificates in ${OUT_DIR}."
