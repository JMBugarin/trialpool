#!/bin/sh
# Regenerate the TLS fixtures of tests/unit/test_kube.py (OpenSSL 3 or later).
# They are test-only: a CA, a server certificate for 127.0.0.1 and two client
# certificates, valid for 100 years, plus client-a's key encrypted with the
# password "fixture".
set -eu
cd "$(dirname "$0")"
days=36500
key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1"; }

key ca.key
openssl req -x509 -new -key ca.key -sha256 -days "$days" -subj "/CN=Trialpool test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" -out ca.pem

leaf() { # name subject extensions
  key "$1.key"
  openssl req -new -key "$1.key" -subj "$2" -out "$1.csr"
  printf '%s\n' "basicConstraints=critical,CA:FALSE" "keyUsage=critical,digitalSignature" \
    "subjectKeyIdentifier=hash" "authorityKeyIdentifier=keyid:always" "$3" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -sha256 \
    -days "$days" -extfile "$1.ext" -out "$1.pem"
  rm "$1.csr" "$1.ext"
}
leaf server "/CN=127.0.0.1" "extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,DNS:localhost"
leaf client-a "/CN=client-a" "extendedKeyUsage=clientAuth"
leaf client-b "/CN=client-b" "extendedKeyUsage=clientAuth"
openssl pkey -in client-a.key -aes256 -passout pass:fixture -out client-a-encrypted.key
rm -f ca.key ca.srl
