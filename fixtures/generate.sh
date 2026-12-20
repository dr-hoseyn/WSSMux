#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
mkdir -p pki
cd pki
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=TestRoot -addext basicConstraints=critical,CA:TRUE -keyout root.key -out root.pem
openssl x509 -in root.pem -outform DER -out root.der
echo 'subjectAltName=DNS:test.local' > extensions
for name in valid renewed expired; do
  days=1
  if [ "$name" = expired ]; then days=-1; fi
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=test.local -keyout "$name.key" -out "$name.csr"
  openssl x509 -req -in "$name.csr" -CA root.pem -CAkey root.key -CAcreateserial -days "$days" -extfile extensions -outform DER -out "$name.der"
  openssl pkcs8 -topk8 -nocrypt -in "$name.key" -outform DER -out "$name-key.der"
done
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=WrongRoot -addext basicConstraints=critical,CA:TRUE -keyout wrong.key -outform DER -out wrong.der
