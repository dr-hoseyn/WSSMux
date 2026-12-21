#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
mkdir -p pki
cd pki
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=TestRoot -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -keyout root.key -out root.pem
openssl x509 -in root.pem -outform DER -out root.der
echo 'subjectAltName=DNS:test.local' > extensions
for name in valid renewed expired; do
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=test.local -keyout "$name.key" -out "$name.csr"
  if [ "$name" = expired ]; then
    touch index
    echo 01 > serial
    printf '%s\n' '[ca]' 'default_ca=lab' '[lab]' 'database=index' 'serial=serial' 'new_certs_dir=.' 'default_md=sha256' 'policy=subject' '[subject]' 'commonName=supplied' > ca.cnf
    openssl ca -batch -config ca.cnf -cert root.pem -keyfile root.key -in expired.csr -startdate 200101000000Z -enddate 210101000000Z -extfile extensions -out expired.pem
    openssl x509 -in expired.pem -outform DER -out expired.der
  else
    openssl x509 -req -in "$name.csr" -CA root.pem -CAkey root.key -CAcreateserial -days 1 -extfile extensions -outform DER -out "$name.der"
  fi
  openssl pkcs8 -topk8 -nocrypt -in "$name.key" -outform DER -out "$name-key.der"
done
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=WrongRoot -addext basicConstraints=critical,CA:TRUE -keyout wrong.key -outform DER -out wrong.der
