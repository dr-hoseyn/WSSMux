#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
case "${1-}" in
  "") output=lab-pki; set -- -days 2 ;;
  --refresh-rust)
    output=pki
    set -- -not_before 20190101000000Z -not_after 20500101000000Z ;;
  *) echo "Usage: $0 [--refresh-rust]" >&2; exit 1 ;;
esac
mkdir -p "$output"
output=$(cd "$output" && pwd)
stage=$(mktemp -d)
trap 'rm -rf "$stage"' 0
cd "$stage"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes "$@" -subj /CN=WSSMux-Test-Root -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -keyout root.key -out root.pem
openssl x509 -in root.pem -outform DER -out root.der
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes "$@" -subj /CN=WSSMux-Wrong-Test-Root -addext basicConstraints=critical,CA:TRUE -keyout wrong.key -outform DER -out wrong.der
case "$output" in
  */pki) set -- -not_before 20200101000000Z -not_after 20490101000000Z ;;
  *) set -- -days 1 ;;
esac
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
    openssl x509 -req -in "$name.csr" -CA root.pem -CAkey root.key -CAcreateserial "$@" -extfile extensions -outform DER -out "$name.der"
  fi
  openssl pkcs8 -topk8 -nocrypt -in "$name.key" -outform DER -out "$name-key.der"
done
cp root.der root.pem valid.der valid.key valid-key.der renewed.der renewed-key.der expired.der expired-key.der wrong.der "$output/"
