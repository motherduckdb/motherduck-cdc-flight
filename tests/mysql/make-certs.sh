#!/bin/sh
# The mysql CI job's TLS material, all throwaway, into $1: a test CA and a server certificate for
# localhost and 127.0.0.1 (the published port), so clients verify the server (VERIFY_IDENTITY).
# Nothing here is secret beyond the job.
set -eu
out=$1
mkdir -p "$out"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=cdc-ci-mysql-ca \
  -keyout "$out/ca.key" -out "$out/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost \
  -keyout "$out/server.key" -out "$out/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > "$out/san.ext"
openssl x509 -req -in "$out/server.csr" -CA "$out/ca.crt" -CAkey "$out/ca.key" -CAcreateserial \
  -days 2 -extfile "$out/san.ext" -out "$out/server.crt" 2>/dev/null
chmod 644 "$out/server.key" "$out/ca.crt" "$out/server.crt"
