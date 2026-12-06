#!/bin/sh
# The ssh-tunnel CI job's credentials, all throwaway, into $1: a client ed25519 key, a test CA,
# a server certificate for pg.test (not wrong.test) and one for mysql.test (not wrong-mysql.test).
# Nothing here is secret beyond the job.
set -eu
out=$1
mkdir -p "$out"
ssh-keygen -q -t ed25519 -N '' -C cdc-ci -f "$out/client"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=cdc-ci-ca \
  -keyout "$out/ca.key" -out "$out/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=pg.test \
  -keyout "$out/server.key" -out "$out/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:pg.test\n' > "$out/san.ext"
openssl x509 -req -in "$out/server.csr" -CA "$out/ca.crt" -CAkey "$out/ca.key" -CAcreateserial \
  -days 2 -extfile "$out/san.ext" -out "$out/server.crt" 2>/dev/null
# The MySQL tunnel target's certificate, for mysql.test only (not wrong-mysql.test), from the same CA.
mkdir -p "$out/mysql"
openssl req -newkey rsa:2048 -nodes -subj /CN=mysql.test \
  -keyout "$out/mysql/server.key" -out "$out/mysql/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:mysql.test\n' > "$out/mysql/san.ext"
openssl x509 -req -in "$out/mysql/server.csr" -CA "$out/ca.crt" -CAkey "$out/ca.key" -CAcreateserial \
  -days 2 -extfile "$out/mysql/san.ext" -out "$out/mysql/server.crt" 2>/dev/null
cp "$out/ca.crt" "$out/mysql/ca.crt"
chmod 644 "$out/mysql/server.key"
cp "$(dirname "$0")/sshd_config" "$out/sshd_config"
chmod 644 "$out/server.key" "$out/client.pub" "$out/sshd_config"
