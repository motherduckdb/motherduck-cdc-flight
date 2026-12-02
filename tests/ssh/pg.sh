#!/bin/sh
# The ssh-tunnel CI job's database: PostgreSQL 16 with TLS, its certificate for pg.test only
# (signed by the job's test CA), reachable only on the compose network.
set -eu
install -o postgres -m 600 /certs/server.key /tmp/server.key
install -o postgres -m 644 /certs/server.crt /tmp/server.crt
exec docker-entrypoint.sh postgres -c wal_level=logical -c ssl=on \
  -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key
