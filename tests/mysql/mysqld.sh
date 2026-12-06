#!/bin/sh
# A MySQL test server configured for binlog CDC as MySQL sources require (FULL row images and
# metadata, no partial JSON, no binlog compression, GTIDs; a short expiry for retention tests) with TLS required: its certificate comes from /certs, signed by the
# job's test CA. The mysql profile's servers and the ssh profile's ssh-mysql use it.
set -eu
install -d -o mysql -m 700 /tmp/tls
install -o mysql -m 600 /certs/server.key /tmp/tls/server.key
install -o mysql -m 644 /certs/server.crt /tmp/tls/server.crt
install -o mysql -m 644 /certs/ca.crt /tmp/tls/ca.crt
exec docker-entrypoint.sh mysqld \
  --server-id=1 \
  --log-bin=mysql-bin \
  --binlog-format=ROW \
  --binlog-row-image=FULL \
  --binlog-row-metadata=FULL \
  --binlog-row-value-options= \
  --binlog-transaction-compression=OFF \
  --gtid-mode=ON \
  --enforce-gtid-consistency=ON \
  --binlog-expire-logs-seconds=3600 \
  --require-secure-transport=ON \
  --ssl-ca=/tmp/tls/ca.crt \
  --ssl-cert=/tmp/tls/server.crt \
  --ssl-key=/tmp/tls/server.key
