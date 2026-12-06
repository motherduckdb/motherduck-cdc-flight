#!/bin/sh
# The ssh-tunnel CI job's bastion (compose profile `ssh`): OpenSSH from Alpine, the documented
# sshd_config, and the test key in authorized_keys with the documented restrictions.
set -eu
apk add --no-cache -q openssh-server=9.9_p2-r1  # pinned: the tested OpenSSH
adduser -D -s /sbin/nologin cdc_tunnel
sed -i 's/^cdc_tunnel:!/cdc_tunnel:*/' /etc/shadow  # no password, but not locked
mkdir -p /home/cdc_tunnel/.ssh
printf 'restrict,port-forwarding,permitopen="pg.test:5432",permitopen="wrong.test:5432",permitopen="mysql.test:3306",permitopen="wrong-mysql.test:3306" %s\n' \
  "$(cat /keys/client.pub)" > /home/cdc_tunnel/.ssh/authorized_keys
chown -R cdc_tunnel /home/cdc_tunnel/.ssh
chmod 700 /home/cdc_tunnel/.ssh
chmod 600 /home/cdc_tunnel/.ssh/authorized_keys
ssh-keygen -q -A
cp /keys/sshd_config /etc/ssh/sshd_config
exec /usr/sbin/sshd -D -e
