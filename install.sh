#!/bin/bash

set -eux

service time-series stop || true

useradd --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin time-series || true

mkdir -p /opt/time-series/bin
cp target/release/time-series /opt/time-series/bin/

mkdir -p /opt/time-series/data
chown time-series /opt/time-series/data
cp config.json /opt/time-series/

mkdir -p /var/log/time-series
chown time-series /var/log/time-series

cp logrotate/time-series /etc/logrotate.d/

cp systemd/time-series.service /lib/systemd/system/
systemctl daemon-reload
systemctl enable time-series
service time-series start
