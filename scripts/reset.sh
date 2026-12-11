#!/usr/bin/env bash
# Stop every etcd started by cluster.sh and delete all data.
DIR=${PERC_DIR:-/tmp/perc}
pkill -x etcd 2>/dev/null || true
sleep 0.5
rm -rf "$DIR"
echo "reset $DIR"
