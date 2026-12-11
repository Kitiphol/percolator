#!/usr/bin/env bash
# scripts/node.sh kill S I | start S I | leader S N   (shard S, node I; N = nodes per shard)
DIR=${PERC_DIR:-/tmp/perc}
case $1 in
  kill)  kill -9 "$(cat $DIR/s$2n$3.pid)" 2>/dev/null; echo "killed s$2n$3" ;;
  start) nohup $(cat $DIR/s$2n$3.cmd) >> "$DIR/s$2n$3.log" 2>&1 & echo $! > "$DIR/s$2n$3.pid"; echo "started s$2n$3" ;;
  leader) # print the index of shard S's current leader
    for i in $(seq 0 $(($3-1))); do
      etcdctl --endpoints=127.0.0.1:$((2379+1000*$2+2*i)) endpoint status -w json 2>/dev/null |
        python3 -c "import json,sys; s=json.load(sys.stdin)[0]['Status']; sys.exit(0 if s['leader']==s['header']['member_id'] else 1)" && { echo $i; exit 0; }
    done; exit 1 ;;
esac
