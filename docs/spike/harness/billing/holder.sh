#!/bin/bash
# Keeps cgr-billing running against the local engine, Redis and NATS, restarting it if it exits; output in run/holder.log.
# HOLDER_FLAGS adds holder flags, e.g. "-workers 8".
cd "$(dirname "$0")"; mkdir -p run; echo $$ > run/holder-loop.pid
while true; do
  ./bin/cgr-billing -nats nats://127.0.0.1:14222 -engine 127.0.0.1:22013 -engine-codec gob -redis 127.0.0.1:16379 -redis-db 11 -name crash-test -publish-rated ${HOLDER_FLAGS:-} >> run/holder.log 2>&1
  echo "$(date -u +%T.%N) holder exited $?" >> run/restarts.log; sleep 1
done
