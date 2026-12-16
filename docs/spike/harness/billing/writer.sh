#!/bin/bash
# Keeps the rated record writer running (cgr-billing -write-rated), restarting it if it exits; output in run/writer.log.
cd "$(dirname "$0")"; mkdir -p run; echo $$ > run/writer-loop.pid
export CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:15432/cgrates?sslmode=disable'
while true; do
  ./bin/cgr-billing -write-rated -nats nats://127.0.0.1:14222 >> run/writer.log 2>&1
  echo "$(date -u +%T.%N) writer exited $?" >> run/restarts.log; sleep 1
done
