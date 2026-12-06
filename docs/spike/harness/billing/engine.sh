#!/bin/bash
# Keeps cgr-engine running with engine.json, restarting it if it exits; output in run/engine.log.
cd "$(dirname "$0")"; mkdir -p run/conf; cp engine.json run/conf/cgrates.json; echo $$ > run/engine-loop.pid
while true; do ./bin/cgr-engine -config_path=run/conf -logger='*stdout' >> run/engine.log 2>&1; echo "$(date -u +%T.%N) engine exited $?" >> run/restarts.log; sleep 1; done
