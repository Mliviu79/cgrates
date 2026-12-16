#!/bin/bash
# Stops the restart loops, the engine and the holder, and removes the containers.
cd "$(dirname "$0")"
for f in run/engine-loop.pid run/holder-loop.pid run/writer-loop.pid; do [ -f $f ] && kill "$(cat $f)" 2>/dev/null; rm -f $f; done
pkill -x cgr-billing; pkill -x cgr-engine
docker rm -f -v cgrbill-redis cgrbill-nats cgrbill-pg >/dev/null 2>&1; echo removed
