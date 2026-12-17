#!/bin/bash
# (Re)start only cgr-engine, with conf/ as its configuration.
cd "$(dirname "$0")"; docker rm -fv cgrspike-engine >/dev/null 2>&1
docker run -d --name cgrspike-engine --network cgrspike --env-file engine.env -p 127.0.0.1:12080:2080 -p 127.0.0.1:12014:2014 -p 127.0.0.1:12012:2012 \
  -v $PWD/bin/${ENGINE:-cgr-engine-orig}:/cgr-engine:ro -v $PWD/conf:/etc/cgrates:ro -v $PWD/tp:/tp:ro alpine:latest /cgr-engine -config_path=/etc/cgrates -logger='*stdout' ${ENGINE_ARGS:-} >/dev/null
for i in $(seq 60); do curl -s -m 2 127.0.0.1:12080/jsonrpc -d '{"id":1,"method":"CoreSv1.Ping","params":[{}]}' | grep -q Pong && { echo "engine up after ${i}s"; exit 0; }; sleep 1; done
echo "engine not up"; docker logs --tail 30 cgrspike-engine; exit 1
