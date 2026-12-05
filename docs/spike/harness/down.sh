#!/bin/bash
cd "$(dirname "$0")"
docker rm -f -v cgrspike-engine cgrspike-redis cgrspike-pg cgrspike-nats cgrspike-build cgrspike-load 2>/dev/null; docker network rm cgrspike 2>/dev/null; rm -f engine.env pg.env
