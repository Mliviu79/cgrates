#!/bin/bash
cd "$(dirname "$0")"
docker rm -fv -v cgrspike-engine cgrspike-engA cgrspike-engB cgrspike-mongo cgrspike-redis cgrspike-nats cgrspike-load 2>/dev/null; docker network rm cgrspike 2>/dev/null; rm -f engine.env
