#!/bin/bash
# Writes the version rows an empty Redis and Postgres need before cgr-engine starts.
cd "$(dirname "$0")"
docker run --rm --network cgrspike --env-file engine.env -v $PWD/bin/cgr-migrator:/cgr-migrator:ro -v $PWD/conf:/etc/cgrates:ro alpine:latest /cgr-migrator -config_path=/etc/cgrates -exec='*set_versions'
