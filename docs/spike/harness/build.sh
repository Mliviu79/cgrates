#!/bin/bash
# build.sh <source dir> <output name>: static cgr-engine, with a throwaway Go cache volume.
cd "$(dirname "$0")"; docker run --rm --name cgrspike-build --cpus 6 -v cgrspike-gocache:/go-cache -e GOCACHE=/go-cache/build -e GOMODCACHE=/go-cache/mod -v $PWD/$1:/src -v $PWD/bin:/out -w /src golang:1.27-alpine \
  sh -c "CGO_ENABLED=0 GOFLAGS=-mod=mod go build -trimpath -ldflags '-s -w' -o /out/$2 ./cmd/${3:-cgr-engine}" 2>&1 | grep -v downloading; ls -la bin/$2 | awk '{print $9,$5}'
