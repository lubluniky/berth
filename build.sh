#!/usr/bin/env bash
# Builds dist/berth for this machine with the Linux server builds inside it.
set -euo pipefail
cd "$(dirname "$0")"
version="${BERTH_VERSION:-0.1.0+$(git rev-parse --short=10 HEAD 2>/dev/null || echo dev)$(git diff --quiet HEAD -- . 2>/dev/null || echo .dirty)}"
ld="-s -w -X github.com/lubluniky/berth/internal/api.Version=$version"
export CGO_ENABLED=0
mkdir -p dist internal/dist/bin
for arch in amd64 arm64; do
  GOOS=linux GOARCH=$arch go build -trimpath -buildvcs=false -ldflags "$ld" -o "dist/berth-linux-$arch" .
  gzip -9nc "dist/berth-linux-$arch" > "internal/dist/bin/berth-linux-$arch.gz"
done
go build -trimpath -buildvcs=false -tags bundle -ldflags "$ld" -o dist/berth .
echo "dist/berth $version"
