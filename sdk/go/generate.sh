#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
wire=internal/clients/wire
module=$(GOWORK=off go list -m)
mkdir -p "$wire"
protoc -I ../../src/protocol/proto \
  --go_out="$wire" --go_opt=paths=source_relative --go_opt="Mworker.proto=$module/$wire" \
  --go-grpc_out="$wire" --go-grpc_opt=paths=source_relative --go-grpc_opt="Mworker.proto=$module/$wire" ../../src/protocol/proto/worker.proto
