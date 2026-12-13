#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p wire
protoc -I ../../src/WorkflowCore.Hub.Grpc \
  --go_out=wire --go_opt=paths=source_relative --go_opt=Mworker.proto=workflowcore.example/go-worker/wire \
  --go-grpc_out=wire --go-grpc_opt=paths=source_relative --go-grpc_opt=Mworker.proto=workflowcore.example/go-worker/wire worker.proto
