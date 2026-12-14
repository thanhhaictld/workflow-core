#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p wire
protoc -I ../../src/WorkflowCore.Hub.Grpc \
  --go_out=wire --go_opt=paths=source_relative --go_opt=Mworker.proto=workflowcore.example/go-worker/wire \
  --go-grpc_out=wire --go-grpc_opt=paths=source_relative --go-grpc_opt=Mworker.proto=workflowcore.example/go-worker/wire worker.proto

mkdir -p wirev2
protoc -I ../../src/WorkflowCore.Hub.Grpc \
  --go_out=wirev2 --go_opt=paths=source_relative --go_opt=Mworker_v2.proto=workflowcore.example/go-worker/wirev2 \
  --go-grpc_out=wirev2 --go-grpc_opt=paths=source_relative --go-grpc_opt=Mworker_v2.proto=workflowcore.example/go-worker/wirev2 worker_v2.proto
