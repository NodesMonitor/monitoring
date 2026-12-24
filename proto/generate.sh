#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
module=github.com/NodesMonitor/monitoring
protoc -I proto --go_out=. --go_opt=module=$module \
  --go-grpc_out=. --go-grpc_opt=module=$module \
  common/v1/identity.proto common/v1/update.proto agent/v1/telemetry.proto backend/v1/access.proto backend/v1/configuration.proto
mkdir -p gen/python
python -m grpc_tools.protoc -I proto --python_out=gen/python --grpc_python_out=gen/python \
  common/v1/identity.proto backend/v1/access.proto backend/v1/configuration.proto

python -m grpc_tools.protoc -I proto --python_out=gen/python common/v1/update.proto
