#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ADL_PROTO_DIR="$SCRIPT_DIR/../dataflow_project/proto"
OUT_DIR="$SCRIPT_DIR/proto/generated"

mkdir -p "$OUT_DIR"
touch "$OUT_DIR/__init__.py"

python3 -m grpc_tools.protoc \
  -I "$ADL_PROTO_DIR" \
  -I "$SCRIPT_DIR/proto" \
  --python_out="$OUT_DIR" \
  "$SCRIPT_DIR/proto/assignment.proto" \
  "$SCRIPT_DIR/proto/subgraph.proto"

echo "Generated proto files in $OUT_DIR"
