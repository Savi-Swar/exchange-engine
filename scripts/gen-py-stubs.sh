#!/usr/bin/env bash
# Regenerate the checked-in Python protobuf/gRPC stubs after editing proto/*.proto.
# The -I<package path>=<proto dir> mapping makes the generated imports absolute
# (`from exchange_sdk.pb import exchange_pb2`), which is what the packages expect.
set -euo pipefail
cd "$(dirname "$0")/.."
(cd sdk/python && uv run python -m grpc_tools.protoc -Iexchange_sdk/pb=../../proto \
  --python_out=. --pyi_out=. --grpc_python_out=. exchange_sdk/pb/exchange.proto)
(cd tools && uv run python -m grpc_tools.protoc -Iexchange_tools/pb=../proto \
  --python_out=. --pyi_out=. --grpc_python_out=. exchange_tools/pb/exchange.proto exchange_tools/pb/auction.proto)
git status --short -- sdk/python/exchange_sdk/pb tools/exchange_tools/pb
