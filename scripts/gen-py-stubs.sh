#!/usr/bin/env bash
# Regenerate the checked-in Python protobuf/gRPC stubs after editing proto/*.proto.
#
# Both packages register the protos under their bare names ("exchange.proto"),
# so a process that imports exchange_sdk and exchange_tools (the tools tests
# do) sees one identical file twice, which protobuf accepts. Registering them
# under package paths would define exchange.v1.* twice and fail at import.
# protoc then writes `import exchange_pb2` in the gRPC stubs; the sed below
# makes that import absolute, which is what the packages expect.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
gen() {  # gen <package dir> <package> <proto>...
  local dir=$1 pkg=$2 out
  shift 2
  out=$dir/${pkg//.//}
  (cd "$dir" && uv run python -m grpc_tools.protoc -I"$root/proto" --python_out="$root/$out" \
    --pyi_out="$root/$out" --grpc_python_out="$root/$out" "${@/#/$root/proto/}")
  for p in "$@"; do
    local m=${p%.proto}_pb2
    sed -i.bak -E "s/^import ${m} as /from ${pkg} import ${m} as /" "$out/${m}_grpc.py"
    rm -f "$out/${m}_grpc.py.bak"
  done
}
gen sdk/python exchange_sdk.pb exchange.proto
gen tools exchange_tools.pb exchange.proto auction.proto
git status --short -- sdk/python/exchange_sdk/pb tools/exchange_tools/pb
