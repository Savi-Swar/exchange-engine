#!/usr/bin/env bash
# The engine the etcd head-to-head's prediction is about, held by content
# (bench/predictions/2026-12-30-repl-h2h-etcd.md, "The two systems").
#
#   scripts/repl_h2h_engine_check.sh MANIFEST
#
# MANIFEST lists "<git object id> <path>" lines: the tree (for a folder) or blob (for a file)
# of every path the server and the client are built from. This compares each with the checked-out commit's and exits
# 1 at the first that differs, is missing, or when the manifest names nothing. A commit of a
# later main with any change under those paths is therefore refused by the job before it
# builds, whatever tag or branch it was dispatched at; a change elsewhere (docs, other
# scripts) leaves the ids as they are.
set -uo pipefail
manifest=${1:?usage: repl_h2h_engine_check.sh MANIFEST}
[[ -r $manifest ]] || { echo "engine: cannot read $manifest"; exit 1; }
n=0
while read -r want path extra; do
  [[ -z $want || $want == \#* ]] && continue
  [[ -n $path && -z $extra && $want =~ ^[0-9a-f]{40}$ ]] || { echo "engine: bad manifest line: $want $path $extra"; exit 1; }
  got=$(git rev-parse --verify -q "HEAD:$path") || { echo "engine: $path is not in this commit"; exit 1; }
  [[ $got == "$want" ]] || { echo "engine: $path is $got here, the prediction names $want"; exit 1; }
  n=$((n + 1))
done <"$manifest"
((n > 0)) || { echo "engine: $manifest names no path"; exit 1; }
echo "engine: $n paths are the prediction's ($manifest)"
