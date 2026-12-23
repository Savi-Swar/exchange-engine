#!/usr/bin/env bash
# Pack and unpack the carry between a day's parts (compete-week, parts=2).
#
#   scripts/compete_carry_pack.sh pack LOGROOT OUTDIR SHARDS
#   scripts/compete_carry_pack.sh unpack SRCDIR LOGROOT
#
# pack archives carry.json and every shard's input.bin, events.bin and shard.meta,
# named one by one and read from inside LOGROOT, into OUTDIR/carry.tar.zst, with
# their sha256 (OUTDIR/sha256.txt) and sizes and timing (OUTDIR/pack.json). A missing
# file, or tar or zstd failing anywhere in the pipe, fails the step: the first
# version globbed shard*/... in the wrong directory, tar packed carry.json alone and
# its exit 2 vanished into a pipe without pipefail (run 51250573655). unpack extracts
# into LOGROOT and checks every sha256; a difference or a missing file fails.
# Tested by tools/tests/test_compete_carry_pack.py, which runs this file.
set -euo pipefail

die() { echo "compete_carry_pack: $*" >&2; exit 1; }
sha() { if command -v sha256sum >/dev/null; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }
now() { python3 -c 'import time; print(time.time())'; }

case "${1:-}" in
  pack)
    [[ $# -eq 4 ]] || die "usage: pack LOGROOT OUTDIR SHARDS"
    root=$2 shards=$4
    mkdir -p "$3"
    out=$(cd "$3" && pwd)
    names=(carry.json)
    for ((i = 0; i < shards; i++)); do
      names+=("shard$i/input.bin" "shard$i/events.bin" "shard$i/shard.meta")
    done
    cd "$root"  # every name below is relative to the logroot
    for n in "${names[@]}"; do
      [[ -f $n ]] || die "pack: $root has no $n"
    done
    t0=$(now)
    tar -cf - "${names[@]}" | zstd -T0 -3 -q -f -o "$out/carry.tar.zst"
    sha "${names[@]}" > "$out/sha256.txt"
    raw=$(cat "${names[@]}" | wc -c | tr -d ' ')
    packed=$(wc -c < "$out/carry.tar.zst" | tr -d ' ')
    t1=$(now)
    printf '{"pack_s": %s, "packed_bytes": %s, "raw_bytes": %s, "files": %s}\n' \
      "$(python3 -c "print(round($t1 - $t0, 3))")" "$packed" "$raw" "${#names[@]}" | tee "$out/pack.json"
    ;;
  unpack)
    [[ $# -eq 3 ]] || die "usage: unpack SRCDIR LOGROOT"
    src=$(cd "$2" && pwd)
    mkdir -p "$3"
    cd "$3"
    t0=$(now)
    zstd -dc "$src/carry.tar.zst" | tar -xf -
    sha -c "$src/sha256.txt"
    t1=$(now)
    echo "{\"unpack_s\": $(python3 -c "print(round($t1 - $t0, 3))")}"
    cat "$src/pack.json"
    ;;
  *)
    die "usage: pack LOGROOT OUTDIR SHARDS | unpack SRCDIR LOGROOT"
    ;;
esac
