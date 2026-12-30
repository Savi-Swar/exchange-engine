#!/usr/bin/env bash
# The book head-to-head's converter check on the real BX day (D11: the local copy under the
# gitignored data/, correctness only, nothing timed): book_h2h's C++ mapping must write the
# Python converter's records byte for byte. Both outputs stay under data/ and are deleted
# here; what it prints is the word "equal" (or "DIFFERENT") and the record count.
#
#   scripts/book_h2h_native_check.sh BUILD_DIR DAY.gz [TOP]
set -uo pipefail
build=${1:?build dir}
day=${2:?the BX day (.gz)}
top=${3:-24}
here=$(cd "$(dirname "$0")/.." && pwd)
dir="$here/data/h2h-check"
mkdir -p "$dir" || exit 1
trap 'rm -rf "$dir"' EXIT
(cd "$here/tools" && uv run itch "$day" --top "$top" --out "$dir/py.bin" --stats "$dir/py.stats.json" \
  --verify-sha256 b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f) >"$dir/py.log" 2>&1 ||
  { echo "converter failed: $(tail -1 "$dir/py.log")"; exit 1; }
line=$("$build/src/h2h/book_h2h" --mode dump --stream bx --input "$day" --top "$top" --out "$dir/cpp.bin") ||
  { echo "book_h2h failed: $line"; exit 1; }
n=$(($(wc -c <"$dir/py.bin") / 48))
if cmp -s "$dir/py.bin" "$dir/cpp.bin"; then
  echo "equal $n records (top $top)"
else
  echo "DIFFERENT: converter $n records, book_h2h ${line##*records=}"
  exit 1
fi
