#!/usr/bin/env bash
# The book head-to-head's attribution job (bench/predictions/2026-12-30-book-h2h-attribution-plan.md):
# the ablation arms (exchange/ablate.h), Liquibook and the base arm, one process each, on the
# BX day, on one runner. Diagnostic: no arm here is a claim or a proposed change.
#
#   offload -L -t 30 Savi-Swar/exchange-engine <SHA> 'bash scripts/book_h2h_attr_job.sh --stage dry'
#       forward order, --blind, one pass each: builds, hashes (the parity gate), no timing figure
#   offload -L -t 30 Savi-Swar/exchange-engine <SHA> 'bash scripts/book_h2h_attr_job.sh --stage forward'
#   offload -L -t 30 Savi-Swar/exchange-engine <SHA> 'bash scripts/book_h2h_attr_job.sh --stage reverse'
#       the plan's two orders, 5 wall and 3 latency passes per process
#
# Liquibook is fetched and checked exactly as scripts/book_h2h_job.sh does (pinned commit, the
# committed sha256 manifest); only its headers are compiled, into the harness. The BX day is
# fetched into the work dir, checked against size and sha256, read only by book_h2h and deleted
# at the end. OUT is public: each process writes its aggregates JSON there as it finishes.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

LB_REPO="https://github.com/enewhuis/liquibook.git"
LB_COMMIT=c2bc8e6541e49c598a66f4b24fb740e8193816b8
LB_MANIFEST=bench/h2h/liquibook-c2bc8e6.sha256
NAME="20191230.BX_ITCH_50.gz"
URL="https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/$NAME"
BYTES=390561039
SHA256=b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f

# The plan's arms, forward order: name=mask (liquibook runs from the mask-0 binary).
ARMS=(base=0 A1=1 A2=2 A3=4 A4=8 A5=16 A6=32 A7=64 A8=128 Aall=31 liquibook=0 base=0)

stage=""
while (($#)); do
  case $1 in
    --stage) stage=$2; shift 2 ;;
    *) echo "book_h2h_attr_job: unknown argument $1"; exit 2 ;;
  esac
done
case $stage in
  dry) passes=1 warmup=0 lat_passes=1 blind=(--blind) order=("${ARMS[@]}") ;;
  forward) passes=5 warmup=1 lat_passes=3 blind=() order=("${ARMS[@]}") ;;
  reverse)
    passes=5 warmup=1 lat_passes=3 blind=() order=()
    for ((i = ${#ARMS[@]} - 1; i >= 0; i--)); do order+=("${ARMS[i]}"); done
    ;;
  *) echo "book_h2h_attr_job: --stage dry|forward|reverse"; exit 2 ;;
esac
cpu=2

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/book_h2h_attr.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
# Every tool runs in the foreground, so the cleanup only deletes the work dir: the Liquibook
# copy, the BX day and the logs.
trap 'rm -rf "$work"' EXIT

result() { echo "RESULT book_h2h_attr_job stage=$stage $*"; }

sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev git >/dev/null || { result "ok=0 why=apt"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
g++ --version | head -1

# ---------------------------------------------------------------- Liquibook at the commit
lb="$work/liquibook"
git init -q "$lb" && git -C "$lb" fetch -q --depth 1 "$LB_REPO" "$LB_COMMIT" &&
  git -C "$lb" -c advice.detachedHead=false checkout -q FETCH_HEAD || { result "ok=0 why=liquibook_fetch"; exit 1; }
got=$(git -C "$lb" rev-parse HEAD)
[[ $got == "$LB_COMMIT" ]] || { result "ok=0 why=liquibook_commit got=$got"; exit 1; }
(cd "$lb" && { find src/book -type f -name '*.h'; find . -maxdepth 1 -type f -iname 'licen*' | sed 's|^\./||'; } |
  LC_ALL=C sort | xargs sha256sum) >"$work/lb.sha256" || { result "ok=0 why=liquibook_manifest"; exit 1; }
cmp -s "$LB_MANIFEST" "$work/lb.sha256" || { diff "$LB_MANIFEST" "$work/lb.sha256"; result "ok=0 why=liquibook_sha256"; exit 1; }
echo "liquibook: commit $got, every header's sha256 matches $LB_MANIFEST"
cp "$work/lb.sha256" "$OUT/liquibook.sha256"

# ---------------------------------------------------------------- build
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_H2H_ABLATE_BUILDS=ON \
  -DEXCHANGE_H2H_LIQUIBOOK_DIR="$lb" -DEXCHANGE_H2H_LIQUIBOOK_COMMIT="$LB_COMMIT" \
  >"$work/cfg.log" 2>&1 || { cat "$work/cfg.log"; result "ok=0 why=configure"; exit 1; }
targets=()
for a in "${ARMS[@]}"; do
  t=book_h2h_ablate_${a#*=}
  [[ " ${targets[*]} " == *" $t "* ]] || targets+=("$t")
done
cmake --build build -j "$(nproc)" --target "${targets[@]}" -- -k 0 >"$work/build.log" 2>&1
if (($? != 0)); then
  grep -E 'error|note:|required from|In (member )?function|In instantiation' "$work/build.log"
  result "ok=0 why=build"
  exit 1
fi
echo "build ok: ${targets[*]}"

# ---------------------------------------------------------------- the BX day (D17)
hdr=$(curl -sSfIL "$URL" | tr -d '\r') || { result "ok=0 why=head"; exit 1; }
len=$(awk '/^HTTP\//{v=""} tolower($1)=="content-length:"{v=$2} END{print v}' <<<"$hdr")
[[ $len == "$BYTES" ]] || { result "ok=0 why=head_size len=$len"; exit 1; }
mkdir "$work/in" || exit 1
curl -sSfL --retry 3 -o "$work/in/$NAME" "$URL" || { result "ok=0 why=download"; exit 1; }
[[ $(stat -c %s "$work/in/$NAME") == "$BYTES" ]] || { result "ok=0 why=size"; exit 1; }
echo "$SHA256  $work/in/$NAME" | sha256sum -c --status || { result "ok=0 why=bx_sha256"; exit 1; }
echo "input: size and sha256 match DECISIONS.md D17"
bx="$work/in/$NAME"

# ---------------------------------------------------------------- one arm per process
bad=0
i=0
for a in "${order[@]}"; do
  name=${a%=*} mask=${a#*=}
  arm=ours
  [[ $name == liquibook ]] && arm=liquibook
  f="attr-$stage-$(printf %02d "$i")-$name"
  line=$("build/src/h2h/book_h2h_ablate_$mask" --mode time --arm "$arm" --stream bx --input "$bx" \
    --passes "$passes" --warmup "$warmup" --lat-passes "$lat_passes" --cpu "$cpu" "${blind[@]}" \
    --json "$OUT/$f.json" 2>"$work/$f.err")
  rc=$?
  echo "$f: rc=$rc $line"
  if ((rc != 0)) || [[ $line != *ok=1* ]]; then
    bad=$((bad + 1))
    head -3 "$work/$f.err"
  fi
  i=$((i + 1))
done

rm -f "$bx"
cpu_model=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
echo "cpu: $cpu_model, nproc $(nproc)"
result "ok=$((bad == 0 ? 1 : 0)) bad=$bad processes=${#order[@]}"
((bad == 0)) || exit 1
