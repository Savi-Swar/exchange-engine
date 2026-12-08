#!/bin/sh
# apt-install.sh PKG...: apt-get update + install for the Dockerfile stages,
# robust to an Ubuntu mirror mid-sync (an index naming a .deb the mirror no
# longer has: 404 on fetch). Each attempt retries downloads (Acquire::Retries)
# and installs with --fix-missing; the whole update+install is tried 3 times,
# 20 s apart. --fix-missing can hold a package back instead of failing, so the
# script then checks that every named package is installed and fails if not.
set -u
export DEBIAN_FRONTEND=noninteractive
ok=0
for attempt in 1 2 3; do
  if apt-get -o Acquire::Retries=5 update &&
     apt-get -o Acquire::Retries=5 install -y --no-install-recommends --fix-missing "$@"; then
    ok=1
    break
  fi
  echo "apt-install: attempt $attempt failed; retrying in 20 s" >&2
  sleep 20
done
[ "$ok" = 1 ] || { echo "apt-install: update/install failed 3 times" >&2; exit 1; }
missing=""
for p in "$@"; do
  dpkg-query -W -f='${Status}' "$p" 2>/dev/null | grep -q "install ok installed" || missing="$missing $p"
done
[ -z "$missing" ] || { echo "apt-install: not installed:$missing" >&2; exit 1; }
rm -rf /var/lib/apt/lists/*
