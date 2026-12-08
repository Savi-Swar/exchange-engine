#!/bin/sh
# apt-install.sh PKG...: apt-get update + install for the Dockerfile stages,
# robust to an Ubuntu mirror mid-sync (an index naming a .deb the mirror no
# longer has: 404 on fetch). Each attempt retries downloads (Acquire::Retries);
# a failed attempt runs the whole update+install again (a fresh update can pick
# up the mirror's next index), up to 3 attempts 20 s apart, and an attempt
# counts only if every named package is then installed.
# No --fix-missing: with it, a 404 on a dependency lets apt unpack the package
# without that dependency, and every later attempt fails on unmet dependencies
# even with a healthy mirror. Without it apt fetches every .deb before it
# unpacks anything, so a failed attempt leaves nothing half-installed.
set -u
export DEBIAN_FRONTEND=noninteractive
missing_pkgs() {
  m=""
  for p in "$@"; do
    dpkg-query -W -f='${Status}' "$p" 2>/dev/null | grep -q "install ok installed" || m="$m $p"
  done
  echo "$m"
}
for attempt in 1 2 3; do
  if apt-get -o Acquire::Retries=5 update &&
     apt-get -o Acquire::Retries=5 install -y --no-install-recommends "$@"; then
    missing=$(missing_pkgs "$@")
    if [ -z "$missing" ]; then
      rm -rf /var/lib/apt/lists/*
      exit 0
    fi
    echo "apt-install: attempt $attempt: install exited 0 but not installed:$missing" >&2
  else
    echo "apt-install: attempt $attempt: update/install failed" >&2
  fi
  [ "$attempt" = 3 ] || { echo "apt-install: retrying in 20 s" >&2; sleep 20; }
done
echo "apt-install: giving up after 3 attempts" >&2
exit 1
