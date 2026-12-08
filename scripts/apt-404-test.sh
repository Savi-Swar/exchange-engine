#!/bin/sh
# Run: docker run --rm -v "$PWD:/w:ro" ubuntu:24.04 sh /w/scripts/apt-404-test.sh
# Reproduces an Ubuntu mirror mid-sync for scripts/apt-install.sh: a local apt
# repo whose index names .debs, some of which are missing (a 404). Cases:
#   1. a named package's .deb never comes back: fail after 3 attempts;
#   2. a named package's .deb comes back after attempt 1: install on attempt 2;
#   3. a dependency's .deb comes back after attempt 1: install on attempt 2
#      (with --fix-missing this case unpacked the package without its
#      dependency and failed every later attempt).
set -u
APT_INSTALL=${APT_INSTALL:-/w/scripts/apt-install.sh}  # the script under test
apt-get update -qq >/dev/null && apt-get install -y -qq dpkg-dev >/dev/null
mkdeb() {  # name [depends]
  mkdir -p "/pkg/$1/DEBIAN"
  printf 'Package: %s\nVersion: 1.0\nArchitecture: all\nMaintainer: t <t@t>\nDescription: t\n' "$1" > "/pkg/$1/DEBIAN/control"
  [ -n "${2:-}" ] && printf 'Depends: %s\n' "$2" >> "/pkg/$1/DEBIAN/control"
  dpkg-deb -b "/pkg/$1" "/repo/$1_1.0_all.deb" >/dev/null
}
mkdir -p /repo /held
mkdeb fakepkg; mkdeb fakepkg2; mkdeb fakedep; mkdeb fakeuser fakedep
(cd /repo && dpkg-scanpackages . /dev/null > Packages 2>/dev/null)
echo 'deb [trusted=yes] file:/repo ./' > /etc/apt/sources.list.d/local.list
mv /repo/fakepkg_1.0_all.deb /repo/fakepkg2_1.0_all.deb /repo/fakedep_1.0_all.deb /held/
# Puts a held .deb back once the script reports its first failed attempt.
restore_after_attempt_1() {  # log deb
  ( while ! grep -q "attempt 1:" "$1" 2>/dev/null; do sleep 1; done; cp "/held/$2" /repo/ ) &
}
fail=0
echo "== case 1: a named .deb never comes back"
sh "$APT_INSTALL" fakepkg > /tmp/c1.log 2>&1; rc=$?
grep "apt-install" /tmp/c1.log; echo "case1 rc=$rc"
[ "$rc" -ne 0 ] && ! dpkg-query -W fakepkg >/dev/null 2>&1 || fail=1
echo "== case 2: a named .deb comes back after attempt 1"
restore_after_attempt_1 /tmp/c2.log fakepkg2_1.0_all.deb
sh "$APT_INSTALL" fakepkg2 > /tmp/c2.log 2>&1; rc=$?
grep "apt-install" /tmp/c2.log; echo "case2 rc=$rc"; dpkg-query -W -f='${Package} ${Status}\n' fakepkg2
[ "$rc" -eq 0 ] && grep -q "attempt 1:" /tmp/c2.log || fail=1
echo "== case 3: a dependency's .deb comes back after attempt 1"
restore_after_attempt_1 /tmp/c3.log fakedep_1.0_all.deb
sh "$APT_INSTALL" fakeuser > /tmp/c3.log 2>&1; rc=$?
grep "apt-install" /tmp/c3.log; echo "case3 rc=$rc"; dpkg-query -W -f='${Package} ${Status}\n' fakeuser fakedep
[ "$rc" -eq 0 ] && grep -q "attempt 1:" /tmp/c3.log || fail=1
dpkg-query -W -f='${Status}' fakeuser | grep -q "install ok installed" || fail=1
[ "$fail" = 0 ] && echo APT404_OK
exit "$fail"
