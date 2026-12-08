#!/bin/sh
# Run: docker run --rm -v "$PWD:/w:ro" ubuntu:24.04 sh /w/scripts/apt-404-test.sh
# Runs inside ubuntu:24.04 with the repo at /w. A local apt repo whose index
# names fakepkg_1.0_all.deb; the .deb is removed to reproduce a mirror 404.
set -u
apt-get update -qq >/dev/null && apt-get install -y -qq dpkg-dev >/dev/null
mkdir -p /pkg/fakepkg/DEBIAN /repo
printf 'Package: fakepkg\nVersion: 1.0\nArchitecture: all\nMaintainer: t <t@t>\nDescription: t\n' > /pkg/fakepkg/DEBIAN/control
dpkg-deb -b /pkg/fakepkg /repo/fakepkg_1.0_all.deb >/dev/null
(cd /repo && dpkg-scanpackages . /dev/null > Packages 2>/dev/null)
echo 'deb [trusted=yes] file:/repo ./' > /etc/apt/sources.list.d/local.list
mv /repo/fakepkg_1.0_all.deb /tmp/fakepkg.deb
echo "== case 1: the .deb never comes back"
sh /w/scripts/apt-install.sh fakepkg > /tmp/c1.log 2>&1; rc1=$?
grep "apt-install" /tmp/c1.log; echo "case1 rc=$rc1"
echo "== case 2: the .deb comes back after the first attempt"
( sleep 10; cp /tmp/fakepkg.deb /repo/fakepkg_1.0_all.deb ) &
sh /w/scripts/apt-install.sh fakepkg > /tmp/c2.log 2>&1; rc2=$?
grep "apt-install" /tmp/c2.log; echo "case2 rc=$rc2"; dpkg-query -W fakepkg
[ "$rc1" -ne 0 ] && [ "$rc2" -eq 0 ] && echo APT404_OK
