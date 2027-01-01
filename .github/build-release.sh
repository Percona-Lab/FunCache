#!/bin/bash
# Builds one variant of a release. `plain` inside rust:1-bullseye, whose old C library lets the program run on RHEL 9, Debian 11, Ubuntu 22.04 and later;
# `fdb` inside rust:1-bookworm, as FoundationDB's own library needs glibc 2.35: Ubuntu 22.04, Debian 12 and later.
#   build-release.sh fdb|plain OUT    `fdb` needs the client library of FoundationDB at run time, 7.4 or 8.0 as the servers
#   FDB=7.4.8: another version to build with. The program uses API version 7.4, so it works with the library of either.
set -euo pipefail
V=$1 OUT=$2 FDB=${FDB:-8.0.1}
case $(uname -m) in x86_64) deb=amd64 ;; aarch64) deb=aarch64 ;; esac
opt=
if [ "$V" = fdb ]; then
  apt-get update -qq
  apt-get install -y -qq --no-install-recommends libclang1-13 >/dev/null
  curl -fsSL -o /tmp/fdb.deb "https://github.com/apple/foundationdb/releases/download/$FDB/foundationdb-clients_$FDB-1_$deb.deb"
  dpkg -i /tmp/fdb.deb >/dev/null
  BINDGEN_EXTRA_CLANG_ARGS="-I$(gcc -print-file-name=include)"; export BINDGEN_EXTRA_CLANG_ARGS
else
  opt=--no-default-features
fi
cargo build --locked --release $opt
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
name=funcache-$version-linux-$(uname -m)$([ "$V" = fdb ] && echo -foundationdb || true)
mkdir -p "$OUT/$name"
strip -o "$OUT/$name/funcache" target/release/funcache
cp -r LICENSE README.md funcache.example.toml docs contrib "$OUT/$name/"
"$OUT/$name/funcache" --version
tar -C "$OUT" --owner 0 --group 0 -czf "$OUT/$name.tar.gz" "$name"
rm -r "${OUT:?}/$name"
