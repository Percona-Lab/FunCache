#!/bin/bash
# run.sh URI DIRECT [SET]: the drivers for Node.js, Go and Java through FunCache, at the same time. Needs Docker. SET=1: not a single server
cd "$(dirname "$0")" || exit 1; export URI=$1 DIRECT=$2 SET=$3; out=$(mktemp -d)
d() { n=$1; i=$2; shift 2; docker run --rm --network host -e URI -e DIRECT -e SET -v "fc-drivers-$n:/root" -v "$PWD/$n:/src:ro" "$i" sh -c "cp -r /src /w && cd /w && $*" >"$out/$n" 2>&1 || { echo "FAIL $n"; tail -25 "$out/$n"; touch "$out/failed"; }; grep "^ok" "$out/$n"; }
d node node:24-slim "npm init -y >/dev/null && npm install --silent mongodb@6 && node app.js" &
d go golang:1.25 "export GOPATH=/root/go GOCACHE=/root/cache && go mod tidy >/dev/null 2>&1; go run ." &
d java maven:3.9-eclipse-temurin-21 "mvn -q -Dmaven.repo.local=/root/m2 compile exec:java -Dexec.mainClass=App" &
wait; [ ! -e "$out/failed" ]
