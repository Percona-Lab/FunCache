#!/bin/bash
# pg.sh OUT: PostgreSQL's own regression and isolation tests, directly and through FunCache.
# Everything runs on this machine only. Needs Docker; the first run compiles PostgreSQL. FUNCACHE: the program. PARALLEL=1: faster.
# TTL=1h: cache every query that can be, for that long; a session has to see its own changes all the same.
set -u
out=$1; mkdir -p "$out"
here=$(cd "$(dirname "$0")" && pwd)
: "${FUNCACHE:?}" "${PORT:=15000}"
docker build -q -t funcache-pg "$here/pg" >/dev/null || exit 1
pw=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n') name=fcpgsuite-$PORT w=$(mktemp -d)
stop() { [ -z "${pid:-}" ] || kill "$pid" 2>/dev/null; docker rm -fv "$name" >/dev/null 2>&1; rm -rf "$w"; }
trap stop EXIT; trap "exit 1" INT TERM
umask 077; printf 'PGPASSWORD=%s\n' "$pw" >"$w/env"
docker run -d --name "$name" --network host --user postgres --env-file "$w/env" --entrypoint sh funcache-pg -c "
  printf %s \"\$PGPASSWORD\" >/tmp/pw && /opt/pg/bin/initdb -D /tmp/db -U postgres -A scram-sha-256 --pwfile=/tmp/pw --no-locale -E UTF8 >/dev/null &&
  exec /opt/pg/bin/postgres -D /tmp/db -p $PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=/tmp -c max_prepared_transactions=5 -c fsync=off" >/dev/null
printf 'protocol = "postgresql"\nlisten = "127.0.0.1:%s"\n[backend]\naddress = "127.0.0.1:%s"\n[admin]\nlisten = "127.0.0.1:%s"\n' $((PORT + 1)) "$PORT" $((PORT + 2)) >"$w/c.toml"
if [ -n "${TTL:-}" ]; then
  printf '[policy]\nfile = "%s/rules"\n' "$w" >>"$w/c.toml"; printf '[users.postgres]\nttl = "%s"\n' "$TTL" >"$w/rules"
fi
FUNCACHE_LOG=${FUNCACHE_LOG:-info} "$FUNCACHE" serve -c "$w/c.toml" >"$out/funcache.log" 2>&1 & pid=$!
for _ in $(seq 60); do docker exec "$name" /opt/pg/bin/psql -h 127.0.0.1 -p $((PORT + 1)) -U postgres -c "select 1" >/dev/null 2>&1 && break; sleep 0.5; done
for side in ${SIDES:-direct funcache}; do
  p=$PORT; [ $side = direct ] || p=$((PORT + 1))
  for t in regress isolation; do
    how=; [ $t = isolation ] || how=${PARALLEL:+-parallel}
    docker exec -e PGUSER=postgres "$name" sh -c "cd /pg/src/test/$t && rm -rf results output_iso regression.diffs; make -s installcheck$how EXTRA_REGRESS_OPTS='--host=127.0.0.1 --port=$p' 2>&1" >"$out/$t-$side.txt"
    docker exec "$name" sh -c "cat /pg/src/test/$t/regression.diffs /pg/src/test/$t/output_iso/regression.diffs 2>/dev/null" >"$out/$t-$side.diffs"
    echo "$t $side: $(grep -c '^ok' "$out/$t-$side.txt") ok, $(grep -c '^not ok' "$out/$t-$side.txt") not ok: $(awk '/^not ok/ {print $5}' "$out/$t-$side.txt" | tr '\n' ' ')"
  done
done
curl -s "http://127.0.0.1:$((PORT + 2))/v1/status" >"$out/status.json"
