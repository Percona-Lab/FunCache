#!/bin/bash
# run.sh mysql|mariadb control|plain|prepare|cached|comment OUT [mtr.py arguments]
# Starts pairs of equal servers on this machine only, runs the tests of the server on them side by side, and removes them.
#   control  both sides are servers: what differs here has nothing to do with FunCache
#   plain    the second one through FunCache, nothing cached
#   prepare  the same with prepared statements
#   cached   the second one through FunCache, which caches everything it can and follows changes; each query runs twice
#   comment  the same, with a comment that asks for caching in all queries whose result should not change by itself
# SUITES: directory with the tests, see README.md. FUNCACHE: the program. PARTS: number of pairs. BASE: first port.
set -eu
db=$1 mode=$2 out=$3; shift 3
cache=; case $mode in cached | comment) cache=1 ;; esac
here=$(cd "$(dirname "$0")" && pwd)
: "${SUITES:?}" "${FUNCACHE:?}" "${PARTS:=4}" "${BASE:=14000}"
PY=${PYTHON:-python3}
export MTR_PASSWORD; MTR_PASSWORD=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
name=fcsuite-$BASE
mkdir -p "$out"; rm -f "$out"/*
w=$(mktemp -d); pids=() tests=()
stop() {
  [ ${#pids[@]} = 0 ] || kill "${pids[@]}" "${tests[@]}" 2>/dev/null || true
  for i in $(seq 0 $((PARTS - 1))); do for s in 1 2; do docker rm -fv "$name-$i-$s" >/dev/null 2>&1 || true; done; done
  wait; rm -rf "$w"
}
trap stop EXIT; trap "exit 1" INT TERM
umask 077
if [ "$db" = mariadb ]; then
  image=${IMAGE:-mariadb:12.3} rights="SELECT, SHOW VIEW, REPLICATION SLAVE, BINLOG MONITOR" opts=(--log-bin --binlog-format=ROW)
  printf 'MARIADB_ROOT_PASSWORD=%s\nMARIADB_ROOT_HOST=127.0.0.1\n' "$MTR_PASSWORD" >"$w/env"
else
  image=${IMAGE:-mysql:9.7} rights="SELECT, SHOW VIEW, REPLICATION SLAVE, REPLICATION CLIENT" opts=(--mysqlx=OFF)
  printf 'MYSQL_ROOT_PASSWORD=%s\nMYSQL_ROOT_HOST=127.0.0.1\n' "$MTR_PASSWORD" >"$w/env"
fi
ask() { "$PY" - "$@" <<'P'
import os, sys, time, pymysql
for _ in range(int(os.environ.get("TRIES", 120))):
    try: c = pymysql.connect(host="127.0.0.1", port=int(sys.argv[1]), user="root", password=os.environ["MTR_PASSWORD"], ssl_disabled=False); break
    except pymysql.err.MySQLError as e: err = e; time.sleep(0.5)
else: sys.exit(f"the server does not start: {err}")
for q in sys.argv[2:]: c.cursor().execute(q)
P
}
for i in $(seq 0 $((PARTS - 1))); do for s in 1 2; do
  docker run -d --name "$name-$i-$s" --network host --hostname "$name" --memory ${MEMORY:-1200m} --env-file "$w/env" -v "$SUITES/mysql-test/std_data:/tmp/std_data:ro" -v "$SUITES/mysql-test/std_data:/var/lib/std_data:ro" "$image" \
    --bind-address=127.0.0.1 --port=$((BASE + i * 10 + s)) --server-id=1 --secure-file-priv= --local-infile=1 --innodb-buffer-pool-size=64M \
    --sync-binlog=0 --innodb-flush-log-at-trx-commit=0 --max-connections=200 --innodb-lock-wait-timeout=3 --lock-wait-timeout=6 "${opts[@]}" >/dev/null
done; done
for i in $(seq 0 $((PARTS - 1))); do
  p=$((BASE + i * 10))
  for s in 1 2; do ask $((p + s)) "CREATE USER funcache_log@'127.0.0.1' IDENTIFIED BY '$MTR_PASSWORD'" "GRANT $rights ON *.* TO funcache_log@'127.0.0.1'" \
    "CREATE USER suite_admin@'127.0.0.1' IDENTIFIED BY '$MTR_PASSWORD'" "GRANT ALL ON *.* TO suite_admin@'127.0.0.1' WITH GRANT OPTION"; done
  other=$((p + 2)) args=()
  if [ "$mode" != control ]; then
    other=$((p + 3))
    { printf 'listen = "127.0.0.1:%s"\n[backend]\naddress = "127.0.0.1:%s"\ntls = "disabled"\n[admin]\nlisten = "127.0.0.1:%s"\n[policy]\nfile = "%s"\n' $other $((p + 2)) $((p + 4)) "$w/rules$i.toml"
      [ -z "$cache" ] || printf '[invalidation]\nenabled = true\nuser = "funcache_log"\npassword = "%s"\n' "$MTR_PASSWORD"
      # So that decompression is tested, too.
      [ "$mode" != comment ] || printf '[cache]\ncompress = "always"\ncompress_method = "zstd"\ncompress_min_size = "100"\ncompress_min_saving = 0.05\n'; } >"$w/$i.toml"
    "$FUNCACHE" serve -c "$w/$i.toml" >"$out/funcache$i.log" 2>&1 & pids+=($!)
    TRIES=20 ask $other || { cat "$out/funcache$i.log"; exit 1; }
    [ -z "$cache" ] || "$FUNCACHE" --admin 127.0.0.1:$((p + 4)) set user root --ttl 1h --in-transaction until_write >/dev/null
  fi
  [ -z "$cache" ] || args+=(--twice)
  [ "$mode" != comment ] || args+=(--comment)
  [ "$mode" != prepare ] || args+=(--prepare)
  "$PY" "$here/mtr.py" --direct 127.0.0.1:$((p + 1)) --other 127.0.0.1:$other --admin 127.0.0.1:$((p + 2)) --suite "$SUITES/mysql-test" \
    --shard $i/$PARTS --out "$out/diff$i.tsv" "${args[@]}" "$@" >"$out/run$i.tsv" 2>"$out/err$i.txt" & tests+=($!)
done
wait "${tests[@]}" || true
[ -z "$cache" ] || for i in $(seq 0 $((PARTS - 1))); do "$FUNCACHE" --admin 127.0.0.1:$((BASE + i * 10 + 4)) report --since start >>"$out/report.txt" 2>&1 || true; done
cat "$out"/err*.txt
awk -F'\t' '{t++; s+=$2; r+=$3; l+=$4; if ($6 != "" && $6 != "exit") a[$6]++} END {printf "%d tests, %d statements, %d the same, %d different, %d only after a wait\n", t, r, s, r-s, l; for (k in a) print "  ended early:", a[k], k}' "$out"/run*.tsv
