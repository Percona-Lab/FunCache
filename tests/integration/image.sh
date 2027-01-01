#!/bin/bash
# image.sh IMAGE: a proxy and a cache node from the image answer queries under the strictest rules: no root, any user, nothing to
# write to but a directory for the state. Needs Docker, pymysql, and FoundationDB on this machine (FDB_CLUSTER_FILE).
set -euo pipefail
image=$1 fdb=${FDB_CLUSTER_FILE:-/etc/foundationdb/fdb.cluster} id=fcimage$$ here=$(dirname "$0")
t=$(mktemp -d); pw=pw$(od -An -N8 -tx8 /dev/urandom | tr -d ' ')
trap 'docker rm -fv $id-db $id-node $id-proxy >/dev/null 2>&1; rm -rf $t' EXIT
read -r db port admin h1 h2 nport < <(cd "$here" && python3 -c "from ports import free_port as p; print(*[p() for _ in range(6)])")
printf 'MYSQL_ROOT_PASSWORD=%s\nMYSQL_ROOT_HOST=%%\n' "$pw" > "$t/env"
docker run -d --name $id-db --network host --env-file "$t/env" mysql:8.4 --port="$db" --bind-address=127.0.0.1 --mysqlx=OFF >/dev/null
state="cluster_file = \"/etc/fdb/fdb.cluster\"
state_dir = \"/state\"
prefix = \"$id\""
cat > "$t/node.toml" <<X
[fdb]
$state
[node]
listen = "127.0.0.1:$nport"
size = "32MB"
leave_time = "1s"
[health]
listen = "127.0.0.1:$h1"
X
cat > "$t/proxy.toml" <<X
listen = "127.0.0.1:$port"
[backend]
address = "127.0.0.1:$db"
[admin]
listen = "127.0.0.1:$admin"
[shared]
share = "always"
[fdb]
$state
[health]
listen = "127.0.0.1:$h2"
X
mkdir "$t/fdb"; cp "$fdb" "$t/fdb/fdb.cluster"; chmod -R a+rX "$t"
start() {
  docker run -d --name "$id-$1" --network host --read-only --user 12345:0 --cap-drop ALL --security-opt no-new-privileges \
    --tmpfs /state:uid=12345,mode=0700 -v "$t/$1.toml:/etc/funcache.toml:ro" -v "$t/fdb:/etc/fdb:ro" "$image" "$2" -c /etc/funcache.toml >/dev/null
}
docker run --rm "$image" --version
start node node; start proxy serve
for h in $h1 $h2; do
  for _ in $(seq 60); do curl -fs "127.0.0.1:$h/readyz" >/dev/null && break; sleep 0.5; done
  curl -fsS "127.0.0.1:$h/readyz"; echo
done
PW=$pw PORT=$port DB=$db python3 - <<'X'
import os, pymysql, time
def connect(port):
    for i in range(120):
        try: return pymysql.connect(host="127.0.0.1", port=int(os.environ[port]), user="root", password=os.environ["PW"], autocommit=True).cursor()
        except pymysql.err.OperationalError as e: why = e; time.sleep(0.5)
    raise SystemExit(f"no connection: {why}")
c, direct = connect("PORT"), connect("DB")
for s in ("create database d", "create table d.t as select 1 a"): direct.execute(s)
def ask(): c.execute("/* sqlcache: ttl=60s */ select a from d.t"); return c.fetchone()[0]
assert ask() == 1; time.sleep(0.3); direct.execute("update d.t set a = 2"); assert ask() == 1; print("queries work, results are kept")
X
docker exec $id-proxy funcache --admin "127.0.0.1:$admin" status | grep -q '"entries": 1'
# The first process of a container gets no signal that it does not ask for.
for c in proxy node; do
  s=$(date +%s); docker stop -t 20 $id-$c >/dev/null; [ $(($(date +%s) - s)) -lt 8 ]
  [ "$(docker inspect -f '{{.State.ExitCode}}' $id-$c)" = 0 ]
done
echo ok
