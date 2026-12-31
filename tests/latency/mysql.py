#!/usr/bin/env python3
"""What a proxy on the same machine adds to a query, and to a new connection: MySQL. Everything goes through Unix sockets.

  sudo mysql.py FUNCACHE_BINARY [--fdb CLUSTER_FILE] [--rounds 3] [--seconds 0.7]

Linux, Docker, cc, python3 with pymysql. ProxySQL and MaxScale are compared if they are installed. MySQL 8.4 runs in a container
without a network. The cases take turns in each round. Shown: the median over the rounds. Removes everything at the end."""
import hashlib, os, shutil, subprocess, time
import pymysql
from common import Bench, arguments

A = arguments(__doc__)
def connect(sock, user="app"): return pymysql.connect(unix_socket=sock, user=user, password=PW, database="lat", autocommit=True, ssl_disabled=True, read_timeout=20)
B = Bench(A, 0, connect, lambda c: c._sock.fileno()); D, ID, PW, write = B.dir, B.id, B.pw, B.write; DB = f"{D}/my/mysqld.sock"
HASH = "*" + hashlib.sha1(hashlib.sha1(PW.encode()).digest()).hexdigest().upper()

def funcache(title, name, more=""):
    B.start(title, f"{D}/{name}.sock", A.bin, "serve", "-c", write(name + ".toml", f'listen = "{D}/{name}.sock"\nthreads = 4\n[backend]\naddress = "{DB}"\n[admin]\nlisten = "127.0.0.1:0"\n{more}'))
def proxysql():
    os.mkdir(f"{D}/proxysql")
    B.start("ProxySQL", f"{D}/proxysql.sock", "proxysql", "--initial", "-f", "-D", f"{D}/proxysql", "-c", write("proxysql.cnf", f'''datadir="{D}/proxysql"
admin_variables={{ admin_credentials="admin:{PW}"; mysql_ifaces="{D}/proxysql-admin.sock"; restapi_enabled=false }}
mysql_variables={{ threads=4; interfaces="{D}/proxysql.sock"; monitor_enabled=false; query_cache_size_MB=256 }}
pgsql_variables={{ interfaces="{D}/proxysql-pg.sock"; monitor_enabled=false }}
mysql_servers=({{ address="{DB}", port=0, hostgroup=0, max_connections=1000 }})
mysql_users=({{ username="app", password="{PW}", default_hostgroup=0 }})
mysql_query_rules=({{ rule_id=1, active=1, match_pattern="cache me", cache_ttl=600000, apply=1 }})
'''))
def maxscale():
    os.mkdir(f"{D}/maxscale"); m = f"{D}/maxscale"
    write("users.json", '{"user": [{"user": "app", "host": "%%", "password": "%s", "global_db_priv": true}], "db": [{"user": "app", "host": "%%", "db": "lat"}]}' % HASH)
    write("rules.json", '{"store": [{"attribute": "query", "op": "like", "value": "cache me"}]}')
    B.start("MaxScale", f"{D}/maxscale.sock", "maxscale", "-d", "-f", write("maxscale.cnf", f"""[maxscale]
threads=4
admin_enabled=false
[db]
type=server
socket={DB}
[monitor]
type=monitor
module=mariadbmon
servers=db
user=app
password={PW}
[cache]
type=filter
module=cache
hard_ttl=600s
soft_ttl=600s
max_size=256Mi
selects=assume_cacheable
rules={D}/rules.json
[service]
type=service
router=readconnroute
router_options=running
servers=db
user=app
password={PW}
filters=cache
user_accounts_file={D}/users.json
user_accounts_file_usage=file_only_always
[listener]
type=listener
service=service
socket={D}/maxscale.sock
"""), f"--logdir={m}", f"--datadir={m}", f"--cachedir={m}", f"--piddir={m}", f"--persistdir={m}", "-U", "root", "-l", "stdout")

try:
    os.mkdir(f"{D}/my"); os.chmod(f"{D}/my", 0o777); open(os.open(f"{D}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w").write(f"MYSQL_ROOT_PASSWORD={PW}\nMYSQL_ROOT_HOST=localhost\nMYSQL_DATABASE=lat\n")
    subprocess.run(["docker", "run", "-d", "--name", ID, "--network", "none", "--env-file", f"{D}/env", "-v", f"{D}/my:/var/run/mysqld", "mysql:8.4", "--mysql-native-password=ON", "--innodb-buffer-pool-size=512M", "--skip-log-bin"], check=True, capture_output=True)
    for _ in range(200):
        try: connect(DB, "root").close(); time.sleep(1); r = connect(DB, "root").cursor(); break
        except pymysql.Error: time.sleep(0.3)
    for s in ("set session cte_max_recursion_depth = 100000", "create table t(id int primary key, c varchar(300))", "insert into t with recursive x(i) as (select 1 union all select i + 1 from x where i < 10000) select i, repeat(md5(i), 6) from x",
              f"create user app@'%' identified with mysql_native_password by '{PW}'", "grant select, replication client on *.* to app@'%'", "grant all on lat.* to app@'%'"): r.execute(s)
    B.targets["MySQL"] = DB; funcache("FunCache", "funcache")
    if A.fdb:
        B.started.append(subprocess.Popen([A.bin, "node", "-c", write("node.toml", f'[fdb]\ncluster_file = "{A.fdb}"\nprefix = "{ID}"\n[node]\nlisten = "127.0.0.1:0"\nsize = "128MB"\n')], stderr=subprocess.DEVNULL)); time.sleep(1)
        funcache("FunCache with a shared cache", "funcache-shared", f'[fdb]\ncluster_file = "{A.fdb}"\nprefix = "{ID}"\n')
    for f in (proxysql, maxscale):
        if shutil.which(f.__name__): f()
    B.compare("select {} c, %llu from t where id = %d", "select {} id, c, %llu from t where id >= %d order by id limit 100",
              {"FunCache": ("", "/* sqlcache: ttl=10m, prefetch=off */"), "ProxySQL": ("", "/* cache me */"), "MaxScale": ("", "/* cache me */")}, "MySQL")
    print("\n" + os.popen(f"proxysql --version 2>/dev/null | tail -1; maxscale --version 2>/dev/null; {A.bin} --version; docker exec {ID} mysqld --version; uname -r; nproc").read())
finally: B.clean()
