#!/usr/bin/env python3
"""What a proxy on the same machine adds to a query, and to a new connection: PostgreSQL, simple query protocol.

  sudo postgresql.py FUNCACHE_BINARY [--rounds 3] [--seconds 0.7] [--only NAME,NAME]

Linux, Docker, cc, python3 with psycopg. PostgreSQL 18 runs in a container and listens on 127.0.0.1 and a Unix socket. Compared are those
of PgBouncer, Pgpool-II, pgagroal and ProxySQL that are installed, and Odyssey, PgDoorman, PgDog and PgCat from their Docker images.
Unix sockets on both sides, except where the name says TCP: PgDog and PgCat do not listen on a socket. Poolers use transaction pooling.
The cases take turns in each round. Shown: the median over the rounds. Removes everything at the end."""
import os, shutil, socket, subprocess, time
import psycopg
from common import Bench, arguments

A = arguments(__doc__)
def port(): s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p
def connect(at, user="app"): return psycopg.connect(host=at[0], port=at[1], user=user, password=PW, dbname="lat", sslmode="disable", autocommit=True, connect_timeout=5, prepare_threshold=None)
B = Bench(A, 1, connect, lambda c: c.pgconn.socket); D, ID, PW, write = B.dir, B.id, B.pw, B.write; S, P = f"{D}/pg", port(); os.mkdir(S); os.chmod(S, 0o777)
LOCAL = dict(host=S, port=P)

def funcache():
    B.start("FunCache", (S, 6001), A.bin, "serve", "-c", write("fc.toml", f'listen = "{S}/.s.PGSQL.6001"\nprotocol = "postgresql"\nthreads = 4\n[backend]\naddress = "{S}/.s.PGSQL.{P}"\n[admin]\nlisten = "127.0.0.1:0"\n'))
    p = port(); B.start("FunCache over TCP", ("127.0.0.1", p), A.bin, "serve", "-c", write("fct.toml", f'listen = "127.0.0.1:{p}"\nprotocol = "postgresql"\nthreads = 4\n[backend]\naddress = "127.0.0.1:{P}"\n[admin]\nlisten = "127.0.0.1:0"\n'))
def pgbouncer():
    write("users.txt", f'"app" "{PW}"\n')
    B.start("PgBouncer", (S, 6002), "pgbouncer", "-u", "postgres", write("pgbouncer.ini", f"""[databases]
lat = host={S} port={P} dbname=lat
[pgbouncer]
listen_addr =
listen_port = 6002
unix_socket_dir = {S}
auth_type = scram-sha-256
auth_file = {D}/users.txt
pool_mode = transaction
default_pool_size = 40
max_client_conn = 200
"""))
def pgpool():
    write("pcp.conf", ""); write("pool_passwd", ""); os.chmod(f"{D}/pool_passwd", 0o666)
    B.start("Pgpool-II", (S, 6003), "pgpool", "-n", "-f", write("pgpool.conf", f"""listen_addresses = ''
port = 6003
unix_socket_directories = '{S}'
pcp_socket_dir = '{S}'
pcp_port = {port()}
pid_file_name = '{D}/pgpool.pid'
logdir = '{D}'
backend_hostname0 = '{S}'
backend_port0 = {P}
backend_clustering_mode = 'raw'
num_init_children = 60
max_pool = 1
allow_clear_text_frontend_auth = on
memory_cache_enabled = on
memqcache_method = 'shmem'
memqcache_total_size = 256MB
memqcache_max_num_cache = 1000000
memqcache_oiddir = '{D}/oid'
"""), "-F", f"{D}/pcp.conf")
def pgagroal():  # does not run as root
    write("agroal_hba.conf", "local all all all\nhost all all all all\n"); 
    B.start("pgagroal", (S, 6004), "pgagroal", "-c", write("pgagroal.conf", f"""[pgagroal]
host = 127.0.0.1
port = 6004
log_type = console
log_level = warn
max_connections = 60
validation = off
unix_socket_dir = {S}/
[primary]
host = {S}
port = {P}
"""), "-a", f"{D}/agroal_hba.conf", user="postgres", group="postgres", extra_groups=[])
def proxysql():
    os.mkdir(f"{D}/proxysql")
    B.start("ProxySQL", (S, 6005), "proxysql", "--initial", "-f", "-D", f"{D}/proxysql", "-c", write("proxysql.cnf", f'''datadir="{D}/proxysql"
admin_variables={{ admin_credentials="admin:{PW}"; mysql_ifaces="{D}/proxysql-admin.sock"; pgsql_ifaces="{D}/proxysql-pgadmin.sock"; restapi_enabled=false }}
mysql_variables={{ interfaces="{D}/proxysql-my.sock"; monitor_enabled=false }}
pgsql_variables={{ threads=4; interfaces="{S}/.s.PGSQL.6005"; monitor_enabled=false; query_cache_size_MB=256 }}
pgsql_servers=({{ address="{S}", port={P}, hostgroup=0, max_connections=1000 }})
pgsql_users=({{ username="app", password="{PW}", default_hostgroup=0 }})
pgsql_query_rules=({{ rule_id=1, active=1, match_pattern="cache me", cache_ttl=600000, apply=1 }})
'''))
def image(name, ref, at, *cmd):
    """In the network of the host, and without the filter for system calls, which would cost time that is not the proxy's."""
    if subprocess.run(["docker", "image", "inspect", ref], capture_output=True).returncode: return print(name, "left out: no image", ref)
    c = f"{ID}-{len(B.containers)}"; B.containers.append(c)
    B.start(name, at, "docker", "run", "--rm", "--name", c, "--network", "host", "--user", "0", "--security-opt", "seccomp=unconfined", "-v", f"{D}:{D}", "-w", D, "--entrypoint", cmd[0], ref, *cmd[1:])
def odyssey():
    image("Odyssey", "ghcr.io/yandex/odyssey:latest", (S, 6006), "/app/odyssey", write("odyssey.conf", f'''daemonize no
log_to_stdout yes
log_session no
log_stats no
log_format "%p %t %l [%i %s] (%c) %m\\n"
unix_socket_dir "{S}"
unix_socket_mode "0777"
locks_dir "{D}"
workers 4
listen {{
  port 6006
}}
storage "db" {{
  type "remote"
  port {P}
}}
database "lat" {{
  user "app" {{
    authentication "scram-sha-256"
    password "{PW}"
    storage "db"
    storage_user "app"
    storage_password "{PW}"
    pool "transaction"
    pool_size 40
  }}
}}
'''))
def pg_doorman():
    image("PgDoorman", "ghcr.io/ozontech/pg_doorman:latest", (S, 6007), "pg_doorman", write("doorman.toml", f"""[general]
host = "127.0.0.1"
port = 6007
unix_socket_dir = "{S}"
unix_socket_mode = "0777"
worker_threads = 4
admin_username = "admin"
admin_password = "{PW}"
log_client_connections = false
log_client_disconnections = false
hba = []
[pools.lat]
server_host = "{S}"
server_port = {P}
pool_mode = "transaction"
[pools.lat.users.0]
username = "app"
password = "{HASH}"
server_username = "app"
server_password = "{PW}"
pool_size = 40
"""))
def pgdog():
    p = port(); write("dogusers.toml", f'[[users]]\nname = "app"\ndatabase = "lat"\npassword = "{PW}"\n')
    image("PgDog over TCP", "ghcr.io/pgdogdev/pgdog:latest", ("127.0.0.1", p), "/usr/local/bin/pgdog", "-c", write("pgdog.toml", f'''[general]
host = "127.0.0.1"
port = {p}
workers = 4
default_pool_size = 40
pooler_mode = "transaction"
[[databases]]
name = "lat"
host = "127.0.0.1"
port = {P}
'''), "-u", f"{D}/dogusers.toml")
def pgcat():
    p = port(); image("PgCat over TCP", "ghcr.io/postgresml/pgcat:latest", ("127.0.0.1", p), "pgcat", write("pgcat.toml", f'''[general]
host = "127.0.0.1"
port = {p}
enable_prometheus_exporter = false
worker_threads = 4
admin_username = "admin"
admin_password = "{PW}"
[pools.lat]
pool_mode = "transaction"
query_parser_enabled = false
[pools.lat.users.0]
username = "app"
password = "{PW}"
pool_size = 40
statement_timeout = 0
[pools.lat.shards.0]
servers = [["127.0.0.1", {P}, "primary"]]
database = "lat"
'''))

try:
    open(os.open(f"{D}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w").write(f"POSTGRES_PASSWORD={PW}\nPOSTGRES_HOST_AUTH_METHOD=scram-sha-256\nPOSTGRES_DB=lat\nPOSTGRES_INITDB_ARGS=--auth=scram-sha-256\n")
    subprocess.run(["docker", "run", "-d", "--name", ID, "--network", "host", "--env-file", f"{D}/env", "-v", f"{S}:/sock", "postgres:18", "-c", "listen_addresses=127.0.0.1", "-c", f"port={P}", "-c", "unix_socket_directories=/sock,/var/run/postgresql", "-c", "shared_buffers=512MB", "-c", "max_connections=500"], check=True, capture_output=True)
    for _ in range(200):
        try: time.sleep(0.3); connect((S, P), "postgres").close(); connect(("127.0.0.1", P), "postgres").close(); r = connect((S, P), "postgres"); break
        except psycopg.Error: pass
    for q in ("create table t(id int primary key, c varchar(300))", "insert into t select i, repeat(md5(i::text), 6) from generate_series(1, 10000) i", f"create role app login password '{PW}'", "grant select on t to app"): r.execute(q)
    r.execute("vacuum analyze t"); HASH = r.execute("select rolpassword from pg_authid where rolname = 'app'").fetchone()[0]
    B.targets["PostgreSQL"] = (S, P); B.targets["PostgreSQL over TCP"] = ("127.0.0.1", P)
    for name, f in (("FunCache", funcache), ("PgBouncer", pgbouncer), ("Pgpool", pgpool), ("pgagroal", pgagroal), ("ProxySQL", proxysql), ("Odyssey", odyssey), ("PgDoorman", pg_doorman), ("PgDog", pgdog), ("PgCat", pgcat)):
        if B.wants(name) and (f in (funcache, odyssey, pg_doorman, pgdog, pgcat) or shutil.which(f.__name__)): f()
    B.compare("select {} c, %llu from t where id = %d", "select {} id, c, %llu from t where id >= %d order by id limit 100",
              {"FunCache": ("", "/* sqlcache: ttl=10m, prefetch=off */"), "ProxySQL": ("", "/* cache me */"), "Pgpool-II": ("/*NO QUERY CACHE*/", "")}, "PostgreSQL")
    print("\n" + os.popen(f"pgbouncer --version | head -1; pgpool --version 2>&1; pgagroal --version | head -1; proxysql --version 2>/dev/null | tail -1; {A.bin} --version; uname -r; nproc; docker exec {ID} postgres --version").read())
finally: B.clean()
