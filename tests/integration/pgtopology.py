#!/usr/bin/env python3
"""Streaming replication of PostgreSQL with three real servers: following the primary, reading from replicas.

  pgtopology.py [IMAGE]    needs Docker, psycopg and target/debug/funcache (or FUNCACHE=...)

The servers listen on 127.0.0.1 only and have random passwords. They are removed at the end."""
import atexit, json, os, re, secrets, socket, subprocess, sys, tempfile, time, traceback, urllib.request
import psycopg

IMAGE = sys.argv[1] if len(sys.argv) > 1 else "postgres:18"
VERSION = int(re.search(r":(\d+)", IMAGE).group(1))
PW, TMP, T0 = "pw" + secrets.token_hex(8), tempfile.mkdtemp(), time.time()
NAME = f"fcpgtopo{VERSION}-{os.getpid()}"
BIN = os.environ.get("FUNCACHE", "target/debug/funcache")
procs, servers = [], []


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


def sh(*a): return subprocess.run(a, check=True, capture_output=True, text=True).stdout


@atexit.register
def stop():
    [p.kill() for p in procs]
    for s in servers:
        subprocess.run(["docker", "rm", "-f", s.name], capture_output=True); subprocess.run(["docker", "volume", "rm", s.name], capture_output=True)


with open(os.open(f"{TMP}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
    f.write(f"POSTGRES_PASSWORD={PW}\nPOSTGRES_HOST_AUTH_METHOD=password\nPOSTGRES_INITDB_ARGS=--auth-host=password\nPGPASSWORD={PW}\nPGDATA=/data/pg\n")


def connect(p, user="app", dbname="shop", host="127.0.0.1", **o):
    return psycopg.connect(host=host, port=p, user=user, password=PW, dbname=dbname, sslmode="disable", connect_timeout=15, autocommit=True, **o)
def one(c, q): return c.execute(q).fetchone()[0]


def wait(f, limit, what):
    t, last = time.time(), None
    while time.time() - t < limit:
        try:
            if last := f(): return time.time() - t
        except (OSError, psycopg.Error) as e: last = e
        time.sleep(0.05)
    raise AssertionError(f"not within {limit} s: {what}; last: {last!r}")


def eq(a, b, msg=""):
    if a != b: raise AssertionError(f"{msg}: expected {b!r}, got {a!r}")


class Server:
    def __init__(self, n, p, host="127.0.0.1"):
        self.n, self.port, self.host, self.name = n, p, host, f"{NAME}-{n}"; servers.append(self)
    @property
    def address(self): return f"{self.host}:{self.port}"
    def start(self, source=None, copy=True):
        """As a replica: a new copy, or with the data it has. Without source: a new server, or as it was."""
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        o = ["-c", f"listen_addresses={self.host}", "-c", f"port={self.port}", "-c", "wal_level=logical", "-c", "wal_keep_size=256MB", "-c", "wal_retrieve_retry_interval=500ms"]
        run = ["docker", "run", "-d", "--name", self.name, "--network", "host", "--env-file", f"{TMP}/env", "-v", f"{self.name}:/data"]
        if source:
            prepare = f"rm -rf /data/pg && gosu postgres pg_basebackup -h {source.host} -p {source.port} -U repl -D /data/pg -R -X stream -c fast" if copy else "gosu postgres touch /data/pg/standby.signal"
            o += ["-c", f"primary_conninfo=host={source.host} port={source.port} user=repl"]
            sh(*run, "--entrypoint", "bash", IMAGE, "-c", f'mkdir -p /data && chown postgres /data && {prepare} && exec gosu postgres postgres -D /data/pg "$@"', "-", *o)
        else: sh(*run, IMAGE, *o)
        wait(lambda: self.run("select 1") == 1, 40, f"start of {self.name}"); return self
    def run(self, *q, dbname="postgres"):
        with connect(self.port, "postgres", dbname, self.host) as c:
            for x in q: r = c.execute(x)
            return r.fetchone()[0] if r.description else None
    def write(self, *q): return self.run(*q, dbname="shop")


class Proxy:
    def __init__(self, name, address, more=""):
        self.port, self.reads, self.admin = port(), port(), port(); f = f"{TMP}/{name}"
        open(f + ".toml", "w").write(f'protocol = "postgresql"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = {json.dumps(address)}\nbackend.connect_timeout = "3s"\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\n'
                                     f'[monitor]\nuser = "mon"\npassword = "{PW}"\ninterval = "300ms"\n[reads]\nlisten = "127.0.0.1:{self.reads}"\nmax_lag = "3s"\n{more}')
        self.log = f + ".log"
        self.p = subprocess.Popen([BIN, "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT); procs.append(self.p)
        wait(lambda: socket.create_connection(("127.0.0.1", self.admin), 1), 10, "start of the proxy")
    def ctl(self, *a): return sh(BIN, "--admin", f"127.0.0.1:{self.admin}", *a)
    def servers(self): return json.loads(self.ctl("servers", "--json"))
    def roles(self):
        n = {s.address: s.n for s in servers}; r = [(n.get(s["address"], s["address"]), s["role"]) for s in self.servers()]
        return next((a for a, x in r if x == "primary"), None), sorted(a for a, x in r if x == "replica")
    def connect(self, reads=False, **o): return connect(self.reads if reads else self.port, **o)
    def where(self, reads=False):
        with self.connect(reads) as c: return at(c)
    def following(self):
        s = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.admin}/v1/changes", timeout=10).read())[0]
        return s["working"] and "shop" in str(s["databases_followed"]) and not s["databases_not_followed"]


def at(c):
    h, p = c.execute("select current_setting('listen_addresses'), current_setting('port')::int").fetchone(); return next(s.n for s in servers if (s.host, s.port) == (h, p))
def lost(c):
    try: one(c, "select 1")
    except psycopg.OperationalError: return True
def say(s): print(f"ok    {time.time() - T0:5.1f} s  {s}", flush=True)


Q = "/* sqlcache: ttl=10m, prefetch=off */ select v from inv"
INV = f'[invalidation]\nenabled = true\nuser = "follower"\npassword = "{PW}"\n'


def follows(F, to, both=True):
    """A change on the primary ends results, whichever port they are read at."""
    wait(F.following, 25, "changes are followed")
    v = to.write("select max(v) from inv")
    for reads in (False, True) if both else (False,):
        with F.connect(reads, prepare_threshold=None) as c:
            for _ in range(3):
                v += 1; one(c, Q); to.write(f"update inv set v = {v}")
                wait(lambda: one(c, Q) == v, 5, f"new value, reads={reads}")
                end = time.time() + 0.4
                while time.time() < end: eq(one(c, Q), v, "an old value came back")


def test():
    # Replicas are looked for at the address they come from, with the port of the server they follow.
    p = port(); a, b, c = Server(1, port()), Server(2, p, "127.0.0.2"), Server(3, p)
    a.start()
    a.run("create database shop", f"create role app login password '{PW}'", f"create role repl login replication password '{PW}'", f"create role follower login replication password '{PW}'",
          # As in the documentation.
          f"create role mon login password '{PW}'")
    P = Proxy("weak", a.address); time.sleep(1); eq(P.roles(), (1, []), "a primary needs no privileges for that"); P.p.kill()
    a.write("create table inv(v int)", "insert into inv values (1)", "create table t(id int primary key)", "grant all on all tables in schema public to app")
    sh("docker", "exec", a.name, "bash", "-c", "echo 'host replication all 127.0.0.1/32 password' >> /data/pg/pg_hba.conf"); a.run("select pg_reload_conf()")
    b.start(a)
    P = Proxy("weak2", b.address); wait(lambda: "pg_monitor" in P.ctl("servers"), 5, "missing privilege is explained"); P.p.kill()
    a.run("grant pg_monitor to mon"); c.start(b)  # The third one follows the second.
    say("servers ready")
    P = Proxy("main", b.address)
    wait(lambda: P.roles() == (1, [2, 3]), 10, "roles"); eq(P.where(), 1); eq({P.where(True) for _ in range(8)} <= {2, 3}, True)
    s = [P.connect(True) for _ in range(4)]; eq(sorted(at(x) for x in s), [2, 2, 3, 3], "sessions are spread"); [x.close() for x in s]
    eq(len(P.servers()), 3, "servers"); print(P.ctl("servers"))
    say("the primary and the third server were found from the second, a replica")

    F = Proxy("follow", [a.address, b.address], INV); wait(lambda: F.roles() == (1, [2, 3]), 10, "roles"); follows(F, a)
    with F.connect() as p, F.connect(True) as r:
        q = "/* sqlcache: ttl=10m, prefetch=off */ select gen_random_uuid()::text from inv"
        def same(): return one(p, q) == one(r, q)
        wait(same, 5, "results are shared between the ports")
    say("results end when data changes, also those read from replicas, and both ports share them")

    # A replica may be the server under test, but not the primary by another address.
    a.write(f"create role mir login password '{PW}'", "grant pg_read_all_data to mir")
    M = Proxy("mirror", a.address, f'[mirror]\naddress = "{b.address}"\nuser = "mir"\npassword = "{PW}"\n'); N = Proxy("mirror2", a.address, f'[mirror]\naddress = "localhost:{a.port}"\nuser = "mir"\npassword = "{PW}"\n')
    look = lambda x: json.loads(urllib.request.urlopen(f"http://127.0.0.1:{x.admin}/v1/mirror", timeout=10).read())
    with M.connect() as p:
        wait(lambda: M.roles()[0] == 1, 5, "roles"); levels = ("read committed", "repeatable read", "serializable")
        for l in levels:
            with p.transaction(): p.execute(f"set transaction isolation level {l}"); eq(p.execute("select v, %s from inv", (l,)).fetchone()[1], l)
        one(p, "select v from inv"); wait(lambda: look(M)["waiting_bytes"] == 0, 5, "mirrored"); v = look(M)
        got = {x["text"]: (x["finished"], x["failed"]) for x in v["patterns"]}; eq(got.get("select v from inv"), (1, 0), str(v)); eq(got.get("select v, ? from inv"), (3, 1), str(v)); eq(v["transactions"]["failed"], 1, str(v))
    with N.connect() as p: wait(lambda: N.roles()[0] == 1, 5, "roles"); wait(lambda: one(p, "select 1") and "database itself" in str(look(N)["servers"][0]["error"]), 5, "refused"); eq(look(N)["finished"], 0)
    for x in (M, N): x.p.kill(); procs.remove(x.p)
    say("queries are mirrored to a replica, but not to the primary by another name")

    # A result from a replica that is behind must not be used as if it were new.
    c.run("alter system set recovery_min_apply_delay = '2s'", "select pg_reload_conf()")
    with F.connect(True) as r, F.connect(True) as r2, F.connect() as p:
        slow = next(x for x in (r, r2) if at(x) == 3); v = one(p, "select v from inv")
        for i in range(1, 4):
            a.write(f"update inv set v = {v + i}"); time.sleep(1)  # Changes are announced a second time.
            assert one(slow, Q) < v + i, "the replica is not slow"; eq(one(p, Q), v + i, "old value from a slow replica")
    say("an old value read from a slow replica is not used for others")
    x = P.connect(True); y = P.connect(True); slow = x if at(x) == 3 else y
    c.run("alter system set recovery_min_apply_delay = '1h'", "select pg_reload_conf()"); n = [0]
    def more(): n[0] += 1; a.write(f"insert into t values ({n[0]})"); return P.roles() == (1, [2])
    wait(more, 15, "slow replica not used"); wait(lambda: lost(slow), 6, "its session ends")
    c.run("alter system reset recovery_min_apply_delay", "select pg_reload_conf()"); wait(lambda: P.roles() == (1, [2, 3]), 15, "caught up")
    time.sleep(4); eq(P.roles(), (1, [2, 3]), "replicas are not behind when nothing happens")
    say("a replica that is too far behind is left out until it has caught up")

    # Planned: the primary is stopped, the second is promoted, the first follows it.
    idle = P.connect(); one(idle, "select 1"); sh("docker", "stop", a.name)
    wait(lambda: P.roles()[0] is None, 10, "no primary"); t = time.time()
    try: P.connect(); raise AssertionError("connected without a primary")
    except psycopg.OperationalError as e: assert "cannot reach" in str(e) and "no primary: no server is writable" in open(P.log).read(), e
    assert 2 < time.time() - t < 6, "waits for a while"
    b.run("select pg_promote()"); took = wait(lambda: P.roles() == (2, [3]), 10, "roles"); wait(lambda: lost(idle), 5, "idle session ends"); eq(P.where(), 2)
    a.start(b, copy=False); wait(lambda: P.roles() == (2, [1, 3]), 15, "the former primary as a replica"); follows(F, b)
    say(f"planned switch: followed {took:.1f} s after the promotion, also with the changes")

    # A crash. The third is promoted, and the former primary comes back as it was: writable.
    with P.connect() as busy:
        sh("docker", "kill", b.name); wait(lambda: P.roles()[0] is None, 10, "primary missing is noticed")
        c.run("select pg_promote()"); t = time.time()
        def write():
            with P.connect() as w: w.execute("insert into t values (-1)"); return True
        wait(write, 20, "writes work again"); took = time.time() - t; eq(c.write("select count(*) from t where id = -1"), 1); wait(lambda: lost(busy), 8, "session on the dead server ends")
    follows(F, c, both=False)
    b.start(); wait(lambda: b.run("select not pg_is_in_recovery()"), 20, "former primary is back"); time.sleep(2)
    eq(P.roles()[0], 3); eq({P.where() for _ in range(5)}, {3}, "never the former primary")
    N = Proxy("new", [b.address, c.address]); wait(lambda: N.roles()[0] == 3, 10, "a proxy that starts now decides the same")
    say(f"crash: writes through the proxy {took:.1f} s after the promotion; the former primary is not used although it is writable")
    sh("docker", "stop", c.name); wait(lambda: P.roles()[0] is None, 10, "primary missing"); time.sleep(2); eq(P.roles(), (None, []), "still not the former primary")
    assert "promoted after it" in P.ctl("status") + open(P.log).read(); say("nor when the new one is gone")
    c.start(); b.start(c); a.start(c)
    wait(lambda: P.roles() == (3, [1, 2]), 20, "all back"); follows(F, c); say("all three work together again")


try:
    test(); bad = False
    for p in procs[-3:]: assert p.poll() is None, "FunCache has stopped"
    for f in os.listdir(TMP): assert not f.endswith(".log") or "panicked" not in open(f"{TMP}/{f}").read(), "panic in " + f
except BaseException:
    bad = True; print(f"FAILED {IMAGE}\n{traceback.format_exc()}")
    for n in ("main", "follow"):
        if os.path.exists(f"{TMP}/{n}.log"): print(n, "\n" + open(f"{TMP}/{n}.log").read()[-2500:])
print(f"{IMAGE}: {'FAILED' if bad else 'ok'}"); sys.exit(bad)
