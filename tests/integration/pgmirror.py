#!/usr/bin/env python3
"""Mirroring for PostgreSQL: queries and transactions of clients also run on another server, and clients never wait for it.

  pgmirror.py [IMAGE] [TEST...]    needs Docker, psycopg, asyncpg and target/debug/funcache (or FUNCACHE=...)

The other server is the same one behind a relay, which remembers what passes and can be slow, hang or be away.
The server listens on 127.0.0.1 only and has random passwords."""
import asyncio, atexit, json, os, re, secrets, socket, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
import asyncpg, psycopg

args = sys.argv[1:]
IMAGE = args.pop(0) if args and ":" in args[0] else "postgres:18"
PW, TMP = "pw" + secrets.token_hex(8), tempfile.mkdtemp()
NAME = f"fcpgmirror-{os.getpid()}"
procs, tests = [], []


def port():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


@atexit.register
def stop():
    [p.kill() for p in procs]; subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)


DB = port()
with open(os.open(f"{TMP}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: f.write(f"POSTGRES_PASSWORD={PW}\nPOSTGRES_INITDB_ARGS=--auth-host=scram-sha-256\n")
subprocess.run(["docker", "run", "-d", "--name", NAME, "--network", "host", "--env-file", f"{TMP}/env", IMAGE, "-c", "listen_addresses=127.0.0.1", "-c", f"port={DB}",
                "-c", "max_connections=300", "-c", "fsync=off"], check=True, capture_output=True)


def connect(p=DB, user="app", db="shop", **o):
    return psycopg.connect(host="127.0.0.1", port=p, user=user, password=PW, dbname=db, sslmode="disable", connect_timeout=10, autocommit=o.pop("autocommit", True), **{"prepare_threshold": None} | o)


for i in range(120):
    try: admin = connect(user="postgres", db="postgres"); break
    except psycopg.OperationalError as e: err = e; time.sleep(0.25)
else: sys.exit(f"the server does not start: {err}")
for d in ("shop", "blog"): admin.execute(f"create database {d}")
for u in ("app", "mir", "mon"): admin.execute(f"create role {u} login password '{PW}'")
admin.execute("grant pg_monitor to mon; alter role app set search_path = s1, public")
admin.close(); admin = connect(user="postgres")
admin.execute("""create schema s1; grant usage on schema s1 to public; grant all on schema public to public; alter default privileges grant select on tables to mir; alter default privileges grant all on tables to app;
  alter default privileges in schema s1 grant select on tables to mir; alter default privileges in schema s1 grant all on tables to app;
  create table t (id int primary key, a text); insert into t select i, 'row ' || i from generate_series(1, 9) i; create table s1.inside (a int); insert into s1.inside values (7);
  create table log (x int); create table secret (a int); insert into secret values (5); revoke all on secret from mir;
  create function f() returns int language plpgsql as $$ begin insert into log values (1); return 7; end $$; create function reads() returns bigint language plpgsql as $$ begin return (select count(*) from t); end $$""")
with connect(user="postgres", db="blog") as b: b.execute("create table post (a int); insert into post values (3); grant select on post to public")


class Relay:
    """Another address of the server."""
    def __init__(self): self.mode, self.by, self.socks, self.now, self.port = "ok", {}, set(), 0, port(); self.lock = threading.Lock(); self.listen()
    def listen(self):
        self.l = socket.create_server(("127.0.0.1", self.port), backlog=200); threading.Thread(target=self.accept, args=(self.l,), daemon=True).start()
    def accept(self, l):
        while True:
            try: c, _ = l.accept()
            except OSError: return
            b = socket.create_connection(("127.0.0.1", DB)); self.socks |= {c, b}
            for x in (c, b): x.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for a in ((c, b, True), (b, c, False)): threading.Thread(target=self.pump, args=a, daemon=True).start()
    def pump(self, a, b, up):
        with self.lock: self.now += up
        try:
            while d := a.recv(1 << 16):
                if up: self.by.setdefault(a, []).append(d)
                if up and self.mode == "slow": time.sleep(0.1)
                while self.mode == "hang": time.sleep(0.02)
                b.sendall(d)
        except OSError: pass
        with self.lock: self.now -= up
        for x in (a, b):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
    def away(self):
        self.l.shutdown(socket.SHUT_RDWR); self.l.close()
        for x in list(self.socks):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        self.socks.clear()
    def text(self): return [b"".join(x) for x in list(self.by.values())]
    def count(self, what): return sum(x.count(what.encode()) for x in self.text())


class Proxy:
    def __init__(self, R, more="", extra=""):
        self.port, self.admin = port(), port(); f = f"{TMP}/{self.port}"; a = json.dumps([f"127.0.0.1:{r.port}" for r in (R if isinstance(R, list) else [R])])
        open(f + ".toml", "w").write(f'protocol = "postgresql"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = "127.0.0.1:{DB}"\n{extra}\n[admin]\nlisten = "127.0.0.1:{self.admin}"\n'
                                     f'[mirror]\naddress = {a}\nuser = "mir"\npassword = "{PW}"\n{more}')
        self.f = f; self.p = subprocess.Popen([FC, "serve", "-c", f + ".toml"], stdout=open(f + ".log", "w"), stderr=subprocess.STDOUT, env=os.environ | {"FUNCACHE_LOG": "funcache=debug"}); procs.append(self.p)
        for _ in range(200):
            try: socket.create_connection(("127.0.0.1", self.admin), 1).close(); return
            except OSError: time.sleep(0.05)
        sys.exit("FunCache does not start: " + open(f + ".log").read())
    def connect(self, **o): return connect(self.port, **o)
    def ctl(self, *a): return subprocess.run([FC, "--admin", f"127.0.0.1:{self.admin}", "mirror", *a], capture_output=True, text=True, check=True).stdout
    def look(self): return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.admin}/v1/mirror", timeout=10).read())
    def quiet(self): until(lambda: (v := self.look())["waiting_bytes"] == 0 and v["transactions"]["open"] == 0, "done", 15)  # Counted from the client's thread on.


FC = os.path.abspath(os.environ.get("FUNCACHE", "target/debug/funcache"))
def test(f): tests.append(f); return f
def eq(a, b, msg=""):
    if a != b: raise AssertionError(f"{msg}: {str(a)[:900]} != {str(b)[:900]}")
def one(c, q, *a, **k): return c.execute(q, *a, **k).fetchone()[0]
def until(f, what, s=5):
    end = time.time() + s
    while not f():
        if time.time() > end: raise AssertionError(f"not within {s} s: {what}")
        time.sleep(0.01)
def errors(P): return [(p["last_error"]["code"], p["text"]) for p in P.look()["patterns"] if p["failed"]]


@test
def copies_selects():
    R = Relay(); P = Proxy(R); c = P.connect()
    def sent(what, n): until(lambda: R.count(what) >= n and P.look()["running"] == 0, f"{what}: {R.count(what)}"); time.sleep(0.05); eq(R.count(what), n, what)
    # Also what the cache answers.
    for _ in range(5): eq(one(c, "select a || 'one' from t where id = 1 /* sqlcache: ttl=1m */"), "row 1one")
    sent("'one'", 5); v = P.look(); eq((v["finished"], v["failed"], sum(v["dropped"].values())), (5, 0, 0)); assert v["patterns"][0]["avg_ms"] > 0 and v["servers"][0]["version"].startswith("PostgreSQL"), v
    # Not: writes, and what is about the session.
    for s in ("insert into log values (2) returning 'no1'", "select 'no2', a from t where id = 1 for update", "select 'no3', pg_backend_pid()", "create temp table tt as select 1 a", "select 'no4', a from tt",
              "select 'no5', set_config('work_mem', '5MB', false)", "select 'no6' into temp tt2"): c.execute(s)
    c = P.connect(); one(c, "select 'yes'"); sent("'yes'", 1); eq([R.count(f"'no{i}'") for i in range(1, 7)], [0] * 6)
    k = P.look()["skipped"]; eq((k["locking_read"], k["session_function"], k["temporary_table"], k["select_into"]), (1, 2, 1, 1), k)
    # Parameters, as text and binary. Without a name they are prepared each time, with one only once in each connection.
    for b in (False, True): eq(c.execute("select a, 'par' from t where id = %s", (2,), binary=b).fetchone(), ("row 2", "par"))
    sent("'par'", 2); n = connect(P.port, prepare_threshold=0)
    for i in range(10): eq(n.execute("select a, 'named' from t where id = %s", (i % 9 + 1,)).fetchone()[0], f"row {i % 9 + 1}"); time.sleep(0.01)
    until(lambda: any("named" in str(p) or p["finished"] == 12 for p in P.look()["patterns"]), "12 runs"); m, k = R.count("'named'"), P.look()["servers"][0]["connections"]; assert 1 <= m <= k < 10, (m, k)
    # The settings of the session go along, and the schemas that its user has by default.
    x = P.connect(options="-c DateStyle=German"); x.execute("set time zone 'Asia/Tokyo'"); eq(one(x, "select a from inside where 'set' = 'set'"), 7); sent("'set' = 'set'", 1)
    assert R.count("Asia/Tokyo") and R.count("German") and R.count('"s1", "public"'), R.text()
    eq(errors(P), [])
    # Another database.
    eq(one(P.connect(db="blog"), "select a from post where 'blog' = 'blog'"), 3); sent("'blog' = 'blog'", 1); eq(errors(P), [])
    # Functions run, but cannot write there; and the session goes on being mirrored.
    eq((one(c, "select reads()"), one(c, "select f()")), (9, 7)); until(lambda: errors(P), "error"); eq(errors(P), [("25006", "select f()")]); eq(one(admin, "select count(*) from log where x = 1"), 1); one(c, "select 'later'"); sent("'later'", 1)
    # An error there is none here.
    eq(one(c, "select a from secret where a = 5"), 5); until(lambda: len(errors(P)) == 2, "failed"); t = P.ctl(); assert "error 42501: permission denied for table secret" in t and "where a = 5" in t, t
    P.ctl("--queries", "misses")
    # The cache leaves sessions alone that have called a function, which may have changed settings.
    g, c = c, P.connect()
    for _ in range(4): one(c, "select 'miss' /* sqlcache: ttl=1m */"); one(c, "select 'uncached'"); one(g, "select reads(), 'fn'")
    sent("'miss'", 1); sent("'uncached'", 4); sent("'fn'", 4)
    P.ctl("off"); one(c, "select 'off'"); time.sleep(0.1); eq(R.count("'off'"), 0); until(lambda: R.now == 0, "closed"); P.ctl("on", "--percent", "300"); one(c, "select 'thrice'"); sent("'thrice'", 3)


@test
def transactions():
    """Those of clients are transactions there, too, on one connection, and as long."""
    R = Relay(); P = Proxy(R, 'connections = 6\nmax_wait = "500ms"\n'); c = P.connect(); trx = lambda: P.look()["transactions"]
    def told(x): return [m.decode() for m in re.findall(rb"(BEGIN(?: ISOLATION LEVEL [A-Z ]+[A-Z])?|COMMIT|ROLLBACK|SET TRANSACTION ISOLATION LEVEL [A-Z ]+[A-Z]|'t\d+')", x)]
    def units():
        out = []
        for x in R.text():
            now = []
            for w in told(x):
                now.append(w)
                if w in ("COMMIT", "ROLLBACK") or w[0] == "'" and len(now) == 1: out.append(now); now = []
            out += [now] * bool(now)
        return sorted(out)
    def gets(want, f, wait=5):
        P.quiet(); R.by.clear(); f(); end = time.time() + wait
        while len(units()) < len(want) and time.time() < end: time.sleep(0.02)
        P.quiet(); time.sleep(0.03); eq(units(), sorted(want))
    def runs(*all): return lambda: [c.execute(s) for s in all]
    L = "BEGIN ISOLATION LEVEL "
    gets([["BEGIN", "'t1'", "'t2'", "COMMIT"]], runs("begin", "select 't1'", "insert into log values (3)", "select 't2'", "commit"))
    gets([[L + "REPEATABLE READ", "'t1'", "ROLLBACK"], ["'t3'"]], runs("begin isolation level repeatable read read only", "select 't1'", "rollback", "select 't3'"))
    gets([["BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "'t1'", "COMMIT"]], runs("start transaction", "set transaction isolation level serializable", "select 't1'", "end"))
    gets([[L + "REPEATABLE READ", "'t1'", "COMMIT"], [L + "REPEATABLE READ", "'t2'", "COMMIT"], ["BEGIN", "'t3'", "COMMIT"]],
         runs("begin isolation level repeatable read", "select 't1'", "commit and chain", "select 't2'", "commit", "begin", "select 't3'", "commit"))
    gets([[L + "SERIALIZABLE", "'t1'", "COMMIT"], ["BEGIN", "'t2'", "COMMIT"]],
         runs("set session characteristics as transaction isolation level serializable", "begin", "select 't1'", "commit", "reset all", "begin", "select 't2'", "commit"))
    # BEGIN inside of a transaction does nothing. A failed query of the client, and a savepoint.
    def failing():
        for s in ("begin", "begin", "select 't1'", "savepoint a"): c.execute(s)
        try: c.execute("select 't2', 1 / (id - id) from t")
        except psycopg.errors.DivisionByZero: pass
        try: c.execute("select 't4'"); raise AssertionError("no error")
        except psycopg.errors.InFailedSqlTransaction: pass
        for s in ("rollback to savepoint a", "select 't3'", "commit"): c.execute(s)
    gets([["BEGIN", "'t1'", "'t2'", "ROLLBACK"], ["BEGIN", "'t3'", "COMMIT"]], failing); eq([e[0] for e in errors(P)], ["22012"])
    # An error there only: what follows runs all the same.
    gets([["BEGIN", "'t1'", "ROLLBACK"], ["BEGIN", "'t2'", "COMMIT"]], runs("begin", "select 't1', a from secret", "select 't2'", "commit"))
    # Settings that change inside, for the transaction only.
    gets([["BEGIN", "'t1'", "'t2'", "COMMIT"], ["'t3'"]], runs("begin", "select 't1'", "set local search_path = s1", "select 't2', a from inside", "commit", "select 't3'")); eq(len(errors(P)), 2, errors(P))
    # By the driver: psycopg starts it with the first query, and the end of the connection ends it.
    x = P.connect(autocommit=False); x.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    gets([[L + "REPEATABLE READ", "'t1'", "'t2'", "COMMIT"]], lambda: [x.execute("select 't1', a from t where id = %s", (1,)), x.execute("select 't2'"), x.commit()])
    gets([[L + "REPEATABLE READ", "'t3'", "COMMIT"]], lambda: [x.execute("select 't3'"), x.close()])
    async def other():
        a = await asyncpg.connect(host="127.0.0.1", port=P.port, user="app", password=PW, database="shop", ssl=False)
        async with a.transaction(isolation="serializable"): eq(await a.fetchval("select a || 't1' from t where id = $1", 3), "row 3t1"); eq(await a.fetchval("select 't2'"), "t2")
        await a.close()
    gets([[L + "SERIALIZABLE", "'t1'", "'t2'", "COMMIT"]], lambda: asyncio.run(other()))
    # As long as that of the client.
    n = trx()["finished"]; c.execute("begin"); until(lambda: trx()["open"] == 1, "open"); time.sleep(0.8); eq((trx()["open"], trx()["finished"]), (1, n)); c.execute("commit"); until(lambda: trx()["finished"] == n + 1, "finished"); assert trx()["max_ms"] > 800
    # More than connections: whole ones are left out.
    cs = [P.connect() for _ in range(10)]; before = P.look()["dropped"]; R.by.clear()
    for x in cs: x.execute("begin")
    until(lambda: trx()["open"] == 6, "six"); time.sleep(0.7)
    for x in cs: x.execute("select 't5'"); x.execute("commit")
    P.quiet(); d = P.look()["dropped"]; eq((R.count("'t5'"), d["late"] - before["late"], d["transaction"] - before["transaction"]), (6, 4, 4)); eq(P.look()["waiting_bytes"], 0)
    P.ctl("--transactions", "false"); gets([["'t1'"]], runs("begin", "select 't1'", "commit")); P.ctl("--transactions", "true")
    c.execute("begin"); until(lambda: trx()["open"] == 1, "open"); P.ctl("off"); until(lambda: trx()["open"] == 0 and R.now == 0, "ended"); P.ctl("on"); c.execute("commit")
    c.execute("begin"); c.execute("select 't1'"); until(lambda: trx()["open"] == 1, "open"); time.sleep(0.1); R.away(); R.listen(); c.execute("select 't2'"); until(lambda: trx()["open"] == 0, "broken"); c.execute("commit")
    until(lambda: not P.look()["transactions"]["open"], "none"); time.sleep(1.1); gets([["BEGIN", "'t4'", "COMMIT"]], runs("begin", "select 't4'", "commit"))


def msg(k, b=b""): return k + (len(b) + 4).to_bytes(4, "big") + b
def raw(P):
    """A connection without a driver, to send what some of them send."""
    s = socket.create_connection(("127.0.0.1", P.port)); u = b"".join(x.encode() + b"\0" for x in ("user", "app", "database", "shop")) + b"\0"
    s.sendall((len(u) + 8).to_bytes(4, "big") + (196608).to_bytes(4, "big") + u); f = s.makefile("rb")
    def answers(n=1):
        out = []
        while n:
            k = f.read(1); b = f.read(int.from_bytes(f.read(4), "big") - 4); out.append((k, b)); n -= k == b"Z"
            if k == b"E": raise AssertionError(b)
        return out
    return s, f, answers


@test
def batches():
    """Drivers such as that of Java send BEGIN and the first query together."""
    import base64, hashlib, hmac
    R = Relay(); P = Proxy(R); s, f, answers = raw(P)
    def read(): k = f.read(1); return k, f.read(int.from_bytes(f.read(4), "big") - 4)
    k, b = read(); assert b"SCRAM-SHA-256" in b, b; first = "n=,r=" + secrets.token_hex(9); s.sendall(msg(b"p", b"SCRAM-SHA-256\0" + (len(first) + 3).to_bytes(4, "big") + b"n,," + first.encode()))
    sv = read()[1][4:].decode(); a = dict(x.split("=", 1) for x in sv.split(",")); last = "c=biws,r=" + a["r"]; mac = lambda k, t: hmac.new(k, t, hashlib.sha256).digest()
    key = mac(hashlib.pbkdf2_hmac("sha256", PW.encode(), base64.b64decode(a["s"]), int(a["i"])), b"Client Key"); sign = mac(hashlib.sha256(key).digest(), f"{first},{sv},{last}".encode())
    s.sendall(msg(b"p", f"{last},p={base64.b64encode(bytes(x ^ y for x, y in zip(key, sign))).decode()}".encode())); answers()
    def run(q, name=b"", portal=b"", rows=0, parse=True): return (msg(b"P", name + b"\0" + q.encode() + b"\0\0\0") if parse else b"") + msg(b"B", portal + b"\0" + name + b"\0" + bytes(6)) + msg(b"D", b"P" + portal + b"\0") + msg(b"E", portal + b"\0" + rows.to_bytes(4, "big"))
    sync = msg(b"S")
    s.sendall(run("BEGIN") + run("select 'b1' from t", b"S_1", b"C_1", 2) + sync); eq(sum(k == b"D" for k, _ in answers()), 2)
    s.sendall(msg(b"E", b"C_1\0" + (100).to_bytes(4, "big")) + sync); eq(sum(k == b"D" for k, _ in answers()), 7)
    s.sendall(run("", b"S_1", b"C_2", 2, False) + sync); answers(); s.sendall(run("select 'b2'") + run("COMMIT") + sync); answers(); P.quiet()
    x = [x for x in R.text() if b"'b1'" in x]; eq(len(x), 1); eq([m.decode() for m in re.findall(rb"(BEGIN|COMMIT|'b\d'|B\0\0\0.\0fc\d)", x[0], re.S)], ["BEGIN", "'b1'", "B\0\0\0\x0f\0fc1", "B\0\0\0\x0f\0fc1", "'b2'", "COMMIT"], x)
    eq(x[0].count(b"'b1'"), 1); eq(errors(P), []); v = {p["text"]: p["finished"] for p in P.look()["patterns"]}; eq(v.get("select ? from t"), 2, v)
    # With Flush, several at once are only passed on, and counted.
    s.sendall(run("select 'b3'") + msg(b"H") + run("select 'b4'") + sync); answers(); eq(P.look()["skipped"]["pipeline"], 2); eq(R.count("'b3'"), 0)
    s.sendall(msg(b"Q", b"begin; select 'b5'; commit\0")); answers(); s.sendall(msg(b"Q", b"select 'b6'\0")); answers(); until(lambda: R.count("'b6'") == 1, "b6"); P.quiet(); eq(errors(P), [])


@test
def never_holds_up_clients():
    R = Relay(); P = Proxy(R, 'connections = 8\nmax_wait = "300ms"\ntimeout = "2s"\nmax_memory = "64KB"\n'); cs = [P.connect() for _ in range(20)]
    def load(s, what):
        end, n, worst = time.time() + s, [0] * 20, [0] * 20
        def go(i):
            while time.time() < end: t = time.time(); eq(one(cs[i], f"select a || '{what}' from t where id = 1"), "row 1" + what); worst[i] = max(worst[i], time.time() - t); n[i] += 1
        with ThreadPoolExecutor(20) as x: list(x.map(go, range(20)))
        return sum(n), max(worst)
    base, w = load(1, "good"); P.quiet(); v = P.look(); eq(v["finished"] + sum(v["dropped"].values()), base); assert v["finished"] > 0 and not v["failed"], v; out = [f"good {base}/{w * 1e3:.0f}ms"]
    for mode in ("slow", "hang"):
        R.mode = mode; n, w = load(1.5, mode); out.append(f"{mode} {n}/{w * 1e3:.0f}ms"); v = P.look(); assert n > base / 3 and w < 0.5 and v["waiting_bytes"] <= 64 << 10, (mode, n, w, v)
        assert v["dropped"]["late"] + v["dropped"]["full"] > n / 2, v["dropped"]
    R.mode = "ok"; R.away(); n, w = load(1.5, "away"); out.append(f"away {n}/{w * 1e3:.0f}ms"); assert n > base / 3 and w < 0.5, (n, w); until(lambda: P.look()["dropped"]["unreachable"] and P.look()["servers"][0]["error"], "unreachable")
    R.listen(); until(lambda: one(cs[0], "select 'back'") and R.count("'back'"), "back again", 12); until(lambda: P.look()["waiting_bytes"] == 0 and not P.look()["servers"][0]["error"], "ok"); return ", ".join(out)


@test
def several_nodes():
    Rs = [Relay() for _ in range(3)]; P = Proxy(Rs, "connections = 12\n"); cs = [P.connect() for _ in range(24)]; done = lambda: [s["finished"] for s in P.look()["servers"]]
    def load(trx):
        before = done()
        def go(c):
            for _ in range(40):
                if trx: c.execute("begin")
                c.execute("select a from t where id = 1")
                if trx: c.execute("commit")
                time.sleep(0.002)
        with ThreadPoolExecutor(24) as x: list(x.map(go, cs))
        P.quiet(); return [a - b for a, b in zip(done(), before)]
    out = [load(False), load(True)]
    for x in out: assert sum(x) > 860 and max(x) < 1.3 * min(x), out
    Rs[1].away(); load(False); x = load(True); out.append(x); assert x[1] == 0 and sum(x) > 860 and max(x) < 1.3 * min(x[0], x[2]), out
    return str(out)


@test
def not_to_the_database_itself():
    R = Relay(); P = Proxy(R, extra=f'monitor.user = "mon"\nmonitor.password = "{PW}"\n'); c = P.connect()
    until(lambda: json.loads(subprocess.run([FC, "--admin", f"127.0.0.1:{P.admin}", "servers", "--json"], capture_output=True, text=True).stdout or "[]"), "monitored"); time.sleep(1)
    until(lambda: one(c, "select 'self'") and "database itself" in str(P.look()["servers"][0]["error"]), "refused"); eq((P.look()["finished"], R.count("'self'")), (0, 0))


def main():
    chosen = [t for t in tests if not args or t.__name__ in args]
    def run(t):
        t0 = time.time()
        try: note, e = t(), None
        except Exception: note, e = None, traceback.format_exc()
        print(f"{'ok    ' if not e else 'FAILED'} {t.__name__} {time.time() - t0:.1f} s {note or ''}" + (f"\n{e}" if e else ""), flush=True); return e
    # Those that measure are alone.
    alone = {never_holds_up_clients, several_nodes}
    with ThreadPoolExecutor(4) as x: r = list(x.map(run, [t for t in chosen if t not in alone]))
    r += [run(t) for t in chosen if t in alone]
    for p in procs:
        if p.poll() is not None: r.append("stopped"); print("FunCache has stopped")
    if any(r): os.system(f"grep -A3 panicked {TMP}/*.log")
    print(f"{IMAGE}: {len(r) - sum(map(bool, r))} of {len(r)} ok"); sys.exit(any(r))


main()
