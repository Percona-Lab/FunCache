#!/usr/bin/env python3
"""Caching for PostgreSQL: what comes from the cache must be, byte for byte, what the server would have said.

  pgcache.py [IMAGE] [TEST...]    needs Docker, psycopg, asyncpg and target/debug/funcache (or FUNCACHE=...)

The server listens on 127.0.0.1 only and has random passwords. Tests run at the same time where they can."""
import asyncio, atexit, json, os, re, secrets, socket, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.request
from concurrent.futures import ThreadPoolExecutor
import asyncpg, psycopg
from psycopg import sql as _
from ports import free_port as port
from balancer import Balancer, replaced

args = sys.argv[1:]
IMAGE = args.pop(0) if args and ":" in args[0] else "postgres:18"
VERSION = int(re.search(r":(\d+)", IMAGE).group(1))
PW, TMP = "pw" + secrets.token_hex(8), tempfile.mkdtemp()
NAME = f"fcpgcache{VERSION}-{os.getpid()}"
procs = []


@atexit.register
def stop():
    [p.kill() for p in procs]
    subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)


DB = port()
with open(os.open(f"{TMP}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: f.write(f"POSTGRES_PASSWORD={PW}\nPOSTGRES_HOST_AUTH_METHOD=password\n")
subprocess.run(["docker", "run", "-d", "--name", NAME, "--network", "host", "--env-file", f"{TMP}/env", IMAGE, "-c", "listen_addresses=127.0.0.1", "-c", f"port={DB}",
                "-c", "wal_level=logical", "-c", "max_connections=200", "-c", "fsync=off"], check=True, capture_output=True)


def connect(p=DB, user="app", **o):
    return psycopg.connect(host="127.0.0.1", port=p, user=user, password=PW, dbname=o.pop("dbname", "shop"), sslmode="disable", connect_timeout=10, autocommit=o.pop("autocommit", True), prepare_threshold=1000, **o)


for i in range(120):
    try: admin = connect(user="postgres", dbname="postgres"); break
    except psycopg.OperationalError as e: err = e; time.sleep(0.25)
else: sys.exit(f"the server does not start: {err}")
admin.execute("create database shop")
for u in ("app", "other", "fetcher", "team1", "team2"): admin.execute(f"create role {u} login password '{PW}'")
admin.close(); admin = connect(user="postgres")
admin.execute("grant all on schema public to public; create schema s1; create schema s2; grant all on schema s1, s2 to public")
admin.execute("alter default privileges grant all on tables to public; alter default privileges in schema public grant all on tables to public")


class Proxy:
    def __init__(self, name, extra="", rules=""):
        self.name, self.port, self.admin = name, port(), port()
        f = f"{TMP}/{name}"
        open(f + ".rules", "w").write(rules)
        open(f + ".toml", "w").write(f'protocol = "postgresql"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = "127.0.0.1:{DB}"\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\n{extra}')
        self.log = f + ".log"
        self.p = subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT,
                                  env=os.environ | {"RUST_LOG": "funcache=debug"})
        procs.append(self.p)
        for _ in range(200):
            try: [socket.create_connection(("127.0.0.1", p), 1).close() for p in (self.admin, self.port)]; return
            except OSError: time.sleep(0.05)
        sys.exit("FunCache does not start: " + open(self.log).read())

    def connect(self, user="app", **o): return connect(self.port, user, **o)

    def http(self, method, path, body=None):
        r = urllib.request.Request(f"http://127.0.0.1:{self.admin}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"}, method=method)
        b = urllib.request.urlopen(r, timeout=10).read(); return json.loads(b) if b else None

    def explain(self, q, user="app"): return self.http("POST", "/v1/explain", {"sql": q, "user": user, "database": "shop"})


def tap(target):
    """A proxy that prints the types of messages."""
    l = socket.create_server(("127.0.0.1", 0))
    def way(a, b, name, skip):
        buf = b""
        while r := a.recv(65536):
            b.sendall(r); buf += r
            if skip and len(buf) >= 4: n = struct.unpack("!I", buf[:4])[0]; buf = buf[n:]; skip = False
            while len(buf) >= 5:
                n = 1 + struct.unpack("!I", buf[1:5])[0]
                if len(buf) < n: break
                print(name, buf[:min(n, 120)], flush=True); buf = buf[n:]
    def go():
        while True:
            c = l.accept()[0]; s = socket.create_connection(("127.0.0.1", target))
            threading.Thread(target=way, args=(c, s, ">", True), daemon=True).start(); threading.Thread(target=way, args=(s, c, "   <", False), daemon=True).start()
    threading.Thread(target=go, daemon=True).start(); return l.getsockname()[1]


def eq(a, b, msg=""):
    if a != b: raise AssertionError(f"{msg}: {str(a)[:300]} != {str(b)[:300]}")
def ne(a, b, msg=""):
    if a == b: raise AssertionError(f"{msg}: both {str(a)[:300]}")
def one(c, q, *a, **k): return c.execute(q, *a, **k).fetchone()[0]
def many(n, f):
    with ThreadPoolExecutor(n) as x: return list(x.map(f, range(n)))


def table(name, rows=5, slow=0, schema="public"):
    """A table, and a view on it that tells each time the server runs it: column u."""
    # The functions are marked STABLE, which is not true, so that nothing but the test knows.
    admin.execute(f"create table {schema}.{name}(id int primary key, a int, t text); insert into {schema}.{name} select i, i * 10, 'row ' || i from generate_series(1, {rows}) i")
    admin.execute(f"create view {schema}.{name}_v as select id, a, t, gen_random_uuid()::text u{', pg_sleep(%s)::text z' % slow if slow else ''} from {schema}.{name}")
    return f"{name}_v"


tests = []
def test(f): tests.append(f); return f


# The protocol, byte for byte.

class Raw:
    """A client that sends exactly what it is told."""
    def __init__(self, p, user="app"):
        self.s = socket.create_connection(("127.0.0.1", p), 10); self.s.settimeout(15); self.b = b""
        b = struct.pack("!I", 3 << 16) + b"user\0" + user.encode() + b"\0database\0shop\0\0"
        self.s.sendall(struct.pack("!I", len(b) + 4) + b)
        while True:
            k, m = self.message()
            if k == b"R" and m[:4] == b"\0\0\0\3": self.s.sendall(msg("p", PW.encode() + b"\0"))
            if k == b"E": raise Exception(m)
            if k == b"Z": break
    def message(self):
        while len(self.b) < 5 or len(self.b) < 1 + struct.unpack("!I", self.b[1:5])[0]:
            r = self.s.recv(1 << 16)
            if not r: raise Exception("closed")
            self.b += r
        n = 1 + struct.unpack("!I", self.b[1:5])[0]
        m, self.b = self.b[:n], self.b[n:]
        return m[:1], m[5:]
    def go(self, *messages, until=None):
        """Send, and return everything up to the last ReadyForQuery."""
        b = b"".join(messages); self.s.sendall(b)
        # After a Flush, nothing says how much will come: ask with the next request.
        n = until or sum(m[:1] in b"QS" for m in messages)
        out = []
        while n:
            k, m = self.message()
            if k == b"E": m = re.sub(rb"\0[LFRPW][^\0]*", b"", m)
            out.append((k, m)); n -= k == b"Z"
        return out


def msg(k, b=b""): return k.encode() + struct.pack("!I", len(b) + 4) + b
def Q(q): return msg("Q", q.encode() + b"\0")
def P(q, name="", types=()): return msg("P", name.encode() + b"\0" + q.encode() + b"\0" + struct.pack(f"!H{len(types)}I", len(types), *types))
def B(*v, stmt="", portal="", binary=False): return msg("B", portal.encode() + b"\0" + stmt.encode() + b"\0" + struct.pack("!HH", 0, len(v)) +
                                                        b"".join(struct.pack("!i", -1) if x is None else struct.pack("!i", len(x)) + x.encode() for x in v) + struct.pack("!Hh", 1, int(binary)))
def D(portal=""): return msg("D", b"P" + portal.encode() + b"\0")
def DS(stmt=""): return msg("D", b"S" + stmt.encode() + b"\0")
def E(n=0, portal=""): return msg("E", portal.encode() + b"\0" + struct.pack("!I", n))
def C(name="", kind="S"): return msg("C", kind.encode() + name.encode() + b"\0")
S, H = msg("S"), msg("H")


@test
def same_bytes(X):
    table("by")
    h = "/* sqlcache: ttl=60s, prefetch=off */ "
    sel, par = h + "select id, a, t from by order by id", h + "select id, a, t from by where id = $1"
    resume = h + "select id from by order by id"
    scripts = {
        "simple": [[Q(sel)]] * 3,
        "unnamed": [[P(par), B("1"), D(), E(), S], [P(par), B("2"), D(), E(), S], [P(par), B("1"), D(), E(), S]],
        "without Describe": [[P(par), B("1"), E(), S]] * 2 + [[P(par), B("1"), D(), E(), S]] * 2,
        "Describe of the statement": [[P(par), DS(), B("1"), E(), S]] * 2 + [[P(par), B("1"), DS(), E(), S]] * 2,
        "named": [[P(par, "a"), DS("a"), S], [B("1", stmt="a"), E(), S], [B("1", stmt="a"), D(), E(), S], [B("1", stmt="a"), E(), S], [B("3", stmt="a"), E(), S]],
        "named at once": [[P(par, "b"), B("1", stmt="b"), D(), E(), S], [B("2", stmt="b"), D(), E(), S], [B("1", stmt="b"), D(), E(), S], [DS("b"), S], [P(par, "b"), S], [B("4", stmt="b"), E(), S]],
        "statement is prepared after a hit": [[P(par), B("1"), D(), E(), S], [B("4"), D(), E(), S], [B("5"), E(), C(kind="P"), S], [DS(), S]],
        "no statement after a simple query": [[P(par), B("1"), E(), S], [Q("select 1")], [B("1"), E(), S]],
        "closed": [[P(par, "c"), B("1", stmt="c"), E(), S], [C("c"), S], [B("1", stmt="c"), E(), S], [P(par, "c"), B("1", stmt="c"), E(), S]],
        "deallocated": [[P(par, "d"), B("1", stmt="d"), E(), S], [Q("deallocate d")], [B("1", stmt="d"), E(), S], [P(par, "d"), B("1", stmt="d"), E(), S], [Q("deallocate all")], [B("2", stmt="d"), E(), S]],
        "executed by name": [[P(par, "e"), B("1", stmt="e"), E(), S], [Q("execute e(2)")]],
        "binary": [[P(par), B("1", binary=True), D(), E(), S]] * 2,
        "portal closed": [[P(par), B("1"), D(), E(), C(kind="P"), S]] * 3,
        "resume then read all": [[P(resume), B(), D(), E(2), E(), S], [P(resume), B(), D(), E(), S]] * 2,
        "empty and NULL": [[P(h + "select $1::text from by where id=1"), B(v), D(), E(), S] for v in ("", None, "x", None, "")],
        "row limit": [[P(sel), B(), D(), E(2), S]] * 3,
        "NULL": [[P(h + "select $1::int, $2::text"), B(None, "x"), D(), E(), S], [P(h + "select $1::int, $2::text"), B("1", None), D(), E(), S]] * 2,
        "types": [[P(h + "select $1", types=[t]), B("7"), D(), E(), S] for t in (23, 25, 23, 25)],
        "errors": [[Q(h + "select 1 / (id - 1) from by")]] * 2 + [[P(par), B("x"), D(), E(), S]] * 2 + [[P(h + "select nothing from by"), B(), D(), E(), S]] * 2 + [[P(par, "f"), B("x", stmt="f"), E(), S], [B("1", stmt="f"), E(), S]],
        "no rows": [[P(par), B("99"), D(), E(), S]] * 2 + [[Q(h + "select * from by where false")]] * 2,
        "in a transaction": [[Q("begin")], [P(par), B("1"), D(), E(), S], [Q(sel)], [Q("bad")], [Q(sel)], [P(par), B("1"), D(), E(), S], [Q("rollback")], [Q(sel)]],
        "two in one": [[P(par), B("1"), E(), B("2"), E(), S], [P(par), B("1"), E(), S, P(par), B("2"), E(), S], [Q(sel), Q(sel)]],
        "with BEGIN": [[P("begin"), B(), E(), P(par), B("1"), D(), E(), S], [P(par), B("1"), D(), E(), S], [P("commit"), B(), E(), S], [P(par), B("1"), D(), E(), S]],
        "several statements": [[Q(sel + "; " + sel)], [Q("")], [Q(";")], [Q("/* nothing */")], [P(""), B(), D(), E(), S]],
        "Flush": [[P(par, "h"), DS("h"), H, B("1", stmt="h"), E(), S], [B("1", stmt="h"), E(), S], [B("1", stmt="h"), E(), S]],
        "Flush after Parse": [[P(par, "i"), H], [B("1", stmt="i"), E(), S], [P(par), DS(), H], [B("1"), E(), S], [P(par), DS(), H], [B("2"), E(), S], [Q("begin")], [P(par), DS(), H], [B("1"), E(), S], [Q("commit")]],
        "Flush after a wrong Parse": [[P("select nothing from by"), DS(), H, B("1"), E(), S], [P(par, "j"), DS("j"), H, B("1", stmt="j"), E(), S], [P(par, "j"), DS("j"), H, B("1", stmt="j"), E(), S], [B("1", stmt="j"), E(), S],
                                      [Q("begin")], [P("bad"), H, S], [P(par), H, S], [Q("rollback")]],
        "unnamed after a cached query": [[P(par), B("1"), E(), S], [Q(sel)], [B("1"), E(), S], [P(par), S], [Q(sel)], [DS(), H, S], [P(par), S], [B("1"), E(), S]],
        "Flush and something else": [[P(par, "k"), DS("a"), H, S], [P(par), H, Q(sel)], [B("1"), E(), S], [P(par), DS(), H, C(), S], [B("1"), E(), S], [P(par), DS(), H, B("1"), D(), H, E(1), H, E(1), S]],
        "notice": [[Q("do $$ begin raise notice 'x'; end $$")], [Q(sel)]],
        "large": [[Q(h + "select repeat('x', 300000), g from generate_series(1, 9) g")]] * 2 + [[P(h + "select $1::text"), B("y" * 200000), E(), S]] * 2,
        "too large to keep": [[Q(h + "select repeat('x', 3000000), g from generate_series(1, 9) g")]] * 2,
        "very long statement": [[Q(h + "select '" + "z" * 2000000 + "'")], [P(par, "l"), B("1", stmt="l"), E(), S], [B("1", stmt="l"), E(), S]],
        "settings come with the result": [[Q("set datestyle = 'German'")], [Q(h + "select date '2020-02-01'")], [Q("reset datestyle")], [Q(h + "select date '2020-02-01'")]],
        "COPY": [[Q("copy (select 1) to stdout")], [Q("create temp table cp(i int)")], [Q("copy cp from stdin"), msg("d", b"1\n"), msg("c")], [Q("select i + 0 from cp")]],
    }
    for what, steps in scripts.items():
        want = Raw(DB); x = [Raw(X.port), Raw(X.port)]
        for i, s in enumerate(steps):
            w = want.go(*s)
            for n, c in enumerate(x): eq(c.go(*s), w, f"{what}, step {i + 1}, client {n + 1}")
    t = X.http("GET", "/v1/status")["totals"]
    assert t["hit_local"] > 60, t


@test
def drivers(X):
    v = table("dr")
    q = f"/* sqlcache: ttl=60s */ select u from {v} where id = "
    with X.connect() as a, X.connect() as b:
        eq(len({one(c, q + "%s", [1], prepare=p) for c in (a, b) for p in (False, True, True, None)}), 1, "psycopg")
        eq(len({one(c, q + "2") for c in (a, b)}), 1, "psycopg without parameters")
        ne(one(a, q + "%s", [1]), one(a, q + "%s", [2]))
        # Another format of the result.
        x = a.cursor(binary=True).execute(q + "%s", [1]).fetchone()[0]
        eq(x, b.cursor(binary=True).execute(q + "%s", [1]).fetchone()[0])
        with a.pipeline(): r = [a.execute(q + "%s", [i]) for i in (1, 2, 3)]
        eq(len({x.fetchone()[0] for x in r}), 3)
    async def go():
        c, d = [await asyncpg.connect(host="127.0.0.1", port=X.port, user="app", password=PW, database="shop", ssl="disable") for _ in range(2)]
        p, p2 = await c.prepare(q + "$1"), await d.prepare(q + "$1")
        r = {await x.fetchval(3) for x in (p, p2, p, p2)} | {await c.fetchval(q + "$1", 3)}
        async with c.transaction(): r2 = await c.fetchval(q + "$1", 3)
        await c.close(); await d.close(); return r, r2
    r, r2 = asyncio.run(go())
    eq(len(r), 1, "asyncpg"); assert r2 not in r, "in a transaction"


@test
def time_to_live(X):
    v = table("tl")
    with X.connect() as c, X.connect() as d:
        q = f"/* sqlcache: ttl=1s, prefetch=off */ select u from {v} where id=1"
        a = one(c, q); eq(one(d, q), a); time.sleep(1.1); b = one(d, q); ne(a, b); eq(one(c, q), b)
        ne(one(c, q.replace("ttl=1s", "ttl=1s, refresh")), b)
        ne(one(c, f"select u from {v} where id=1"), one(c, f"select u from {v} where id=1"), "nobody has asked for it")
        ne(one(c, f"/* sqlcache: off */ select u from {v}"), one(c, f"/* sqlcache: off */ select u from {v}"))
        eq(one(c, f"select u from {v} where id=2 -- sqlcache: ttl=9s"), one(c, f"select u from {v} where id=2 -- sqlcache: ttl=9s"))
        eq(one(c, f"/*+ sqlcache: ttl=9s */ select u from {v} where id=3"), one(c, f"/* sqlcache: ttl=9s */ select u from {v} where id=3"))


@test
def rules(X):
    v = table("ru"); w = table("ru2"); table("ru", schema="s1")
    same = lambda c, q: one(c, q) == one(c, q)
    with X.connect() as c, X.connect("other") as o:
        assert not same(c, f"select u from {v}")
        X.http("PUT", f"/v1/rules/tables/shop.public.{v}", {"ttl": "60s"}); time.sleep(0.1)
        assert same(c, f"select u from {v}") and same(c, f"select u from public.{v}")
        eq(one(c, f"select u from {v}"), one(c, f'SELECT  u FROM {v} /* x */')) if False else None
        assert not same(c, f"select u from s1.{v}"), "another schema"
        assert not same(c, f"select a.u from {v} a, {w}"), "a table without a rule"
        assert not same(c, f"select u from {v} where now() > '2000-01-01'"), "nondeterministic"
        X.http("PUT", f"/v1/rules/tables/shop.s1.*", {"ttl": "60s"}); time.sleep(0.1)
        assert same(c, f"select u from s1.{v}")
        c.execute("set search_path = s1, public")
        eq(one(c, f"select u from {v}"), one(c, f"select u from {v}")); ne(one(c, f"select u from {v}"), one(o, f"select u from {v}"))
        assert not same(o, f"select u from {w}")
        X.http("PUT", "/v1/rules/users/other", {"ttl": "60s"}); time.sleep(0.1)
        assert same(o, f"select u from {w}"), "rule for the user"
        assert not same(o, "select gen_random_uuid()"), "no table"
        assert not same(o, f"select (select gen_random_uuid()) from {w}"), "nondeterministic"
        assert same(o, f"select u, relname from {w}, pg_class where oid = 1259") is False, "system tables"
        q = f"select u from {w} where id = 4"
        assert not same(c, q)
        c.execute("set search_path = s2, s1, public"); assert not same(c, q), "s1.* has a rule, but the table is in public"
        admin.execute(f"create view s1.{w} as select 4 id, gen_random_uuid()::text u")
        # A result that starts in the same millisecond as the session's own change could be older than it, and is not used.
        c.execute("create table s1.nothing(i int)"); time.sleep(0.002); assert same(c, q), "now it is in s1"
        admin.execute(f"drop view s1.{w}"); c.execute("drop table s1.nothing"); X.http("POST", "/v1/flush", {"table": f"shop.s1.{w}"}); time.sleep(0.1); assert not same(c, q)
        X.http("PUT", "/v1/rules/queries/" + X.explain(q)["id"], {"ttl": "60s"}); time.sleep(0.1)
        assert same(c, q) and same(c, q.replace("4", "5")), "rule for the pattern"
        e = X.explain(f"select * from {v}"); eq(e["cached"], True)
        for bad in ("shop.x", "x", "a.b.c.d"):
            try: X.http("PUT", f"/v1/rules/tables/{bad}", {"ttl": "1s"}); raise AssertionError(bad)
            except urllib.error.HTTPError as e: eq(e.code, 400)
        a = one(c, q); X.http("POST", "/v1/flush", {"table": f"shop.public.{w}"}); time.sleep(0.1); ne(one(c, q), a)


@test
def rules_while_others_change_tables(X):
    """The rule is for a schema that is searched, but the table is in another one. DDL makes FunCache forget at any moment what it knows about that."""
    v = table("amid"); admin.execute("create schema s3; grant all on schema s3 to public"); X.http("PUT", "/v1/rules/tables/shop.s3.*", {"ttl": "60s"}); time.sleep(0.1)
    q, end = f"select u from {v} where id = 4", time.time() + 5
    def ddl(i):
        with X.connect() as d:
            while time.time() < end: d.execute(f"create table s2.amid{i}(a int)"); d.execute(f"drop table s2.amid{i}")
    def ask(_):
        with X.connect() as c:
            c.execute("set search_path = s2, s3, public"); n = 0
            while time.time() < end: ne(one(c, q), one(c, q), f"cached without a rule, after {n}"); n += 1
            return n
    with ThreadPoolExecutor(6) as x: d = [x.submit(ddl, i) for i in range(3)]; a = [x.submit(ask, i) for i in range(3)]; [f.result() for f in d]; assert min(f.result() for f in a) > 50


@test
def settings_of_a_session(X):
    v = table("ses"); q = f"select u from {v} where id = 1"; twice = lambda c, q=q: one(c, q) == one(c, q)
    with X.connect() as c, X.connect() as o:
        assert not twice(c)
        c.execute("set sqlcache.hint = 'ttl=30s'"); assert twice(c) and not twice(o)
        # The results are those of everybody, and what others set in another way counts, too.
        o.execute("select 1; set sqlcache.hint to 'ttl=20s, prefetch=off'"); eq(one(o, q), one(c, q))
        eq(one(o, "/* sqlcache: ttl=30s */ " + q), one(c, q)); eq(one(c, "show sqlcache.hint"), "ttl=30s")
        with psycopg.connect(host="127.0.0.1", port=X.port, user="app", password=PW, dbname="shop", sslmode="disable", autocommit=True, options="-c sqlcache.hint=ttl=30s -c work_mem=8MB") as p:
            assert twice(p); eq(one(p, "show work_mem"), "8MB")
            p.execute("reset sqlcache.hint"); p.execute("set sqlcache.hint = 'off'"); assert not twice(p)
        c.execute("set sqlcache.hint = 'off'"); assert not twice(c) and twice(c, "/* sqlcache: ttl=30s */ " + q)
        # As any setting: until the end of the transaction, or taken back with it.
        c.execute("set sqlcache.hint = ''"); assert not twice(c)
        c.execute("begin"); c.execute("set sqlcache.hint = 'ttl=30s'"); c.execute("rollback"); assert not twice(c), "rolled back"
        c.execute("begin"); c.execute("set sqlcache.hint = 'ttl=30s'"); c.execute("commit"); assert twice(c), "committed"
        for end in ("reset sqlcache.hint", "reset all", "discard all", "set sqlcache.hint to default"):
            c.execute("set sqlcache.hint = 'ttl=30s'"); assert twice(c), end; c.execute(end); assert not twice(c), end
        # A function that could do anything is run each time, unless the query itself says otherwise.
        admin.execute("create table ses_n(i int); create function ses_f() returns int language sql volatile as 'insert into ses_n values (1) returning 1'; grant all on ses_n to public")
        c.execute("set sqlcache.hint = 'ttl=30s'")
        for _ in range(3): c.execute(f"select ses_f(), id from {v}")
        assert one(admin, "select count(*) from ses_n") >= 3
        e = X.http("POST", "/v1/explain", {"sql": f"select * from {v}", "database": "shop", "user": "app", "session": "ttl=9s"}); eq((e["ttl_ms"], e["because_of"]), (9000, "what the session has set"))


@test
def own_writes_in_a_pipeline(X):
    table("pl"); q = "/* sqlcache: ttl=60s, prefetch=off */ select a from pl where id = 1"
    with X.connect() as c:
        eq(one(c, q), 10); eq(one(c, q), 10)
        # Statements without a name: each takes the place of the one before.
        with c.pipeline(): c.execute("update pl set a = 11 where id = 1"); c.execute("select 1")
        eq(one(c, q), 11)


@test
def writes_end_results(_):
    X = Proxy("writes", "[invalidation]\nwrites = true\n")
    v = table("we"); admin.execute("alter table we owner to app; create table we_other(i int); create table we_n(id int primary key, n int); insert into we_n select i, 0 from generate_series(0, 3) i; create table we_t(i int);"
        "create function we_tr() returns trigger language plpgsql as 'begin update we set a = a + 1; return new; end'; create trigger t after insert on we_t for each row execute function we_tr();"
        "create procedure we_p() language sql as 'update we set a = 0'")
    with X.connect() as a, X.connect() as b:
        for s in (f"/* sqlcache: ttl=5m, prefetch=off */ select u from {v} where id=1", "/* sqlcache: ttl=5m, prefetch=off */ select gen_random_uuid()::text from we limit 1"):
            def ends(what, f):
                one(b, s); time.sleep(0.02); old = one(b, s); eq(one(b, s), old, "before " + what); f(); ne(one(b, s), old, what)
            for w in ("update we set a = 1", "insert into public.we values (100)", "delete from we where id = 100", "with x as (update we set a = 2 returning 1) select * from x", "alter table we add column z int",
                      "alter table we drop column z", "insert into we_t values (1)", "call we_p()", "do 'begin update we set a = 3; end'", "select 1; update we set a = 4"): ends(w, lambda: a.execute(w))
            with a.cursor() as k: ends("parameters", lambda: k.execute("update we set a = %s", (5,)))
            def copy():
                with a.cursor() as k, k.copy("copy we from stdin") as c: c.write(b"200\t1\tx\n")
            ends("copy", copy); a.execute("delete from we where id = 200")
            def pipeline():
                with a.pipeline(): a.execute("update we set a = 6"); a.execute("select 1")
            ends("pipeline", pipeline)
            one(b, s); time.sleep(0.02); old = one(b, s)
            if "_v" not in s: a.execute("insert into we_other values (1)"); eq(one(b, s), old, "another table")
            a.execute("begin"); a.execute("update we set a = 7"); eq(one(b, s), old, "not visible yet"); ends("commit", lambda: a.execute("commit"))
    def go(i):
        with X.connect() as a, X.connect() as b:
            for n in range(1, 120):
                if n % 3: a.execute(f"update we_n set n = {n} where id = {i}")
                else: a.execute("begin"); a.execute(f"update we_n set n = {n} where id = {i}"); a.execute("commit")
                eq(one(b, f"/* sqlcache: ttl=5m */ select n from we_n where id = {i}"), n)
    many(4, go)
    eq(X.http("GET", "/v1/changes")[0]["by"], "writes")


@test
def users(X):
    v = table("us"); q = f"/* sqlcache: ttl=60s */ select u from {v}"
    cs = {u: X.connect(u) for u in ("app", "other", "team1", "team2")}
    for u in ("team1", "team2"): X.http("PUT", f"/v1/rules/users/{u}", {"group": "team"})
    time.sleep(0.1)
    r = {u: one(c, q) for u, c in cs.items()}
    eq(r["team1"], r["team2"]); eq(len(set(r.values())), 3)
    # Row-level security: the same query, and other rows.
    admin.execute("create table rl(owner text, x int); insert into rl values ('app', 1), ('other', 2); alter table rl enable row level security; create policy p on rl using (owner = current_user)")
    for _ in range(2):
        for u, x in (("app", 1), ("other", 2)): eq(cs[u].execute("/* sqlcache: ttl=60s */ select x from rl").fetchall(), [(x,)], u)
    admin.execute("create table rs(tenant text, x int); insert into rs values ('a', 1), ('b', 2); alter table rs enable row level security; create policy p on rs using (tenant = current_setting('app.tenant', true))")
    c, h = cs["app"], "/* sqlcache: ttl=60s */ select x from rs"
    for _ in range(2):
        for t, x in (("a", 1), ("b", 2)):
            c.execute(f"set app.tenant = '{t}'"); eq(c.execute(h).fetchall(), [(x,)], t)
            c.execute("select set_config('app.tenant', %s, false)", ["b" if t == "a" else "a"]); eq(c.execute(h).fetchall(), [(3 - x,)], "set_config")
        c.execute("reset app.tenant")
        eq(c.execute(h).fetchall(), [])
    [x.close() for x in cs.values()]


@test
def session_settings(X):
    table("se"); admin.execute("insert into s1.se_t values (1)") if False else None
    admin.execute("create table s1.where_(x text); insert into s1.where_ values ('s1'); create table s2.where_(x text); insert into s2.where_ values ('s2')")
    h = "/* sqlcache: ttl=60s */ "
    qs = [h + "select '2020-02-01 12:00+00'::timestamptz::text", h + "select x from where_", h + "select (a / 3.0::float8)::text, (a * interval '1 day 2 hours')::text from public.se where id = 1", h + "select 'a\\b'::bytea::text"]
    steps = [("set search_path = s1",), ("set search_path = s2, s1",), ("set time zone 'Asia/Tokyo'",), ("set local timezone = 'UTC'",), ("begin", "set local search_path = s2", "commit"), ("begin", "set search_path = s2", "rollback"),
             ("begin", "set search_path = s1", "commit"), ("begin", "set timezone = 'UTC'", "savepoint a", "set search_path = s2", "rollback to a", "commit"), ("reset search_path",), ("reset all",),
             ("set datestyle = 'SQL, DMY'",), ("set intervalstyle = 'iso_8601'",), ("set extra_float_digits = 0",), ("set bytea_output = 'escape'",), ("begin", "set bytea_output = 'hex'", "bad", "commit"),
             ("select set_config('search_path', 's1', false)",), ("begin", "select set_config('search_path', 's2', true)", "commit"), ("select set_config('search_path', x, false) from s2.where_",), ("discard all",),
             ("set role other",), ("reset role",), ("set timezone = 'UTC'; set search_path = s2",), ("set search_path to default",), ("do $$ begin perform set_config('search_path', 's2', false); end $$",), ("discard all",)]
    def see(c, q):
        try: return c.execute(q).fetchall()
        except psycopg.Error as e: return e.sqlstate
    with X.connect() as c, X.connect() as c2, connect() as d:
        for s in steps:
            for x in (c, c2, d):
                for q in s: see(x, q) if q != "bad" else see(x, "select bad")
            for q in qs:
                w = see(d, q)
                for x in (c, c2, c): eq(see(x, q), w, f"after {s}: {q}")
    # The same settings in another order share results.
    v = table("se2")
    with X.connect() as c, X.connect() as d:
        c.execute("set datestyle = 'German'"); c.execute("set extra_float_digits = 1"); d.execute("set extra_float_digits = 1"); d.execute("set datestyle = 'German'")
        eq(one(c, h + f"select u from {v}"), one(d, h + f"select u from {v}"))
        d.execute("set application_name = 'x'"); eq(one(c, h + f"select u from {v}"), one(d, h + f"select u from {v}"))
        d.execute("discard all"); ne(one(c, h + f"select u from {v}"), one(d, h + f"select u from {v}"))
    with X.connect(options="-c search_path=s2") as c, X.connect(options="-c search_path=s1") as d: eq([one(x, h + "select x from where_") for x in (c, d)], ["s2", "s1"])


@test
def functions(X):
    v = table("fu")
    admin.execute("create function f_vol() returns text language plpgsql as $$ begin perform set_config('search_path', 's1, public', false); return gen_random_uuid(); end $$;"
                  "create function f_imm(int) returns int language sql immutable as 'select $1'; create function f_sta() returns text language sql stable as 'select t from public.fu limit 1'")
    X.http("PUT", f"/v1/rules/tables/shop.public.{v}", {"ttl": "60s"}); time.sleep(0.1)
    same = lambda c, q: one(c, q) == one(c, q)
    with X.connect() as c, X.connect() as d:
        assert same(c, f"select u from {v} where f_imm(1) = 1")
        assert not same(c, f"select u from {v} where f_sta() <> ''"), "it may read any table"
        assert same(c, f"/* sqlcache: ttl=60s */ select u from {v} where f_sta() <> ''")
        assert same(c, f"select u from {v}")
        assert not same(d, f"select u from {v} where f_vol() <> ''")
        assert not same(d, f"/* sqlcache: ttl=60s */ select u from public.{v}"), "the function has changed the session"
        d.execute("discard all"); assert same(d, f"select u from {v}")
        # First seen in a transaction, where nothing can be asked.
        admin.execute("create function f_vol2() returns int language sql volatile as 'select 1'")
        with d.transaction(): d.execute("select f_vol2()")
        assert not same(d, f"select u from {v}")


@test
def own_writes_and_transactions(X):
    table("ow"); table("ow2"); q = "/* sqlcache: ttl=60s */ select a from ow where id=1"
    with X.connect() as c, X.connect() as d:
        for i, w in enumerate(["update ow set a = {} where id = 1", "update public.ow set a = {} where id = 1", "with x as (update ow set a = {} where id = 1 returning 1) select 1 from x",
                               "do $$ begin update ow set a = {} where id = 1; end $$"]):
            one(c, q); c.execute(w.format(i)); eq(one(c, q), i, w)
        c.execute("discard all"); old = one(d, q); a = one(c, q)
        c.execute("begin"); c.execute("update ow set a = 77 where id = 1"); eq(one(c, q), 77); c.execute("commit"); eq(one(c, q), 77)
        time.sleep(0.01); one(c, q)  # what is as old as the write, to the millisecond, is not used
        c.execute("update ow2 set a = 1"); admin.execute("update ow set a = 78 where id = 1"); eq(one(c, q), 77, "a write to another table")
        with c.cursor().copy("copy ow(id, a) from stdin") as cp: cp.write_row((100, 1))
        eq(one(c, q), 78, "after COPY")
        with c.pipeline(): c.execute("insert into ow values (101, 1)"); admin.execute("update ow set a = 79 where id = 1")
        eq(one(c, q), 79, "after a pipeline"); time.sleep(0.01)
        one(c, q); admin.execute("update ow set a = 80 where id = 1")
        with c.transaction(): eq(one(c, q), 80, "in a transaction")
        eq(one(c, q), 79)
        # A temporary table hides the other one.
        c.execute("create temp table ow(id int, a int)"); c.execute("insert into ow values (1, 5)"); eq(one(c, q), 5); ne(one(d, q), 5)
        c.execute("drop table pg_temp.ow"); c.execute("discard temp"); assert one(c, q) in (79, 80)


@test
def own_writes_elsewhere(X):
    """A statement can change more than the table that it names."""
    admin.execute("create table wa(id int primary key, a int); insert into wa select i, 0 from generate_series(1, 9) i; create view wa_view as select * from wa;"
                  "create table wc(id int references wa on delete cascade, a int); insert into wc select i, 0 from generate_series(1, 9) i;"
                  "create table wt(id int, a int); create function wt_f() returns trigger language plpgsql as $$ begin update wt2 set a = a + 1; return null; end $$; create table wt2(a int); insert into wt2 values (0);"
                  "create trigger x after insert on wt for each row execute function wt_f(); create table wp(id int, a int) partition by range (id); create table wp1 partition of wp for values from (0) to (100); insert into wp values (1, 0)")
    h = "/* sqlcache: ttl=60s */ select sum(a) + count(*) from "
    with X.connect() as c, connect() as d:
        for w, reads in [("update wa_view set a = 1 where id = 1", ["wa", "wa_view"]), ("update wa set a = 2 where id = 1", ["wa", "wa_view"]), ("delete from wa where id = 3", ["wa", "wc"]), ("insert into wt values (1, 1)", ["wt", "wt2"]),
                         ("update wp set a = 3", ["wp", "wp1"]), ("update wp1 set a = 4", ["wp", "wp1"]), ("truncate wa cascade", ["wa", "wc"])] * 2:
            for r in reads: one(c, h + r)
            c.execute(w)
            for r in reads: eq(one(c, h + r), one(d, h + r), f"{r} after {w}")


@test
def bind_formats(X):
    # The same four bytes mean different integers in text and binary Bind messages.
    v = table("bind_fmt", rows=1)
    with X.connect() as c:
        for fmt, n in (("%t", 1234), ("%b", int.from_bytes(b"1234", "big"))):
            q = f"/* sqlcache: ttl=5m, prefetch=off */ select {fmt}::int, u from {v}"
            for binary in (False, True):
                with c.cursor(binary=binary) as k:
                    def read():
                        return k.execute(q, [psycopg.types.numeric.Int4(n)], prepare=True).fetchone()
                    value, token = read()
                    eq(value, n)
                    eq(read(), (n, token))


@test
def reused_prepared_insert(_):
    X = Proxy("reuse", "[invalidation]\nwrites = true\n")
    v = table("reuse_rows", rows=0)
    q = f"/* sqlcache: ttl=5m, prefetch=off */ select id, u from {v} order by id"
    with X.connect() as w, X.connect() as r:
        def insert(i):
            w.execute("insert into reuse_rows(id) values (%s)", [i], prepare=True)
        def check(ids):
            def read():
                rows = r.execute(q, prepare=True).fetchall()
                eq([row[0] for row in rows], ids)
                return rows
            # Every read must be current, even while invalidations are settling.
            deadline = time.monotonic() + 3
            while read() != read():
                assert time.monotonic() < deadline, "no cache hit for prepared read"
                time.sleep(0.02)
        insert(1)
        check([1])
        insert(2)
        check([1, 2])
        with w.transaction():
            insert(3)
            check([1, 2])
        check([1, 2, 3])


@test
def prepared_skip_locked(X):
    table("lock_rows", rows=1)
    with X.connect() as reader, connect() as locker:
        for mode in ("update", "no key update", "share", "key share"):
            q = f"/* sqlcache: ttl=5m */ select id from lock_rows where id = %s for {mode} skip locked"
            def read():
                return reader.execute(q, [1], prepare=True).fetchall()
            eq(read(), [(1,)], mode)
            with locker.transaction():
                locker.execute("select id from lock_rows for update")
                eq(read(), [], mode)
            eq(read(), [(1,)], mode)


@test
def never_cached(X):
    table("nc"); admin.execute("create sequence nseq; grant all on nseq to public")
    h = "/* sqlcache: ttl=60s */ "
    with X.connect() as c:
        for q in ("select nextval('nseq')", "select pg_current_xact_id()", "select clock_timestamp(), pg_backend_pid(), pg_sleep(0)", "insert into nc values ((select max(id) + 1 from nc)) returning id",
                  "with x as (insert into nc values ((select max(id) + 1 from nc)) returning id) select id from x", "select count(*) from nc where pg_try_advisory_lock(1)"):
            ne(one(c, h + q), one(c, h + q), q) if "advisory" not in q else c.execute(h + q)
        c.execute("begin"); c.execute(h + "select * from nc for update"); assert admin.execute("select count(*) from pg_locks where relation = 'nc'::regclass and mode = 'RowShareLock'").fetchone()[0]; c.execute("rollback")


@test
def same_query_at_the_same_time(X):
    v = table("co", rows=1, slow=0.7)
    q = f"/* sqlcache: ttl=5s, prefetch=off */ select u from {v}"
    cs = [X.connect() for _ in range(20)]; t = time.time()
    eq(len(set(many(20, lambda i: one(cs[i], q)))), 1); assert time.time() - t < 1.4, time.time() - t
    def bad(i):
        try: cs[i].execute("/* sqlcache: ttl=5s */ select 1 / (id - 1) from co_v where z is not null", prepare=bool(i % 2)); return "none"
        except psycopg.errors.DivisionByZero: return cs[i].execute("select 1").fetchone()[0]
    eq(set(many(20, bad)), {1}); [c.close() for c in cs]


def hot(X, name, slow, idle, prepared=False, before=(), seconds=3):
    v = table(name, rows=1, slow=slow)
    cs = [X.connect() for _ in range(2 + idle)]
    q = f"/* sqlcache: ttl=1s */ select u, timestamptz '2020-01-01 00:00+00' from {v} where id = %s"
    for c in cs:
        for b in before: c.execute(b)
        c.execute(q, [1], prepare=prepared)
    ids, lat, end, tz = set(), [], time.time() + seconds, set()
    def go(i):
        while time.time() < end:
            t = time.time(); r = cs[i].execute(q, [1], prepare=prepared).fetchone(); lat.append(time.time() - t); ids.add(r[0]); tz.add(str(r[1])); time.sleep(0.01)
    many(2, go); [c.close() for c in cs]
    return len(ids), sorted(lat), tz


@test
def refreshes_by_idle_sessions(X):
    n, lat, _ = hot(X, "pf1", 0.12, 2)
    assert 3 <= n <= 9 and lat[int(len(lat) * 0.99)] < 0.09, (n, lat[-5:])
    n, lat, _ = hot(X, "pf2", 0.12, 2, prepared=True)
    assert 3 <= n <= 9 and lat[int(len(lat) * 0.99)] < 0.09, (n, lat[-5:])
    # A simple query for a refresh must not cost the client its unnamed statement.
    v = table("pf4", rows=1); q = f"/* sqlcache: ttl=400ms */ select u from {v}"
    r, c = Raw(X.port), X.connect(); r.go(P("select 'mine'"), S)
    r.go(P("select 'mine'"), B(), E(), S)
    end = time.time() + 1.5; r.go(Q(q)); r.go(P("select 'mine'"), S)
    while time.time() < end: one(c, q); time.sleep(0.01)
    eq(r.go(B(), E(), S)[1][1][6:], b"mine")


@test
def refreshes_with_an_account(X):
    F = Proxy("fetch", f'prefetch.user = "fetcher"\nprefetch.password = "{PW}"\n')
    n, lat, tz = hot(F, "pf3", 0.3, 0, before=["set timezone = 'Asia/Tokyo'", "set search_path = public, s1"])
    assert 3 <= n <= 9 and lat[int(len(lat) * 0.99)] < 0.2, (n, lat[-5:], open(F.log).read()[-600:]); eq(len(tz), 1)
    assert "09:00" in tz.pop()
    assert admin.execute("select count(*) from pg_stat_activity where usename = 'fetcher'").fetchone()[0] >= 1


FDB = os.environ.get("FDB_CLUSTER_FILE")


@test
def shared_tier(X):
    if not FDB: return print("not run without FDB_CLUSTER_FILE: shared_tier")
    c = f'[shared]\nshare = "always"\n[fdb]\ncluster_file = "{FDB}"\nprefix = "{NAME}"\n'
    # A proxy can be a cache node too.
    A, B = Proxy("a", c + '[node]\nlisten = "127.0.0.1:0"\nsize = "32MB"\n'), Proxy("b", c)
    nodes = lambda x: sum(n["available"] for n in x.http("GET", "/v1/status")["shared_cache"]["nodes"]); end = time.time() + 10
    while (nodes(A), nodes(B)) != (1, 1): assert time.time() < end, "no cache node"; time.sleep(0.05)
    v = table("sh"); w = table("sh2", rows=1, slow=0.6); h = "/* sqlcache: ttl=60s, prefetch=off */ select u from "
    with A.connect() as a, B.connect() as b, B.connect("other") as o:
        for how in (False, True):
            x = one(a, h + v + " where id = %s", [1], prepare=how); time.sleep(0.1)
            eq(one(b, h + v + " where id = %s", [1], prepare=how), x); ne(one(o, h + v + " where id = %s", [1]), x)
        eq(B.http("GET", "/v1/status")["totals"]["hit_shared"], 1)
        # The same query at the same time on two proxies runs once.
        eq(len(set(many(2, lambda i: one([a, b][i], h + w)))), 1)
        x = one(a, h + v + " where id = 3"); B.http("POST", "/v1/flush", {"table": f"shop.public.{v}"}); time.sleep(0.5); ne(one(a, h + v + " where id = 3"), x)
        # The policy is common, too.
        A.http("PUT", "/v1/rules/users/app", {"ttl": "60s"}); time.sleep(0.7)
        x = one(b, f"select u from {v} where id = 4"); time.sleep(0.1); eq(one(a, f"select u from {v} where id = 4"), x)


@test
def limits(X):
    L = Proxy("limits", '[user_quotas.app]\ndatabase_timeout = "300ms"\n[user_quotas.other]\ndatabase_running = 1\ndatabase_wait = "300ms"\n')
    def slow(c, q="select pg_sleep(1)"):
        t = time.time()
        try: c.execute(q); r = "ok"
        except psycopg.Error as e: r = e.sqlstate
        return r, time.time() - t
    with L.connect() as c, L.connect("other") as o, L.connect("other") as o2:
        r = slow(c); assert r[0] == "57014" and r[1] < 0.8, r
        eq(one(c, "select 1"), 1)
        c.execute("set statement_timeout = '100ms'"); r = slow(c); assert r[0] == "57014" and r[1] < 0.28, r
        c.execute("begin"); c.execute("set statement_timeout = 0"); r = slow(c); assert r[0] == "57014", r
        c.execute("rollback"); r = slow(c); assert r[0] == "57014" and r[1] < 0.28, r
        c.execute("discard all"); r = slow(c); assert r[0] == "57014" and 0.28 < r[1] < 0.8, r
        t = threading.Thread(target=slow, args=(o,)); t.start(); time.sleep(0.2); r = slow(o2, "select 1"); t.join()
        eq(r[0], "53400"); eq(slow(o2, "select 1")[0], "ok"); eq(o2.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)


@test
def rules_for_bad_queries(X):
    B = Proxy("badq", '[user_quotas.app]\ndatabase_timeout = "200ms"\n')
    def pid(q): return B.http("POST", "/v1/explain", {"sql": q, "user": "app", "database": "shop"})["id"]
    def rule(q, **r): i = pid(q); B.http("PATCH", "/v1/rules/queries/" + i, r); return i
    def fails(c, q, p=None, **k):
        try: c.execute(q, p, **k).fetchall(); return None
        except psycopg.Error as e: return e.sqlstate
    with B.connect() as c, B.connect("other") as o, B.connect("other") as o2:
        v = "badq_t"; c.execute(f"drop table if exists {v}"); c.execute(f"create table {v} (id int primary key, a int)"); c.execute(f"insert into {v} select g, 0 from generate_series(1, 5) g"); c.execute(f"grant select on {v} to public")
        w = f"update {v} set a = 1 where id = "; i = rule(w + "1", blocked=True, message="ask the DBA")
        for prepare in (False, True): eq(fails(c, w + "%s", [2], prepare=prepare), "42501")
        eq(fails(c, w + "1"), "42501"); eq(one(c, "select 1"), 1)
        # An error ends the transaction, also this one: nothing of it stays.
        T = psycopg.pq.TransactionStatus
        c.execute("begin"); c.execute(f"update {v} set a = 7 where id = 3 and a = 0"); eq(fails(c, w + "1"), "42501"); eq(c.info.transaction_status, T.INERROR)
        eq(fails(c, "select 1"), "25P02"); c.execute("commit"); eq(one(c, f"select sum(a)::int from {v}"), 0)
        c.execute("begin"); c.execute("savepoint s"); eq(fails(c, w + "1"), "42501"); c.execute("rollback to s"); c.execute(f"update {v} set a = 7 where id = 3 and a = 0"); c.execute("commit"); eq(one(c, f"select sum(a)::int from {v}"), 7)
        # Results in the cache are refused, too.
        h = f"/* sqlcache: ttl=60s */ select a from {v} where id = "; eq(one(c, h + "3"), 7); j = rule(h + "3", blocked=True); eq(fails(c, h + "3"), "42501")
        B.http("DELETE", "/v1/rules/queries/" + j); eq(one(c, h + "3"), 7)
        # More time than the user has, and than the session wants.
        s = f"select pg_sleep(0.4) from {v} where id = 1"; eq(fails(c, s), "57014"); rule(s, database_timeout="5s"); eq(fails(c, s), None)
        c.execute("set statement_timeout = '100ms'"); eq(fails(c, s), None); eq(fails(c, "select pg_sleep(0.3)"), "57014"); eq(one(c, "show statement_timeout"), "100ms")
        rule(s, database_timeout=None, database_running=1, database_wait="100ms")
        t = threading.Thread(target=fails, args=(o, s)); t.start(); time.sleep(0.15); eq(fails(o2, s), "53400"); eq(one(o2, "select 1"), 1); t.join(); eq(fails(o2, s), None)


@test
def cancelled_through_a_balancer(_):
    """A request to cancel comes on a new connection, which mostly leads to another proxy than the query."""
    # Not cancel(): it stops all threads of Python until it is done, also those of the balancer.
    def make(i):
        h = port(); p = Proxy(f"cancel{i}", f'[health]\nlisten = "127.0.0.1:{h}"\n'); p.health = h; return p
    ps = [make(i) for i in range(3)]; b = Balancer(); [b.add(p.port, p.health) for p in ps]; cs = [connect(b.port) for _ in range(24)]
    def go(c):
        t = time.time(); threading.Timer(0.5, c.cancel_safe).start()
        try: c.execute("select pg_sleep(8)"); return None
        except psycopg.errors.QueryCanceled: eq(one(c, "select 1"), 1); return time.time() - t
    with ThreadPoolExecutor(24) as x: times = list(x.map(go, cs))
    assert all(t and t < 3 for t in times), times
    # One that nobody has does no harm.
    with socket.create_connection(("127.0.0.1", b.port), 5) as s: s.sendall(struct.pack(">IIII", 16, 80877102, 1, 2)); s.settimeout(5); eq(s.recv(9), b"")
    print(f"      cancelled after {max(times) - 0.5:.2f} s at most", flush=True); [c.close() for c in cs]; [p.p.terminate() for p in ps]


@test
def connections_of_some_age(_):
    """Older ones end when nothing is lost with them."""
    p = Proxy("aged", 'connection_max_age = "2s"\n'); cs = [connect(p.port) for _ in range(6)]; tx, listens, slow = (connect(p.port) for _ in range(3)); table("agd"); admin.execute("create table agw(a int)")
    tx.execute("begin"); tx.execute("insert into agw values (1)"); listens.execute("listen aged"); t = threading.Thread(target=lambda: slow.execute("create temp table agt as select 7 a from pg_sleep(3)")); t.start(); time.sleep(3)
    for c in cs:
        try: c.execute("select 1"); raise AssertionError("still there")
        except psycopg.OperationalError as e: assert e.sqlstate in ("57P01", None), e; assert e.sqlstate is None or "connection_max_age" in str(e), e
    t.join(); eq(one(slow, "select a from agt"), 7); listens.execute("unlisten *"); tx.execute("insert into agw values (2)"); tx.execute("commit"); eq(one(admin, "select count(*) from agw"), 2); time.sleep(1.2)
    try: tx.execute("select 1"); raise AssertionError("still there")
    except psycopg.OperationalError: pass
    p.p.terminate()


@test
def replaced_under_load(_):
    """Another proxy takes over, and no transaction fails in the middle. Also for a client that was idle, which hears why."""
    admin.execute("create table repl(a int)"); table("rep"); logs = []
    def make(i):
        h = port(); p = Proxy(f"repl{i}", f'[health]\nlisten = "127.0.0.1:{h}"\n[shutdown]\ndelay = "1500ms"\ndrain = "6s"\n'); p.health = h; logs.append(p.log); return p
    def session(p):
        c = connect(p)
        def go():
            try: c.execute("begin")
            except psycopg.OperationalError as e: assert "FunCache is stopping" in str(e) or "closed" in str(e), e; return "again"
            c.execute("/* sqlcache: ttl=5s */ select t from rep where id = 1"); c.execute("insert into repl values (1)"); c.execute("commit")
        return go
    n = replaced(make, session); eq(one(admin, "select count(*) from repl"), n["done"]); print("    ", n)
    # Those with something that ends with them: later. In a query: when it is done.
    x = make(9); cs = [connect(x.port) for _ in range(3)]; cs[0].execute("listen something"); cs[1].execute("select 1"); got = []
    t = threading.Thread(target=lambda: got.append(one(cs[2], "select 5 from pg_sleep(3.5)"))); t.start(); time.sleep(0.3); x.p.terminate()
    def over(c):
        try: c.execute("select 1"); return ""
        except psycopg.Error as e: return e.sqlstate or str(e)
    time.sleep(1.5 + 2.8); eq(over(cs[1]), "57P01"); eq(over(cs[0]), ""); t.join(); eq(got, [5]); eq(x.p.wait(15), 0); assert "0 cut" in open(x.log).read()


def why(X, q):
    """Why the last run of this query was not answered from the cache."""
    return [(x["not_cached"], x["hit_local"], x["calls"], x["tables"]) for x in X.http("GET", "/v1/queries?limit=500") if x["text"].startswith(q)]


def main():
    X = Proxy("main")
    chosen = [t for t in tests if not args or t.__name__ in args]
    def run(t):
        t0 = time.time()
        try: t(X); e = None
        except Exception: e = traceback.format_exc()
        print(f"{'ok    ' if not e else 'FAILED'} {t.__name__} {time.time() - t0:.1f} s" + (f"\n{e}" if e else ""), flush=True)
        return e
    # Those that measure times, or disturb others, are alone.
    timed = {"rules_while_others_change_tables", "shared_tier", "same_query_at_the_same_time", "refreshes_by_idle_sessions", "refreshes_with_an_account", "limits", "rules_for_bad_queries", "replaced_under_load"}
    with ThreadPoolExecutor(4) as x: r = list(x.map(run, [t for t in chosen if t.__name__ not in timed]))
    r += [run(t) for t in chosen if t.__name__ in timed]
    for p in procs:
        if p.poll(): r.append("FunCache has stopped"); print(r[-1])
    if any(r) and "panicked" in open(X.log).read(): os.system(f"grep -A3 panicked {X.log}")
    print(f"{IMAGE}: {len(r) - sum(map(bool, r))} of {len(r)} ok"); sys.exit(any(r))


main()
