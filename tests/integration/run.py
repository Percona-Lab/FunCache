#!/usr/bin/env python3
"""Integration tests: real proxies in front of a real MySQL server, and FoundationDB if available.

  run.py [name-filter]
  MYSQL=127.0.0.1:3306  MYSQL_ROOT=root:password  server to test with (a throw-away one: users and a schema are created)
  FDB_CLUSTER_FILE=...  enables the tests of shared state and shared cache
  FUNCACHE=...          binary, default target/debug/funcache

Every execution on the server is visible to the tests: they read views that contain UUID(), so two answers
with the same id came from one execution.
"""
import base64, concurrent.futures as cf, hashlib, json, os, random, re, shutil, signal, socket, ssl, statistics, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.request, gzip, secrets
import http.client as http_client, faulthandler; faulthandler.register(signal.SIGUSR1)
import pymysql, mysql.connector
from ports import free_port
from balancer import health, ready, replaced

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BIN = os.environ.get("FUNCACHE", ROOT + "/target/debug/funcache")
HOST, PORT = os.environ.get("MYSQL", "127.0.0.1:3306").split(":")
PORT = int(PORT)
RU, _, RP = os.environ.get("MYSQL_ROOT", "root:").partition(":")
FDB = os.environ.get("FDB_CLUSTER_FILE")
# The same server, for tests that connect to it through its Unix socket.
SOCKET = os.environ.get("MYSQL_SOCKET")
DB = "fctest"
TMP = tempfile.mkdtemp(prefix="funcache-test-")
RUN = "%08x" % random.getrandbits(32)
procs = {}


class Proxy:
    exe, env = BIN, {}
    def __init__(self, name, extra="", rules="", server=None, socket=None, exe=None, env={}):
        self.env = env; self.exe = exe or BIN; self.name, self.port, self.admin = name, free_port(), free_port()
        self.log = f"{TMP}/{name}.log"
        with open(f"{TMP}/{name}.rules.toml", "w") as f:
            f.write(rules)
        self.conf = f"{TMP}/{name}.toml"
        secs = {"": f'listen = {json.dumps([f"127.0.0.1:{self.port}"] + ([socket] if socket else []))}\nthreads = 2\n', "backend": f'address = "{server or f"{HOST}:{PORT}"}"\n',
                "admin": f'listen = "127.0.0.1:{self.admin}"\n', "policy": f'file = "{TMP}/{name}.rules.toml"\n'}
        cur = ""
        for line in extra.strip().splitlines():
            m = re.match(r"\[(.+)\]", line.strip())
            if m:
                cur = m[1]
                secs.setdefault(cur, "")
            else:
                secs[cur] = secs[cur] + line.strip() + "\n"
        with open(self.conf, "w") as f:
            f.write("".join((f"[{k}]\n" if k else "") + v for k, v in secs.items()))
        self.start()

    def start(self):
        # With few files allowed at first, as login shells often have it: the proxy has to raise the limit itself.
        at = os.path.getsize(self.log) if os.path.exists(self.log) else 0
        self.p = subprocess.Popen(["sh", "-c", 'ulimit -Sn 256; exec "$0" "$@"', self.exe, "serve", "-c", self.conf], stderr=open(self.log, "a"), env={**os.environ, "FUNCACHE_LOG": "debug", **self.env})
        procs[self.name] = self
        for _ in range(200):
            # Something else can listen on the port: another test run at the same time.
            if self.p.poll() is not None:
                text = open(self.log).read()
                if "Address already in use" not in text[at:]:
                    raise Exception(f"{self.name} did not start: " + text)
                conf = open(self.conf).read()
                for old in (self.port, self.admin):
                    new = free_port(); conf = conf.replace(f":{old}\"", f":{new}\"")
                    if old == self.port: self.port = new
                    else: self.admin = new
                open(self.conf, "w").write(conf)
                return self.start()
            if "admin on" in open(self.log).read()[at:]:
                return
            time.sleep(0.05)
        raise Exception(f"{self.name} does not listen")

    def ctl(self, *a, ok=True):
        r = subprocess.run([self.exe, "--admin", f"127.0.0.1:{self.admin}", *a], capture_output=True, text=True)
        if ok and r.returncode:
            raise Exception(f"{a}: {r.stderr}")
        return r.stdout if ok else (r.returncode, r.stderr)

    def totals(self):
        return json.loads(self.ctl("status"))["totals"]

    def connect(self, user="app", pw="app-pw", db=DB, **kw):
        kw.setdefault("autocommit", True)
        kw.setdefault("ssl_disabled", True)
        return pymysql.connect(host="127.0.0.1", port=self.port, user=user, password=pw, database=db, **{"read_timeout": 15, **kw})

    def connector(self, user="app", pw="app-pw", db=DB, **kw):
        kw.setdefault("ssl_disabled", True)
        kw.setdefault("use_pure", True)
        return mysql.connector.connect(host="127.0.0.1", port=self.port, user=user, password=pw, database=db, autocommit=True, **kw)


def direct(user=RU, pw=RP, db=None, **kw):
    kw.setdefault("autocommit", True)
    return pymysql.connect(host=HOST, port=PORT, user=user, password=pw, database=db, **kw)


def q(c, sql, args=None):
    with c.cursor() as k:
        k.execute(sql, args)
        return k.fetchall()


def one(c, sql, args=None):
    return q(c, sql, args)[0][0]


def eq(a, b, msg=""):
    if a != b:
        raise AssertionError(f"{msg} expected {b!r:.300}, got {a!r:.300}")


def ne(a, b, msg=""):
    if a == b:
        raise AssertionError(f"{msg} both are {a!r}")


def raises(code, f):
    try:
        f()
    except (pymysql.err.MySQLError, mysql.connector.Error) as e:
        eq(e.args[0], code, str(e))
        return e
    raise AssertionError(f"no error, expected {code}")


def table(name, rows=5, slow=0.0):
    """Create table <name> and view v_<name>, whose column u differs for every execution."""
    r = direct(db=DB)
    q(r, f"create table {name} (id int primary key, a varchar(100))")
    if rows:
        q(r, f"insert into {name} values " + ",".join(f"({i},'row {i}')" for i in range(1, rows + 1)))
    # The delay is in the WHERE clause: MySQL would drop an unused column with SLEEP(). Use one row.
    w = f" where sleep({slow})=0" if slow else ""
    q(r, f"create view v_{name} as select id, a, (select uuid()) u from {name}{w}")
    if slow:
        t = time.time(); q(r, f"select u from v_{name}"); assert time.time() - t >= slow * rows, "the view is not slow"
    r.close()
    return f"v_{name}"


def user(name, plugin=None, pw=None, warm=True):
    r = direct()
    plugin = plugin or ("mysql_native_password" if MARIADB else "caching_sha2_password")
    q(r, f"create user '{name}'@'%' {identified(plugin, pw or name + '-pw')}")
    q(r, f"grant all on {DB}.* to '{name}'@'%'")
    r.close()
    if warm:
        # Connector/Python cannot do the first (full) SHA-2 login without TLS, with or without a proxy.
        direct(name, pw or name + "-pw").close()


def identified(plugin, pw):
    return f"identified via {plugin} using password('{pw}')" if MARIADB else f"identified with {plugin} by '{pw}'"


def parallel(n, f):
    b = threading.Barrier(n)

    def go(i):
        b.wait()
        return f(i)

    with cf.ThreadPoolExecutor(n) as ex:
        return [x.result() for x in [ex.submit(go, i) for i in range(n)]]


tests = []


def test(*needs):
    def deco(f):
        tests.append((f, needs))
        return f
    return deco


# ---------------------------------------------------------------- login

def login_matrix(P):
    plugins = ["ed25519" if MARIADB else "caching_sha2_password"]
    if q(direct(), "select 1 from information_schema.plugins where plugin_name='mysql_native_password' and plugin_status='ACTIVE'"):
        plugins.append("mysql_native_password")  # gone in MySQL 9
    for plugin in plugins:
        for tls in (False, True):
            u = f"m_{P.name}_{plugin[:5]}_{int(tls)}"
            user(u, plugin, warm=False)
            kw = {} if tls else {"ssl_disabled": True}
            if tls:
                kw = {"ssl_disabled": False, "ssl": {"check_hostname": False, "verify_mode": "none"}}
            for attempt in range(2):  # first full authentication, then the server's fast path
                c = P.connect(u, u + "-pw", **kw)
                eq(one(c, "select current_user()"), u + "@%")
                c.close()
            raises(1045, lambda: P.connect(u, "wrong", **kw))
            raises(1045, lambda: P.connect(u, "", **kw))
            # A new password works at once and the old one stops working.
            r = direct()
            q(r, f"alter user '{u}'@'%' {identified(plugin, 'new-pw')}")
            r.close()
            raises(1045, lambda: P.connect(u, u + "-pw", **kw))
            P.connect(u, "new-pw", **kw).close()
    raises(1045, lambda: P.connect("nobody_here", "x"))


@test("local")
def login_plain_backend(P):
    login_matrix(P)


@test("tlsback")
def login_tls_backend(P):
    login_matrix(P)


@test("tlsback")
def login_tls_backend_without_database(P):
    user("nodb_tls", warm=False)
    for _ in range(2):  # full authentication, then the fast path
        eq(one(P.connect("nodb_tls", "nodb_tls-pw", None), "select database()"), None)


@test("pool")
def login_pooled(P):
    login_matrix(P)


@test("local")
def login_details(P):
    r = direct()
    q(r, "create user nopw@'%'"); q(r, "create user nodb@'%' identified by 'x'")
    P.connect("nopw", "", None).close()
    raises(1044, lambda: P.connect("nodb", "x", DB))
    raises(1049, lambda: P.connect(db="fc_does_not_exist", user=RU, pw=RP))
    c = P.connector()
    user("cu2")
    c.cmd_change_user("cu2", "cu2-pw", DB)
    k = c.cursor(); k.execute("select current_user(), database()"); eq(k.fetchall(), [("cu2@%", DB)])
    raises(1045, lambda: c.cmd_change_user("cu2", "bad", DB))
    # Port checks must not disturb the server.
    for _ in range(5):
        socket.create_connection(("127.0.0.1", P.port)).close()


# ---------------------------------------------------------------- transparency

QUERIES = ["select 1", "select * from {t}", "select * from {t} where 0", "select null, '', 'é漢字😀', x'00ff', 1.5, 1e100, now() > '2020-01-01'",
           "select a from {t} where id in (1,2) order by id desc", "select repeat('x', 300000)", "select repeat('y', 5000000)",
           "select repeat('z', 16777300)", "selec bad syntax", "select * from no_such_table", "insert into {t} values (1,'dup')", "select 1/0",
           "update {t} set a='n' where id=1", "select a from {t} where id=1", "delete from {t} where id=5", "show tables like 'zzz'",
           "select cast('2024-02-03 04:05:06.789' as datetime(6)), cast('-12:34:56' as time), date '2024-01-01', json_object('a', 1)",
           "select t1.id, t2.id from {t} t1, {t} t2, {t} t3 order by 1, 2", "set @x=5", "select @x", "select 1 + 1", "select 1+1", "do 1"]


def transparent(P, open_proxy, open_direct, name):
    for t in (name + "_p", name + "_d"):
        table(t)
    p, d = open_proxy(), open_direct()
    for rnd in range(2):
        for s in QUERIES:
            for prefix in ("", "/* sqlcache: ttl=5s */ "):
                res = []
                for c, t in ((p, name + "_p"), (d, name + "_d")):
                    k = c.cursor()
                    try:
                        k.execute(prefix + s.format(t=t))
                        rows = k.fetchall() if k.description else None
                        res.append((rows, k.rowcount, [x[:2] for x in k.description or []]))
                    except (pymysql.err.MySQLError, mysql.connector.Error) as e:
                        res.append(str(e).replace("_p'", "_d'").replace(name + "_p", name + "_d"))
                    k.close()
                eq(res[0], res[1], prefix + s)


@test("local")
def transparent_pymysql(P):
    kw = dict(max_allowed_packet=1 << 26)
    transparent(P, lambda: P.connect(**kw), lambda: direct("app", "app-pw", DB, ssl_disabled=True, **kw), "tr1")


@test("fdb1")
def transparent_connector(P):
    dc = lambda: mysql.connector.connect(host=HOST, port=PORT, user="app", password="app-pw", database=DB, autocommit=True, use_pure=True)
    transparent(P, P.connector, dc, "tr2")


@test("local")
def transparent_tls_c_driver(P):
    kw = dict(use_pure=False, ssl_disabled=False)
    if not mysql.connector.HAVE_CEXT:
        return "no C extension"
    dc = lambda: mysql.connector.connect(host=HOST, port=PORT, user="app", password="app-pw", database=DB, autocommit=True, use_pure=False)
    transparent(P, lambda: P.connector(**kw), dc, "tr3")


@test("local")
def multi_results(P):
    r = direct(db=DB)
    q(r, "create procedure p_multi() begin select 1; select 2, 3; end")
    c = P.connect(client_flag=pymysql.constants.CLIENT.MULTI_STATEMENTS)
    with c.cursor() as k:
        for s in ("call p_multi()", "select 1; select 2, 3; do 0"):
            k.execute(s)
            out = [k.fetchall()]
            while k.nextset():
                out.append(k.fetchall())
            eq(out[:2], [((1,),), ((2, 3),)], s)
    eq(one(c, "select 7"), 7)


@test("local")
def load_data_local(P):
    r = direct(db=DB)
    q(r, "set global local_infile=1"); q(r, "create table ld (id int, a varchar(20))")
    with open(f"{TMP}/ld.txt", "w") as f:
        f.writelines(f"{i}\tv{i}\n" for i in range(200000))
    c = P.connect(local_infile=True)
    q(c, f"load data local infile '{TMP}/ld.txt' into table ld")
    eq(q(c, "select count(*), sum(id) from ld"), ((200000, sum(range(200000))),))


@test("local")
def big_statement(P):
    c = P.connect(max_allowed_packet=1 << 26)
    s = "x" * 17_000_000
    eq(one(c, f"select length('{s}')"), len(s))
    eq(one(c, f"/* sqlcache: ttl=5s */ select length('{s}')"), len(s))
    eq(one(c, "select 5"), 5)


@test("local")
def kill_by_proxy_id(P):
    a, b = P.connect(), P.connect()
    assert a.thread_id() >= 0x80000000
    t = threading.Thread(target=lambda: (time.sleep(0.4), q(b, f"kill query {a.thread_id()}")))
    t.start()
    t0 = time.time()
    try:
        eq(one(a, "select sleep(10)"), 1)
    except pymysql.err.OperationalError as e:  # MariaDB
        eq(e.args[0], 1317)
    t.join()
    assert time.time() - t0 < 5
    q(b, f"kill {a.thread_id()}")
    try:
        q(a, "select 1")
        raise AssertionError("still connected")
    except pymysql.err.OperationalError:
        pass


# ---------------------------------------------------------------- caching rules

@test("local")
def comment_ttl(P):
    v = table("c_ttl")
    c = P.connect()
    s = f"/* sqlcache: ttl=1s, prefetch=off */ select u from {v} where id=1"
    a = one(c, s)
    eq(one(c, s), a)
    eq(one(P.connect(), s + " /* traceparent=77 */"), a, "comments do not matter")
    ne(one(c, s.replace("id=1", "id=2")), a)
    ne(one(c, f"select u from {v} where id=1"), a, "not cached without the comment")
    time.sleep(1.1)
    b = one(c, s)
    ne(b, a, "expired")
    ne(one(c, s.replace("ttl=1s", "ttl=1s, refresh")), b)
    eq(one(c, "/*+ ;cache_ttl=3000 */ select u from %s where id=3" % v), one(c, "/*+ ;cache_ttl=3000 */ select u from %s where id=3" % v))


@test("local")
def cache_hint_form(P):
    """Hints in /*+ */ work and the server never sees them: it would answer with a warning."""
    v = table("c_hint")
    c, c2 = P.connect(), P.connector()
    k = c2.cursor(prepared=True)
    see = "select %s info from information_schema.processlist where id=connection_id()"
    for i, h in enumerate(("/*+ sqlcache: ttl=1s */", "/*+ ;cache_ttl=1000 */")):
        s = f"select {h} u from {v} where id={i + 1}"
        a = one(c, s)
        eq(len(q(c, "show warnings")), 0, h); eq(one(c, s), a, h)
        end, seen = time.time() + 3, set()
        while time.time() < end:
            seen.add(one(c, s)); time.sleep(0.02)
        assert 3 <= len(seen) <= 6, (h, len(seen))  # refreshed ahead of time, and still cached
        got = one(c, see % (h + " /*+ MAX_EXECUTION_TIME(9000) */"))
        assert "cache" not in got and "/*+ MAX_EXECUTION_TIME(9000) */" in got, got
        k.execute(see % h + " and 1=?", (1,)); got = k.fetchall()[0][0]
        assert "cache" not in got and "processlist" in got, got
        s = f"select {h} u from {v} where id=?"
        k.execute(s, (4 + i,)); a = k.fetchall(); k.execute(s, (4 + i,)); eq(k.fetchall(), a, h)


@test("local")
def never_cached(P):
    v = table("c_never")
    c = P.connect()
    for s in (f"select u, @x from {v}", f"select u from {v} for update", f"select u, connection_id() from {v}", f"select sql_calc_found_rows u from {v}"):
        s = "/* sqlcache: ttl=5s */ " + s
        ne(one(c, s), one(c, s), s)


@test("local")
def results_with_warnings(P):
    """A client sees the warnings that belong to its query, also if the result comes from the cache."""
    c, c2 = P.connect(), P.connect()
    code = lambda c: [int(x[1]) for x in q(c, "show warnings")]
    hint = "/* sqlcache: ttl=60s, prefetch=off */ "
    warn, clean = hint + "select uuid(), cast('1w' as signed)", hint + "select uuid(), 5"
    a = one(c, warn); eq(code(c), [1292])
    with c2.cursor() as k:
        k.execute(warn); eq(k.fetchone()[0], a, "cached"); eq(k.warning_count, 1)
    for _ in range(2): eq(code(c2), [1292], "asked again")
    eq(one(c2, "select @@warning_count"), 1)
    for ask in ("show count(*) warnings", "show warnings limit 1", "show errors"):
        eq(one(c2, warn), a); eq([len(q(c2, ask)), ask], [len(q(c2, ask)), ask])
        n = q(c2, ask); eq(n, () if "errors" in ask else n); assert "errors" in ask or "1292" in str(n) or n == ((1,),), n
    eq(one(c2, warn), a); q(c2, "get diagnostics @n = number"); eq(one(c2, "select @n"), 1)
    # In a prepared statement, and the question prepared, too.
    p = P.connector(); k = p.cursor(prepared=True); p2 = P.connector(); w = p2.cursor(prepared=True)
    ps = hint + "select uuid(), cast(? as signed)"
    for x in (k, w): x.execute(ps, ("3w",)); b = x.fetchall()
    k.execute(ps, ("3w",)); eq(k.fetchall(), b, "cached")
    z = p.cursor(); z.execute("show warnings"); eq([x[1] for x in z.fetchall()], [1292])
    k.execute(ps, ("3w",)); k.fetchall(); z.execute("select @@warning_count"); eq(z.fetchall()[0][0], 1)
    # Those of an older query are gone after one from the cache without any.
    a = one(c, clean); one(c, "select cast('2w' as signed)"); eq(one(c, clean), a); eq(code(c), [])
    one(c, "select cast('2w' as signed)"); eq(one(c, clean), a); eq(one(c, "select @@warning_count"), 0)
    # A ping changes nothing.
    one(c2, warn); c2.ping(); eq(code(c2), [1292])
    # More than the server lists: nobody knows what the others are.
    table("warn_t", rows=40); s = hint + "select uuid(), sum(cast(concat(a.id, 'w') as signed)) from warn_t a, warn_t b where a.id+b.id > %d"
    ne(one(c, s % 0), one(c, s % 0)); eq(one(c, s % 75), one(c2, s % 75)); n = code(c); assert len(n) > 5 and n == code(c2), n
    if MARIADB:  # An incomplete result.
        s = hint + "select uuid(), a.id from warn_t a, warn_t b limit rows examined 3"
        x = [q(c, s) for _ in range(2)]; eq(code(c), [1931]); assert x[0] == () or x[0] != x[1], x
    # Refreshed, the warnings are still there.
    s = "/* sqlcache: ttl=400ms */ select uuid(), cast('4w' as signed)"; seen = set(); end = time.time() + 1.5
    while time.time() < end: seen.add(one(c, s)); eq(code(c), [1292]); time.sleep(0.01)
    assert 3 <= len(seen) <= 8, seen


@test("local", "nowarn")
def results_with_warnings_off(P, W):
    c, d = W.connect(), P.connect(); s = "/* sqlcache: ttl=60s */ select uuid(), cast('5w' as signed)"
    eq(one(d, s), one(d, s))
    for _ in range(2): a = one(c, s); eq(len(q(c, "show warnings")), 1); ne(one(c, s), a)


@test("local")
def user_and_table_rules(P):
    user("u_all"); user("u_none")
    v, w = table("r_one"), table("r_two")
    P.ctl("set", "user", "u_all", "--ttl", "30s")
    c, n = P.connect("u_all", "u_all-pw"), P.connect("u_none", "u_none-pw")
    q(c, "select 1"), q(n, "select 1")
    same = lambda c, s: one(c, s) == one(c, s)
    eq(same(c, f"select u from {v} where id=1"), True, "user rule")
    eq(same(n, f"select u from {v} where id=1"), False, "no rule")
    P.ctl("set", "table", f"{DB}.{v}", "--ttl", "20s")
    q(n, "select 1")
    eq(same(n, f"select u from {v} where id=2"), True, "table rule")
    eq(same(n, f"select x.u from {v} x join {w} y on x.id=y.id"), False, "one table has no rule")
    P.ctl("set", "table", f"{DB}.{w}", "--ttl", "300ms")
    q(n, "select 1")
    s = f"select x.u from {v} x join {w} y on x.id=y.id"
    a = one(n, s)
    eq(one(n, s), a, "both tables have rules")
    time.sleep(0.8)
    ne(one(n, s), a, "the shortest limit counts")
    P.ctl("set", "table", f"{DB}.{w}", "--ttl", "0", "--hard")
    q(c, "select 1")
    eq(same(c, f"/* sqlcache: ttl=9s */ select u from {w}"), False, "hard limit")
    P.ctl("unset", "user", "u_all"); P.ctl("unset", "table", f"{DB}.{v}")
    q(c, "select 1")
    eq(same(c, f"select u from {v} where id=1"), False, "rules removed")
    code, err = P.ctl("set", "table", "nodb", "--ttl", "5s", ok=False)
    assert code and "db.table" in err, err


@test("local")
def query_rule_and_statistics(P):
    v = table("qr")
    c = P.connect()
    for i in range(1, 5):
        one(c, f"select u from {v} where id = {i} and 'qr'='qr'")
    rows = json.loads(P.ctl("queries", "--limit", "1000", "--json"))
    r = [r for r in rows if v in r["text"] and "and ? = ?" in r["text"]]
    eq(len(r), 1); r = r[0]
    eq((r["calls"], r["text"], r["not_cached"]), (4, f"select u from {v} where id = ? and ? = ?", "no_rule"))
    P.ctl("set", "query", r["id"], "--ttl", "20s")
    one(c, "select 1")
    a = one(c, f"select u from {v} where id = 1 and 'qr'='qr'")
    eq(one(P.connect(), f"SELECT  u FROM {v} where id = 1 and 'qr'='qr'") == a, False, "different text is a different key")
    eq(one(P.connect(), f"select u from {v} where id = 1 and 'qr'='qr'"), a)
    P.ctl("flush", "--query", r["id"])
    b = one(c, f"select u from {v} where id = 1 and 'qr'='qr'")
    ne(b, a, "flushed")
    P.ctl("flush", "--table", f"{DB}.{v}")
    ne(one(c, f"select u from {v} where id = 1 and 'qr'='qr'"), b, "flushed by table")
    assert v in open(f"{TMP}/{P.name}.rules.toml").read(), "rules are kept in the file"
    assert "funcache_answers_total" in __import__("urllib.request").request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()


@test("local")
def users_are_separate(P):
    for u in ("s1", "s2", "g1", "g2"):
        user(u)
    v = table("sep")
    P.ctl("set", "user", "g1", "--group", "web"); P.ctl("set", "user", "g2", "--group", "web")
    s = f"/* sqlcache: ttl=20s */ select u from {v} where id=1"
    a, b, x, y = (one(P.connect(u, u + "-pw"), s) for u in ("s1", "s2", "g1", "g2"))
    eq(len({a, b, x}), 3, "private caches")
    eq(x, y, "group shares")


# ---------------------------------------------------------------- session state

@test("local")
def view_of_another_database(P):
    # MariaDB reports the current database after every query that reads one, as if it had changed.
    v = table("elsewhere")
    for db in (None, "information_schema"):
        c = P.connect(db=db)
        s = f"/* sqlcache: ttl=5m */ select u from {DB}.{v}"
        one(c, s); a = one(c, s)  # the first time, FunCache learns that it has to ask better
        eq(one(c, s), a, f"cached with database {db}")
        eq(one(P.connect(db=db), s), a, "for others, too")
        eq(one(P.connect(db=db, client_flag=1 << 23), s), a, "and clients that follow their session")


@test("local")
def session_state(P):
    v = table("st")
    s = f"/* sqlcache: ttl=30s */ select u, @@time_zone is not null from {v}".replace(", @@time_zone is not null", "")
    c = lambda: P.connect()
    a = one(c(), s)
    x = c(); q(x, "set time_zone='+05:00'"); b = one(x, s)
    ne(a, b, "other time zone, other result")
    y = c(); q(y, "set session time_zone = '+05:00'")
    z = c(); q(z, "set time_zone='+05:00'"); eq(one(z, s), b, "same settings share")
    q(z, "set @z='+01:00'"); eq(one(z, s), b, "user variables do not matter")
    q(z, "set time_zone=@z"); ne(one(z, s), one(z, s), "unknown value: not cached")
    w = c(); q(w, "create temporary table tmpx (a int)"); eq(one(w, s), a)
    s2 = "/* sqlcache: ttl=30s */ select count(*) from tmpx"
    eq(one(w, s2), 0); q(w, "insert into tmpx values (1)"); eq(one(w, s2), 1)
    # The same statement in another database is another query.
    r = direct(); q(r, f"create database {DB}_2"); q(r, f"grant all on {DB}_2.* to app@'%'"); q(r, f"create table {DB}_2.st as select 99 id")
    s3 = "/* sqlcache: ttl=30s */ select max(id) from st"
    d = c(); eq(one(d, s3), 5); q(d, f"use {DB}_2"); eq(one(d, s3), 99); d.select_db(DB); eq(one(d, s3), 5)
    q(d, "lock tables st read, v_st read"); ne(one(d, s), one(d, s)); q(d, "unlock tables"); eq(one(d, s), a)
    k = P.connector(); cur = k.cursor(); cur.execute(s); cur.fetchall(); k.cmd_reset_connection(); cur.execute(s); u1 = cur.fetchall(); cur.execute(s); eq(cur.fetchall(), u1)


@test("local")
def settings_that_change_results(P):
    """Session settings other than the obvious ones. Each query must give what the server itself gives with that setting."""
    table("sv", rows=8)
    cases = [
        ("sql_select_limit", "3", "select id from sv"),
        ("group_concat_max_len", "5", "select group_concat(id) from sv"),
        ("lc_time_names", "'de_DE'", "select monthname('2026-03-01') from sv"),
        ("div_precision_increment", "9", "select id / 7 from sv"),
        ("default_week_format", "3", "select week('2026-01-01') from sv"),
        ("block_encryption_mode", "'aes-256-ecb'", "select hex(aes_encrypt('a', repeat('k', 40))) from sv"),
        ("windowing_use_high_precision", "off", "select sum(id / 3e0) over (order by id rows 2 preceding) from sv"),
        ("sql_mode", "'PIPES_AS_CONCAT'", "select id || 'x' from sv"),
        ("collation_connection", "utf8mb4_bin", "select 'a' = 'A' from sv"),
        ("character_set_results", "latin1", "select convert(0xc3a9 using utf8mb4) from sv"),
    ]
    differ = 0
    for name, value, sql in cases:
        plain, d = P.connect(), direct(db=DB)
        want = q(d, sql)
        for _ in range(2):
            eq(q(plain, "/* sqlcache: ttl=30s */ " + sql), want, name)
        try:
            q(d, f"set {name}={value}")
        except pymysql.err.OperationalError as e:
            if e.args[0] == 1193:
                continue  # MariaDB does not have all of them
            raise
        if name == "character_set_results":
            d.encoding = value
        want2 = q(d, sql)
        differ += want2 != want
        c = P.connect(); q(c, f"set {name}={value}")
        if name == "character_set_results":
            c.encoding = value  # the client must be told as well
        for _ in range(2):
            eq(q(c, "/* sqlcache: ttl=30s */ " + sql), want2, name)
        eq(q(plain, "/* sqlcache: ttl=30s */ " + sql), want, name + " afterwards")
        # The same as part of a statement batch.
        b = P.connect(client_flag=pymysql.constants.CLIENT.MULTI_STATEMENTS)
        with b.cursor() as k:
            k.execute(f"select 1; set {name}={value}")
            while k.nextset():
                pass
        b.encoding = d.encoding
        eq(q(b, "/* sqlcache: ttl=30s */ " + sql), want2, name + " in a batch")
    assert differ >= 6, differ
    # What SET NAMES does can depend on an earlier setting.
    other = "set session character_set_collations='utf8mb4=utf8mb4_bin'" if MARIADB else "set session default_collation_for_utf8mb4=utf8mb4_general_ci"
    got = set()
    for before in (["set names utf8mb4"], [other, "set names utf8mb4"], ["set names utf8mb4", other], ["set names utf8mb4", other, "set names utf8mb4"]):
        d, c = direct(db=DB), P.connect(RU, RP)
        for x in before: q(d, x); q(c, x)
        for _ in range(2):
            s = "/* sqlcache: ttl=30s */ select collation('a') from sv"; got.add(one(d, s)); eq(one(c, s), one(d, s), str(before))
    eq(len(got), 2)
    # XPath expressions can read variables. The column makes it a query of a table.
    q(direct(db=DB), "create table sx (x text)"); q(direct(db=DB), "insert into sx values ('<a><b>b1</b><b>b2</b></a>')")
    c = P.connect()
    for i in (1, 2, 1): q(c, f"set @i={i}"); eq(one(c, "/* sqlcache: ttl=30s */ select extractvalue(x, '/a/b[$@i]') from sx"), f"b{i}")
    q(direct(db=DB), "drop table sx")


@test("local")
def read_your_writes(P):
    table("ryw")
    s = "/* sqlcache: ttl=30s, prefetch=off */ select a from ryw where id=1"
    c, o = P.connect(), P.connect()
    eq(one(c, s), "row 1"); eq(one(o, s), "row 1")
    q(c, "update ryw set a='new' where id=1")
    eq(one(o, s), "row 1", "others may see the old value within the TTL")
    eq(one(c, s), "new", "the writer sees its write")
    time.sleep(0.05)  # the writer has its answer a moment before the result is in the cache
    eq(one(o, s), "new", "and refreshed it for all")
    # In a transaction, other sessions must not get a result from before the commit once it is committed.
    q(c, "begin"); q(c, "update ryw set a='trx' where id=1")
    eq(one(c, s), "trx"); eq(one(o, s), "new")
    time.sleep(0.01)
    q(o, f"{s.replace('ttl=30s', 'ttl=30s, refresh')}")
    q(c, "commit")
    eq(one(c, s), "trx", "the stored result was made after the write but before the commit")
    p = P.connector(); k = p.cursor(prepared=True)
    k.execute("update ryw set a=? where id=?", ("prep", 1))
    k = p.cursor(); k.execute(s); eq(k.fetchall(), [("prep",)])


@test("local")
def settings_of_a_session(P):
    v = table("sess", rows=9); c, o = P.connect(), P.connect()
    s = f"select u from {v} where id=%d"
    twice = lambda k, i: one(k, s % i) == one(k, s % i)
    assert not twice(c, 1), "nothing allows it"
    q(c, "set @sqlcache = 'ttl=30s'")
    assert twice(c, 1) and not twice(o, 1), "only this session"
    # Results are the same for all, whoever allowed it, and whatever the session has set.
    q(o, "set @a = 1, @sqlcache = 'ttl=20s, prefetch=off'"); eq(one(o, s % 1), one(c, s % 1))
    eq(one(P.connect(), "/* sqlcache: ttl=30s */ " + s % 1), one(c, s % 1))
    eq(one(c, "select @sqlcache"), "ttl=30s", "the server knows it, too")
    assert one(c, "select now(6)") != one(c, "select now(6)"), "not without a table"
    # A comment counts more, and only that when it is off.
    q(c, "set @sqlcache = 'off'"); assert not twice(c, 1)
    a = one(c, "/* sqlcache: ttl=30s */ " + s % 2); eq(one(c, "/* sqlcache: ttl=30s */ " + s % 2), a)
    for end in ("set @sqlcache = null", "set @sqlcache = ''"):
        q(c, "set @sqlcache = 'ttl=30s'"); assert twice(c, 3); q(c, end); assert not twice(c, 3), end
    # Prepared statements; and a pool resets the connection.
    p = P.connector(); k = p.cursor(prepared=True)
    def run():
        k.execute(f"select u from {v} where id=?", (4,)); return k.fetchall()
    ne(run(), run()); x = p.cursor(); x.execute("set @sqlcache = 'ttl=30s'"); x.close(); eq(run(), run())
    p.cmd_reset_connection(); k = p.cursor(prepared=True); ne(run(), run(), "after the reset")
    # A shorter time than that of the user's rule, and off.
    user("sesu"); P.ctl("set", "user", "sesu", "--ttl", "60s"); time.sleep(0.1)
    u = P.connect("sesu", "sesu-pw"); assert twice(u, 5)
    q(u, "set @sqlcache = 'ttl=300ms, prefetch=off'"); a = one(u, s % 6); eq(one(u, s % 6), a); time.sleep(0.35); ne(one(u, s % 6), a)
    q(u, "set @sqlcache = 'off'"); assert not twice(u, 5); P.ctl("unset", "user", "sesu")
    # Refreshes know it.
    q(c, "set @sqlcache = 'ttl=1s'"); a = one(c, s % 7); end = time.time() + 2.5
    while time.time() < end: b = one(c, s % 7); time.sleep(0.02)
    ne(a, b); d = P.totals(); assert d["refresh"] > 0, d
    e = json.loads(P.ctl("explain", s % 1, "--user", "app", "--database", DB, "--session", "ttl=30s")); eq((e["ttl_ms"], e["because_of"]), (30_000, "what the session has set"))
    e = json.loads(tool(P, "explain_query", sql=s % 1, user="app", database=DB, session="off")); eq(e["reason"], "session_off")


def ends_by_writes(A, B, prefix):
    """Clients of A write, those of B (and A) read."""
    r, a, b = direct(db=DB), A.connect(), B.connect()
    t, w = prefix + "t", prefix + "other"; table(t); table(w)
    s = f"/* sqlcache: ttl=5m, prefetch=off */ select uuid() from {t} where id=1"
    def ends(what, f, at_once=A is B):
        old = one(b, s); eq(one(b, s), old, "stays until " + what)
        f()
        if at_once: ne(one(b, s), old, what)  # At once, on another connection.
        else: until(lambda: one(b, s) != old, what, 2)
        time.sleep(0.15); one(b, s); time.sleep(0.05)
    ends("update", lambda: q(a, f"update {t} set a='x' where id=1"))
    ends("insert", lambda: q(a, f"insert into {t} values (100, 'n')"))
    ends("other name", lambda: q(a, f"delete from {DB}.{t} where id=100"))
    ends("procedure", lambda: q(a, f"call {prefix}p()"))
    ends("ddl", lambda: q(a, f"alter table {t} add column z int"))
    p = A.connector(); k = p.cursor(prepared=True)
    ends("prepared", lambda: k.execute(f"update {t} set a=? where id=?", ("p", 1)))
    # Another table, and a write that does not pass through a proxy: the limit of this way.
    old = one(b, s); q(a, f"update {w} set a='x'"); q(r, f"update {t} set a='direct'"); time.sleep(0.3); eq(one(b, s), old)
    # A transaction counts when it ends.
    q(a, "begin"); q(a, f"update {t} set a='trx' where id=1"); time.sleep(0.2); eq(one(b, s), old, "not visible yet")
    ends("commit", lambda: q(a, "commit"))
    # A connection that ends in a transaction.
    q(a, "begin"); q(a, f"update {t} set a='gone' where id=1"); ends("lost connection", a.close, False)
    # Young enough results stay.
    m = f"/* sqlcache: ttl=5m, min_ttl=1s, prefetch=off */ select uuid() from {t} where id=2"
    a = A.connect(); old = one(b, m); t0 = time.time(); q(a, f"update {t} set a='x'"); time.sleep(0.3)
    if time.time() - t0 < 0.8: eq(one(b, m), old, "minimum")
    time.sleep(1); ne(one(b, m), old, "minimum")
    return s


@test("byw")
def writes_to_derived_table_inputs(P):
    # A write on either side must end the result, even when the join has no match.
    r, w = P.connect(), P.connect()
    q(w, "create table dep_parent (id int primary key, k int)")
    q(w, "create table dep_child (k int)")
    q(w, "insert into dep_parent values (1, 7)")
    sql = ("/* sqlcache: ttl=5m, prefetch=off */ select p.id, c.n, uuid() "
           "from dep_parent p left join (select k, count(*) n from dep_child group by k) c "
           "on p.k=c.k where p.id=1")

    def check(n):
        def read():
            rows = q(r, sql)
            eq([row[:2] for row in rows], [(1, n)])
            return rows[0][2]
        # Require fresh data immediately, then a warm entry before the next write.
        until(lambda: read() == read(), "join result should be cached", 3)

    check(None)
    q(w, "insert into dep_child values (7), (7)")
    check(2)
    q(w, "delete from dep_child")
    check(None)
    q(w, "insert into dep_child values (7)")
    check(1)
    q(w, "update dep_parent set k=8 where id=1")
    check(None)


@test("byw")
def writes_end_results(P):
    r = direct(db=DB); q(r, "create procedure bw_p() select 1")
    s = ends_by_writes(P, P, "bw_")
    # Many writers and readers: who has the answer to a write must see it, on whatever connection.
    q(r, "create table bw_n (id int primary key, n int)"); q(r, "insert into bw_n values (1,0),(2,0),(3,0),(4,0)")
    def go(i):
        a, b = P.connect(), P.connect()
        for n in range(1, 150):
            if n % 3: q(a, f"update bw_n set n={n} where id={i + 1}")
            else: q(a, "begin"); q(a, f"update bw_n set n={n} where id={i + 1}"); q(a, "commit")
            eq(one(b, f"/* sqlcache: ttl=5m */ select n from bw_n where id={i + 1}"), n)
    parallel(4, go)
    assert P.totals()["changed"] > 100
    e = json.loads(P.ctl("explain", s, "--user", "app", "--database", DB)); eq(e["ends_early"], "when a write to one of its tables passes through FunCache")
    for text in (P.ctl("changes"), P.ctl("report")): assert "passes through FunCache" in text and "PROBLEM" not in text, text
    assert not any("changes_followed" in k for k in metrics(P))


@test("byw1", "byw2")
def writes_end_results_of_all_proxies(A, B):
    q(direct(db=DB), "create procedure bx_p() select 1")
    ends_by_writes(A, B, "bx_")
    # In the shared cache, too.
    a, b = A.connect(), B.connect(); s = "/* sqlcache: ttl=5m, prefetch=off */ select uuid() from bx_t where id=3"
    old = one(a, s); until(lambda: one(b, s) == one(a, s), "shared", 3)
    old = one(a, s); q(a, "update bx_t set a='z'"); ne(one(a, s), old); until(lambda: one(b, s) != old, "shared", 2)


@test("dear")
def expensive_results_stay(P):
    # Room for about 90 results of 10 KB. Cheap ones pass through, and an expensive one is asked for rarely.
    r = direct(db=DB); q(r, "create table dear (id int primary key, b varchar(10000))"); q(r, "insert into dear select n, repeat('x', 10000) from (select a.i + 10*b.i + 100*c.i n from " +
        ", ".join(f"({' union all '.join(f'select {i} i' for i in range(10))}) {t}" for t in "abc") + ") x")
    c = P.connect(); h = "/* sqlcache: ttl=5m, prefetch=off */ "
    q(r, "create table dear1 as select b from dear where id=1"); q(r, "create view v_dear as select b, uuid() u from dear1 where sleep(0.15)=0")
    dear = h + "select b, u, %d from v_dear"
    first = [q(c, dear % i) for i in range(5)]
    for i in range(400): q(c, h + f"select b, uuid() from dear where id={100 + i}")
    t = P.totals(); assert t["evicted"] > 250, t
    eq([q(c, dear % i) for i in range(5)], first, "it takes 150 ms to get these again")


@test("local", "untilwrite")
def transactions(P, W):
    v = table("trx")
    s = f"/* sqlcache: ttl=30s */ select u from {v} where id=1"
    for X, cached in ((P, False), (W, True)):
        a = one(X.connect(), s)
        c = X.connect()
        q(c, "begin")
        eq(one(c, s) == a, cached, X.name)
        eq(bool(c.server_status & 1), True, "still in a transaction")
        q(c, "update trx set a='x' where id=2")
        ne(one(c, s), a, "after a write")
        q(c, "rollback")
        c = X.connect(autocommit=False)
        eq(one(c, s) == a, cached, "autocommit=0 " + X.name)
    # Results read from an old snapshot must not reach others.
    c = W.connect(); q(c, "start transaction with consistent snapshot")
    q(direct(db=DB), "update trx set a='later' where id=3")
    s = "/* sqlcache: ttl=30s */ select a from trx where id=3"
    eq(one(c, s), "row 3"); eq(one(W.connect(), s), "later")


@test("local", "tlsback")
def sha256_password(P, T):
    """The password goes to the server in a different form if only one of the two connections is encrypted."""
    if MARIADB: return "not in MariaDB"
    r = direct()
    for u, pw in (("s256", "geheim"), ("s256e", "")):
        q(r, f"drop user if exists {u}"); q(r, f"create user {u} identified with sha256_password by '{pw}'"); q(r, f"grant select on *.* to {u}")
        for X in (P, T):
            for tls in ({"ssl_disabled": True}, {"ssl_disabled": False, "ssl": {"check_hostname": False}}):
                eq(one(X.connect(u, pw, **tls), "select user()").split("@")[0], u)
                raises(1045, lambda: X.connect(u, "wrong", **tls))
        q(r, f"drop user {u}")


@test()
def server_refuses():
    """The client gets the server's own error, with its code: pools know what to do with it."""
    full = socket.create_server(("127.0.0.1", 0))
    e = b"\xff\x10\x04Too many connections"
    def answer():
        while True:
            try: c, _ = full.accept()
            except OSError: return
            c.sendall(bytes([len(e), 0, 0, 0]) + e); c.close()
    threading.Thread(target=answer, daemon=True).start()
    raises(1040, Proxy("full", server="127.0.0.1:%d" % full.getsockname()[1]).connect)
    full.close()


def stop(p, sig=signal.SIGTERM):
    p.p.send_signal(sig); p.p.wait(10)


def proxy_client(c):
    """What the server knows about the client of a connection."""
    return one(direct(), f"select attr_value from performance_schema.session_connect_attrs where processlist_id={one(c, 'select connection_id()')} and attr_name='_proxy_client'")


def command_line(path, u, pw):
    """The same with the client library of the database. None = it is not installed."""
    if not shutil.which("mysql"): return None
    r = subprocess.run(["mysql", "--no-defaults", f"--socket={path}", f"--user={u}", "-Ne", "select user()"], env={**os.environ, "MYSQL_PWD": pw}, capture_output=True, text=True)
    return None if "cannot be loaded" in r.stderr else r.stdout.strip() or r.stderr


@test()
def unix_socket_for_clients():
    path = f"{TMP}/clients.sock"
    P = Proxy("sock", PLAIN, socket=path)
    eq(oct(os.stat(path).st_mode & 0o777), "0o777")
    r = direct(); v = table("us")
    def at_socket(u, pw, **kw): return pymysql.connect(unix_socket=path, user=u, password=pw, database=DB, autocommit=True, **kw)
    plugins = ["mysql_native_password", "ed25519"] if MARIADB else ["caching_sha2_password", "sha256_password"]
    for i, plugin in enumerate(plugins):
        for pw in ("socket-pw", ""):
            u = f"us{i}{'' if pw else 'e'}"
            q(r, f"drop user if exists {u}"); q(r, f"create user {u} {identified(plugin, pw)}"); q(r, f"grant all on *.* to {u}")
            # Twice: the server remembers the password after the first login.
            for _ in range(2): eq(one(at_socket(u, pw), "select user()").split("@")[0], u)
            raises(1045, lambda: at_socket(u, "wrong"))
            q(r, f"alter user {u} {identified(plugin, pw)}")  # forgets the password that it has just seen
            got = command_line(path, u, pw); assert got is None or got.startswith(u + "@"), got
            q(r, f"drop user {u}")
    # Results are shared, however clients connect.
    s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    c = at_socket("app", "app-pw")
    eq(one(c, s), one(P.connect(), s), "shared")
    if not MARIADB: eq(proxy_client(c), "socket")
    # A second proxy cannot take the path, unless the first one has died.
    try: Proxy("sock2", PLAIN, socket=path); raise AssertionError("two proxies on one socket")
    except Exception as e: assert "in use" in str(e), e
    stop(P, signal.SIGKILL); assert os.path.exists(path)
    P = Proxy("sock3", PLAIN, socket=path); eq(one(at_socket("app", "app-pw"), "select 1"), 1)
    stop(P); assert not os.path.exists(path), "left behind"


@test()
def unix_socket_of_the_server():
    if not SOCKET: return "set MYSQL_SOCKET to the path of the server's socket"
    path = f"{TMP}/both.sock"
    P = Proxy("backsock", "[pool]\nenabled = true\n", server=SOCKET, socket=path)
    r = direct()
    plugins = ["mysql_native_password", "ed25519"] if MARIADB else ["caching_sha2_password", "sha256_password"]
    tls = ({"ssl_disabled": True}, {"ssl_disabled": False, "ssl": {"check_hostname": False}}, {"unix_socket": path})
    for i, plugin in enumerate(plugins):
        for pw in ("socket-pw", ""):
            for j, kw in enumerate(tls):
                u = f"bs{i}{j}{'' if pw else 'e'}"
                q(r, f"drop user if exists {u}"); q(r, f"create user {u} {identified(plugin, pw)}")
                for _ in range(2): c = P.connect(u, pw, db=None, **kw); eq(one(c, "select user()"), f"{u}@localhost"); c.close()
                raises(1045, lambda: P.connect(u, "wrong", db=None, **kw))
                got = command_line(path, u, pw); assert got is None or got.startswith(u + "@"), got
                q(r, f"drop user {u}")
    v = table("bs"); s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    eq(one(P.connect(), s), one(P.connect(unix_socket=path), s))
    # The server lets some users in because of the user of the operating system. That must not become everybody.
    import pwd
    me = pwd.getpwuid(os.getuid()).pw_name
    raises(1045, lambda: P.connect(me, "", db=None)); raises(1045, lambda: P.connect(me, "x", db=None))
    if not MARIADB:
        try: q(r, "install plugin auth_socket soname 'auth_socket.so'")
        except pymysql.err.MySQLError as e:
            if e.args[0] != 1125: return "without auth_socket"
    q(r, "drop user if exists bs_free")
    q(r, f"create user bs_free identified {'via unix_socket' if MARIADB else 'with auth_socket'} as '{me}'")
    # A server in a container has users of its own.
    try: pymysql.connect(unix_socket=SOCKET, user="bs_free").close()
    except pymysql.err.MySQLError: q(r, "drop user bs_free"); return "without auth_socket: the server does not know our user of the operating system"
    raises(1045, lambda: P.connect("bs_free", "", db=None))
    eq(one(P.connect("bs_free", "", db=None, unix_socket=path), "select user()"), "bs_free@localhost", "the same user may")
    q(r, "drop user bs_free")


def through_balancer(p, header, user="app", pw="app-pw", db=DB, **kw):
    """Connect as HAProxy would for a client."""
    s = socket.create_connection(("127.0.0.1", p.port)); s.sendall(header)
    c = pymysql.connect(user=user, password=pw, database=db, autocommit=True, defer_connect=True, read_timeout=15, **{"ssl_disabled": True, **kw})
    c.connect(s); return c


def header1(ip, port=4711): return f"PROXY TCP4 {ip} 127.0.0.1 {port} 3306\r\n".encode()
def header2(ip, port=4711): return b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c" + socket.inet_aton(ip) + socket.inet_aton("127.0.0.1") + port.to_bytes(2, "big") + b"\x0c\xea"


@test("local")
def proxy_protocol_from_a_balancer(L):
    P = Proxy("balanced", 'proxy_protocol_from = ["10.0.0.0/8", "127.0.0.1"]\n' + PLAIN)
    for h in (header1, header2):
        for tls in ({}, {"ssl_disabled": False, "ssl": {"check_hostname": False}}):
            c = through_balancer(P, h("10.9.8.7"), **tls)
            eq(one(c, "select 1"), 1)
            if not MARIADB: eq(proxy_client(c), "10.9.8.7:4711")
    eq(one(P.connect(), "select 1"), 1, "without a header")
    eq(one(through_balancer(P, b"PROXY UNKNOWN\r\n"), "select 1"), 1)
    # Nobody else may claim to be someone else.
    for X, h in ((L, header1("10.9.8.7")), (P, b"PROXY nonsense\r\n")):
        try: through_balancer(X, h); raise AssertionError("accepted")
        except (pymysql.err.OperationalError, OSError): pass


@test()
def proxy_protocol_to_the_server():
    r = direct(db=DB)
    if not MARIADB: return "not in MySQL"
    q(r, "set global proxy_protocol_networks='*'")
    P = Proxy("passed", 'proxy_protocol_from = ["127.0.0.1"]\n[backend]\ntls = "disabled"\nproxy_protocol = true\n[pool]\nenabled = true\n')
    v = table("pp")
    for net, pw in (("10.1.%", "one"), ("10.2.%", "two")):
        q(r, f"drop user if exists pp@'{net}'"); q(r, f"create user pp@'{net}' identified by '{pw}'"); q(r, f"grant select on {DB}.* to pp@'{net}'")
    def at_(ip, pw): return through_balancer(P, header1(ip), "pp", pw)
    s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    got = []
    for _ in range(2):
        for ip, pw in (("10.1.0.1", "one"), ("10.1.0.2", "one"), ("10.2.0.1", "two")):
            c = at_(ip, pw); eq(one(c, "select current_user()"), f"pp@{ip[:5]}%"); eq(one(c, "select user()"), f"pp@{ip}"); got.append(one(c, s)); c.close()
            time.sleep(0.05)
        raises(1045, lambda: at_("10.1.0.1", "two")); raises(1045, lambda: at_("10.3.0.1", "one"))
    a, b, c = got[:3]
    eq(a, b, "one account, one result"); ne(a, c, "another account with the same name"); eq(got[3:], got[:3], "from the cache")
    q(r, "drop user pp@'10.1.%', pp@'10.2.%'")


class Counter:
    """Passes connections on to a port and counts the bytes in both directions."""
    def __init__(self, port):
        self.to, self.n = port, [0, 0]
        self.s = socket.create_server(("127.0.0.1", 0)); self.port = self.s.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        while True:
            a = self.s.accept()[0]; b = socket.create_connection(("127.0.0.1", self.to))
            for i, x, y in ((0, a, b), (1, b, a)): threading.Thread(target=self.copy, args=(i, x, y), daemon=True).start()

    def copy(self, i, x, y):
        try:
            while d := x.recv(65536): self.n[i] += len(d); y.sendall(d)
        except OSError: pass
        for s in (x, y):
            try: s.shutdown(socket.SHUT_RDWR)
            except OSError: pass


@test()
def compression():
    r = direct(db=DB); q(r, "create table pk (id int primary key, a mediumtext)")
    text = "".join(f"line {i} of a text that repeats itself; " for i in range(12_000)); noise = os.urandom(300_000).hex()
    q(r, "insert into pk values (1,%s),(2,%s),(3,'short')", (text, noise))
    size = len(text)
    servers = Counter(PORT)
    for to_server in ([], ["zstd", "zlib"], ["zlib"]):
        name = "pk" + "".join(to_server)
        P = Proxy(name, f'[backend]\ntls = "disabled"\ncompression = {json.dumps(to_server)}\n[pool]\nenabled = true', server=f"127.0.0.1:{servers.port}")
        clients = Counter(P.port)
        def session(**kw): return mysql.connector.connect(host="127.0.0.1", port=clients.port, user="app", password="app-pw", database=DB, autocommit=True, ssl_disabled=True, **{"use_pure": True, **kw})
        def cli(*a, sql="select a from pk where id=1"):
            r = subprocess.run(["mysql", "--no-defaults", "--protocol=tcp", "--host=127.0.0.1", f"--port={clients.port}", "--user=app", "--ssl-mode=disabled", "-rNe", sql, *a, DB], env={**os.environ, "MYSQL_PWD": "app-pw"}, capture_output=True, text=True)
            return None if "cannot be loaded" in r.stderr else r.stdout.rstrip("\n") or r.stderr
        # Passed on, stored, and from the cache.
        for sql in ("select a from pk where id=1", "/* sqlcache: ttl=60s */ select a from pk where id=1", "/* sqlcache: ttl=60s */ select a from pk where id=1"):
            for how in ("no", "zlib", "zstd-1", "zstd-15"):
                clients.n[1] = 0
                if "zstd" in how:
                    got = cli("--compression-algorithms=zstd", "--zstd-compression-level=" + how[5:], sql=sql) if shutil.which("mysql") else None
                    if got is None: continue
                else:
                    c = session(compress=how == "zlib"); k = c.cursor(); k.execute(sql); got = k.fetchall()[0][0]
                    k.execute("select a from pk where id=2"); eq(k.fetchall(), [(noise,)]) if how == "zlib" and "cache" not in sql else k.fetchall()
                    k.execute("select a from pk where id=3"); eq(k.fetchall(), [("short",)])
                    clients.n[1] -= len(noise) if how == "no" else len(noise) // 2
                    c.close()
                eq(got, text, f"{name} {how}")
                assert (clients.n[1] > size) == (how == "no") and (how == "no" or clients.n[1] < size // 3), f"{name} {how}: {clients.n[1]} of {size} bytes"
        # What clients send, longer than one compressed packet; and many short commands on one connection.
        c = session(compress=True); k = c.cursor(); before = clients.n[0]
        k.execute("replace into pk values (4,%s)", (text * 3,)); assert clients.n[0] - before < size, "not compressed"
        k.execute("select length(a), a = repeat((select a from pk where id=1), 3) from pk where id=4"); eq(k.fetchall(), [(3 * size, 1)])
        for i in range(600): k.execute(f"select {i}"); eq(k.fetchall(), [(i,)])
        p = c.cursor(prepared=True)
        for i in (1, 3, 1): p.execute("select a from pk where id=%s", (i,)); eq(p.fetchall(), [(text if i == 1 else "short",)])
        c.close()
        if mysql.connector.HAVE_CEXT:
            c = session(compress=True, use_pure=False); c.cmd_change_user("app", "app-pw", DB); k = c.cursor(); k.execute("select a from pk where id=1"); eq(k.fetchall(), [(text,)]); c.close()
        # The other side, also with connections from the pool.
        for _ in range(3):
            servers.n[1] = 0; c = P.connect(); eq(one(c, "select a from pk where id=1"), text)
            assert (servers.n[1] < size // 3) == bool(to_server), f"{name}: {servers.n[1]} from the server"
            on = q(c, "show session status like 'Compression'")
            if on and not MARIADB: eq(on[0][1], "ON" if to_server else "OFF")
            c.close(); time.sleep(0.05)
        assert P.totals()["pool_reused"] > 0
        stop(P)
    q(r, "drop table pk")


def replies(c, sql):
    """The packets that answer a statement."""
    got = []
    def more():
        got.append(bytes(c._read_packet()._data)); return got[-1]
    c._execute_command(3, sql)
    try:
        if more()[0] == 0: return got
        for _ in range(got[0][0]): more()
        if not c.client_flag & 1 << 24: more()
        while more()[0] != 0xfe: pass
    except pymysql.err.MySQLError as e: got.append(repr(e))
    return got


@test("local")
def session_tracking(P):
    TRACK, EOF = 1 << 23, 1 << 24
    q(direct(db=DB), "create table strk (id int primary key auto_increment, a int)"); q(direct(db=DB), "insert into strk (a) values (1)")
    statements = ["set session_track_schema=1", f"use {DB}", "set names latin1", "set time_zone='+02:00'", "select 1", "set session_track_system_variables='time_zone,sort_buffer_size,autocommit'", "set sort_buffer_size=300000", "set @a=1",
                  "set session_track_state_change=1", "set @a=2", "set session_track_transaction_info=" + ("CHARACTERISTICS" if MARIADB else "'CHARACTERISTICS'"), "begin", "select * from strk", "commit", "start transaction read only", "select * from strk",
                  "rollback", "select * from strk", "do 1", "create temporary table stt (a int)", "select nothing", "use nowhere"]
    for flags in (TRACK, TRACK | EOF, 0):
        cs = [direct("app", "app-pw", DB, client_flag=flags, ssl_disabled=True), P.connect(client_flag=flags)]
        assert (cs[1].server_capabilities & TRACK != 0) and all(c.client_flag & TRACK == flags & TRACK for c in cs)
        told = 0
        for s in statements:
            a, b = (replies(c, s) for c in cs)
            eq(b, a, s); told += b"\x05utf8" in b"".join(x for x in a if type(x) is bytes) or any(type(x) is bytes and x[:1] == b"\0" and len(x) > 7 for x in a)
        assert (told > 5) == bool(flags), told
    # Clients with and without it share results; nothing about a session gets into them.
    s = f"/* sqlcache: ttl=60s */ select a, (select uuid()) u from strk"
    want = None
    for flags in (TRACK | EOF, EOF, TRACK | EOF):
        c = P.connect(client_flag=flags); q(c, "set names utf8mb4"); q(c, f"use {DB}")
        got = replies(c, s); want = want or got; eq(got, want, "shared")
    q(direct(db=DB), "drop table strk")


@test()
def compression_in_memory():
    """Results are compressed when memory is short, except those used often and those that do not get smaller."""
    r = direct(db=DB)
    q(r, "create table cm (id int primary key, a text, b text)")
    noise = [os.urandom(10_000).hex() for _ in range(3)]
    q(r, "insert into cm values " + ",".join(["(%s,%s,%s)"] * 200), [x for i in range(200) for x in (i, f"customer {i} state paid; " * 1500, "")])
    P = Proxy("cm", PLAIN + '[cache]\nlocal_size = "2MB"\nmax_result = "200KB"\ncompress = "auto"\n[prefetch]\nenabled = false\n')
    A = Proxy("cma", PLAIN + '[cache]\ncompress = "always"\ncompress_method = "zstd"\n')
    def cache(p): return json.loads(p.ctl("status"))["local_cache"]
    def get(c, i, n=1): return [q(c, f"/* sqlcache: ttl=60s */ select id, a, uuid() from cm where id={i} and 0<{n}") for _ in range(1)][0]
    c = P.connect()
    # Enough room.
    for i in range(20): get(c, i)
    eq(cache(P)["compressed_entries"], 0)
    # Not any more: the later ones are compressed, so many more fit.
    first = {i: get(c, i) for i in range(20, 200)}; time.sleep(0.1)
    first.update({i: get(c, i) for i in range(20, 200)})
    s = cache(P); assert s["compressed_entries"] > 100 and s["saved_bytes"] > 3e6 and s["bytes"] <= 2 << 20, s
    assert re.search(r"[\d,]+ of them are compressed, which saves [\d.]+ MB", P.ctl("report", "--since", "start"))
    # The same answers, with the flags of the session, and in the binary protocol from its own entry.
    n = P.totals()["hit_local"]; same = sum(get(c, i) == first[i] for i in range(100, 200)); assert same > 80, same
    for i in range(100, 200): eq(get(c, i)[0][1], f"customer {i} state paid; " * 1500)
    assert P.totals()["hit_local"] > n + 150
    q(c, "set autocommit=0"); eq(get(c, 199)[0][:2], first[199][0][:2]); q(c, "set autocommit=1")
    # One that is used all the time is unpacked for good.
    before = P.totals(); x = get(c, 199)
    for _ in range(300): eq(get(c, 199), x)
    after = P.totals(); assert after["unpacked_for_good"] > before["unpacked_for_good"], after
    assert after["unpacked"] - before["unpacked"] < 60, "it stays unpacked"
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    assert re.search(r"funcache_local_cache_saved_bytes\{?.* [1-9]", m) and "decompress" in m
    # Always, but not if it does not help.
    c = A.connect(); kc = A.connector(); k = kc.cursor(prepared=True)
    for i in range(3):
        a = get(c, i); eq(get(c, i), a)
        for _ in range(2): k.execute("/* sqlcache: ttl=60s */ select a from cm where id=%s", (i,)); eq(k.fetchall(), [(f"customer {i} state paid; " * 1500,)])
        q(r, "update cm set b=%s where id=%s", (noise[i], i)); s = f"/* sqlcache: ttl=60s */ select b from cm where id={i}"
        for _ in range(2): eq(one(c, s), noise[i])
    s = cache(A); assert s["compressed_entries"] >= 6 and s["saved_bytes"] > 0, s
    q(r, "drop table cm")


@test("local", "tlsback")
def procedures_with_cursors(P, T):
    """The server then reports a cursor, which means something else when the client has asked for one."""
    d = direct(db=DB)
    q(d, "drop procedure if exists curs")
    q(d, "create procedure curs() begin declare x int; declare c cursor for select 7 union select 8; open c; fetch c into x; select x as r; close c; select 2 as r; end")
    for X in (P, T):
        c = X.connect()
        k = c.cursor()
        for _ in range(2):
            k.execute("call curs()"); r = [k.fetchall()]
            while k.nextset(): r.append(k.fetchall())
            eq(r, [((7,),), ((2,),), []]); eq(one(c, "select 3"), 3)
        c = X.connector(); k = c.cursor(prepared=True); k.execute("call curs()"); eq(k.fetchall(), [(7,)])
    q(d, "drop procedure curs")


@test("local")
def prepared_locking_reads(P):
    table("ps_lock")
    sql = "/* sqlcache: ttl=5m, prefetch=off */ select uuid() from ps_lock where id=?"
    with P.connector() as c:
        for clause in ("", " for update", " lock in share mode"):
            statement = sql + clause
            with c.cursor(prepared=True) as k:
                def read():
                    k.execute(statement, (1,))
                    return k.fetchall()[0][0]
                if clause:
                    ne(read(), read(), clause)
                else:
                    eq(read(), read(), "ordinary prepared read should hit the cache")


@test("local")
def prepared_statements(P):
    v = table("ps")
    c = P.connector()
    k = c.cursor(prepared=True)
    s = f"/* sqlcache: ttl=30s */ select u, a from {v} where id=? and a=?"
    def run(k, *a):
        k.execute(s, a); return k.fetchall()
    a = run(k, 1, "row 1")
    # Not a statement for users without the privilege. MySQL 9.7 does not even answer with an error.
    pair = direct("app", "app-pw", DB), P.connect()
    got = []
    for x in pair:
        x._execute_command(0x16, "set global sort_buffer_size=300000")
        try: got.append(bytes(x._read_packet()._data[5:]))
        except pymysql.err.MySQLError as e: got.append(e.args)
        eq(one(x, "select 5"), 5)
    eq(got[1], got[0])
    c2 = P.connector()
    eq(run(k, 1, "row 1"), a); eq(run(c2.cursor(prepared=True), 1, "row 1"), a)
    b = run(k, 2, "row 2")
    ne(a, b); eq(run(k, 2, "row 2"), b); eq(run(k, 3, "nope"), []); eq(run(k, 1, "row 1"), a)
    q(direct(db=DB), "create table ps_t (i int, d decimal(10,3), f double, dt datetime(3), s text, b blob, n int)")
    k = c.cursor(prepared=True)
    row = (1, "2.500", 1.25, "2024-01-02 03:04:05.678", "é😀", b"\x00\xff", None)
    k.execute("insert into ps_t values (?,?,?,?,?,?,?)", row)
    k.execute("/* sqlcache: ttl=5s */ select * from ps_t where i=? or n is null", (1,)); x = k.fetchall()
    k.execute("/* sqlcache: ttl=5s */ select * from ps_t where i=? or n is null", (1,)); eq(k.fetchall(), x)


# ---------------------------------------------------------------- load control

@test("local")
def coalescing(P):
    v = table("co", rows=1, slow=0.7)
    s = f"/* sqlcache: ttl=5s, prefetch=off */ select u from {v}"
    cs = [P.connect() for _ in range(25)]
    t0 = time.time()
    r = parallel(25, lambda i: one(cs[i], s))
    eq(len(set(r)), 1, "one execution")
    assert time.time() - t0 < 1.3, time.time() - t0
    # An error goes to all waiters.
    q(direct(db=DB), "create view v_err as select (select id from co union select 2) x from co where sleep(0.3)=0")
    def err(i):
        return raises(1242, lambda: q(cs[i], "/* sqlcache: ttl=5s */ select * from v_err"))
    parallel(10, err)
    # If the first client goes away, the others still get the answer from the same execution.
    v = table("co2", rows=1, slow=0.8)
    s = f"/* sqlcache: ttl=5s, prefetch=off */ select u from {v}"
    first = P.connect()
    first._execute_command(3, s)
    time.sleep(0.2)
    threading.Timer(0.2, lambda: first._force_close()).start()
    eq(len(set(parallel(10, lambda i: one(cs[i], s)))), 1)
    # A result that is too large is not shared, but everybody gets one.
    s = f"/* sqlcache: ttl=5s */ select repeat('a', 5000000), {random.random()}"
    big = [P.connect(max_allowed_packet=1 << 26) for _ in range(4)]
    eq(set(parallel(4, lambda i: len(one(big[i], s)))), {5000000})


@test("limit3")
def not_cacheable_after_all(P):
    """Clients that waited for a result nobody may share run the query themselves, but not all at once."""
    v = table("co_w", slow=0.15)
    cs = [P.connect() for _ in range(12)]
    r, most, end = direct(), [0], [False]

    def watch():
        while not end[0]:
            n = one(r, "select count(*) from information_schema.processlist where info like '%co_w%' and info not like '%processlist%'")
            most.append(n); time.sleep(0.01)
    w = threading.Thread(target=watch); w.start()
    for i in range(1, 6):
        s = f"/* sqlcache: ttl=9s */ select u, 1/0 from {v} where id={i}"
        t = time.time()
        us = parallel(12, lambda c: q(cs[c], s)[0][0])
        took = time.time() - t
        eq(len(set(us)), 12, "each runs its own")
        # 1 + 11/3 rounds; one less when the pattern is known and nobody waits for the first.
        assert took < 0.15 * (6 if i <= 3 else 5) + 0.25, (i, took)
    end[0] = True; w.join()
    assert 2 <= max(most) <= 4, max(most)  # the first client and up to 3 others
    # Clients that read slowly keep nobody else from running it: the turn ends when the answer begins.
    s = "/* sqlcache: ttl=9s */ select " + ",".join(f"repeat('{x}', 3000000)" for x in "abcdef")
    first = P.connect(); first._execute_command(3, s); time.sleep(0.01)
    for c in cs[:6]: c._execute_command(3, s)
    t = time.time(); eq(len(q(cs[7], s)[0]), 6); assert time.time() - t < 3, time.time() - t


def hot(P, name, sessions, seconds=5, slow=0.25, idle=0):
    """Read one slow query in a loop. Returns (executions seen, latencies after the first)."""
    v = table(name, rows=1, slow=slow)
    s = f"/* sqlcache: ttl=1s */ select u from {v}"
    cs = [P.connect() for _ in range(sessions + idle)]
    for c in cs:
        q(c, "select 1")
    one(cs[0], s)
    for c in cs:
        one(c, s)  # idle sessions become candidates for borrowing
    ids, lat = set(), []
    def go(i):
        end = time.time() + seconds
        while time.time() < end:
            t = time.time(); u = one(cs[i], s); lat.append(time.time() - t); ids.add(u); time.sleep(0.01)
    parallel(sessions, go)
    lat.sort()
    return ids, lat


@test("local")
def prefetch_borrows_idle_session(P):
    ids, lat = hot(P, "pf1", 2, slow=0.12, idle=3)
    assert 4 <= len(ids) <= 14, f"{len(ids)} executions"
    assert lat[int(len(lat) * 0.99)] < 0.08, f"99% latency {lat[int(len(lat) * 0.99)]:.3f}"
    assert sum(l > 0.1 for l in lat) <= 1, f"slow answers: {[round(l, 3) for l in lat[-5:]]}"


@test("prefetchuser")
def prefetch_with_account(P):
    ids, lat = hot(P, "pf2", 3, slow=0.3)
    assert 4 <= len(ids) <= 20, f"{len(ids)} executions"
    assert sum(l > 0.2 for l in lat) == 0, f"slow answers: {[round(l, 3) for l in lat[-5:]]}"


@test("prefetchuser")
def prefetch_many_at_once(P):
    """70 results that take 0.1 s each second need more connections than a refresh starts with."""
    v = table("pfm", rows=1, slow=0.1); lat, end = [], time.time() + 8

    def go(n):
        c = P.connect()
        while time.time() < end:
            for i in range(n, 70, 10):
                t = time.time(); q(c, f"/* sqlcache: ttl=1s */ select u, {i} from {v}"); lat.append((t, time.time() - t))
            time.sleep(0.02)
    parallel(20, lambda i: go(i % 10))
    late = [x for t, x in lat if t > end - 3]
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    allowed = [float(l.split()[-1]) for l in m.splitlines() if l.startswith("funcache_refresh_queue") and 'state="allowed"' in l][0]
    assert allowed > 4, m
    assert sum(x > 0.05 for x in late) < 0.02 * len(late), f"{sum(x > 0.05 for x in late)} of {len(late)} waited, {allowed} at once"
    return f"{allowed:.0f} at once"


@test("pool")
def prefetch_on_pooled_connection(P):
    # 0.4 s is too slow for borrowing, so only a pooled connection can do it.
    for c in [P.connect() for _ in range(3)]:
        c.close()
    time.sleep(0.2)
    ids, lat = hot(P, "pf4", 1, slow=0.4)
    assert 4 <= len(ids) <= 10 and max(lat) < 0.2, (len(ids), sorted(lat)[-4:])


@test("prefetchuser", "local")
def prefetch_prepared_with_settings(P, L):
    """The refreshed result must be made under the settings of the session that asked."""
    v = table("pf5")
    q(direct(db=DB), "create view v_tz as select id, from_unixtime(86400) t, (select uuid()) u from pf5")
    for X in (P, L):
        c, idle = X.connector(), X.connector()
        for x in (c, idle):
            k = x.cursor(); k.execute("set time_zone='+03:00'")
        k, i = c.cursor(prepared=True), idle.cursor(prepared=True)
        s = "/* sqlcache: ttl=1s */ select u, t from v_tz where id=?"
        i.execute(s, (3,)); i.fetchall()
        seen, end = set(), time.time() + 3
        while time.time() < end:
            k.execute(s, (3,)); seen.add(k.fetchall()[0]); time.sleep(0.02)
        eq({t.hour for _, t in seen}, {3}, X.name)
        assert 3 <= len(seen) <= 6, len(seen)
        d = [r for r in json.loads(X.ctl("queries", "--limit", "10000", "--json")) if "v_tz" in r["text"] and "where" in r["text"]]
        assert d[0]["refresh"] >= 2, d


@test("local")
def prefetch_stops_when_unused(P):
    v = table("pf3", rows=1)
    s = f"/* sqlcache: ttl=400ms */ select u from {v}"
    c = P.connect(); [one(c, s) for _ in range(5)]
    d = lambda: [r for r in json.loads(P.ctl("queries", "--limit", "10000", "--json")) if v in r["text"]][0]["refresh"]
    time.sleep(1.5); n = d(); time.sleep(1); eq(d(), n)
    assert n <= 2, n


@test("pool")
def pool_reuses_connections(P):
    for u in ("po1", "po2"):
        user(u)
    ids = set()
    for i in range(20):
        u = f"po{i % 2 + 1}"
        c = P.connect(u, u + "-pw")
        eq(q(c, "select current_user(), database(), @x, @@session.sort_buffer_size = 3000000"), ((u + "@%", DB, None, 0),), "clean session")
        ids.add(one(c, "select connection_id()"))
        q(c, "set @x=1, sort_buffer_size=3000000"); q(c, "create temporary table tt (a int)"); q(c, "begin")
        c.close(); time.sleep(0.03)
    assert len(ids) <= 12, f"{len(ids)} server connections for 20 logins"
    assert P.totals()["pool_reused"] >= 8


# ---------------------------------------------------------------- statistics

def metrics(P):
    """{name{labels}: value}, after checking that the page is well formed."""
    page = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    out, types = {}, {}
    for l in page.splitlines():
        if l.startswith("# TYPE"):
            _, _, n, t = l.split()
            assert n not in types, f"{n} twice"
            types[n] = t
        elif not l.startswith("#"):
            l = l.replace('db_cluster="default",', "").replace('{db_cluster="default"}', "")
            m = re.fullmatch(r'(funcache_\w+(?:{(?:\w+="(?:[^"\\\\]|\\\\.)*",?)+})?) ([-+.\w]+)', l)
            assert m, l
            assert m[1] not in out, l
            out[m[1]] = float(m[2])
            assert any(m[1].split("{")[0] in (n, n + "_bucket", n + "_sum", n + "_count") for n in types), l
    return out


def pattern(P, text):
    return [r for r in json.loads(P.ctl("queries", "--limit", "10000", "--json")) if text in r["text"]][0]


@test("conns")
def what_connections_do(P):
    v = table("conns", rows=1, slow=1.5)
    def s(want):
        good = lambda: all(metrics(P)[f'funcache_{a}{{state="{b}"}}'] == n for (a, b), n in want.items())
        try: until(good, "", 5)
        except AssertionError: raise AssertionError(f"wanted {want}, got { {a[9:]: b for a, b in metrics(P).items() if 'connections' in a} }")
    F, B = "connections", "database_connections"
    s(want={(F, "active"): 0, (F, "idle"): 0, (B, "active"): 0, (B, "pool"): 0})
    a, b, c, d = (P.connect(autocommit=x) for x in (True, True, True, False))
    s(want={(F, "active"): 0, (F, "idle"): 4, (B, "active"): 0, (B, "idle"): 4})
    q(d, "start transaction"); q(d, "select 1")
    # Two clients want the same: one query.
    x = [threading.Thread(target=one, args=(k, f"/* sqlcache: ttl=20s, prefetch=off */ select u from {v}")) for k in (a, b)]
    [t.start() for t in x]
    s(want={(F, "active"): 2, (F, "in_transaction"): 1, (F, "idle"): 1, (B, "active"): 1, (B, "in_transaction"): 1, (B, "idle"): 2})
    [t.join() for t in x]
    q(d, "commit")
    s(want={(F, "active"): 0, (F, "in_transaction"): 0, (F, "idle"): 4, (B, "idle"): 4})
    # A client that disappears in the middle of a query: the connection is usable afterwards.
    c._execute_command(3, f"select u, 2 from {v}"); time.sleep(0.2); c._force_close()
    for k in (a, b, d): k.close()
    s(want={(F, "active"): 0, (F, "idle"): 0, (B, "active"): 0, (B, "idle"): 0, (B, "pool"): 4})
    m = metrics(P); eq((m["funcache_connections_open"], m["funcache_database_connections_open"]), (0, 4))


@test("statsonly")
def report_and_metrics(P):
    v, w = table("rep", rows=3), table("cand", rows=3, slow=0.01)
    c = P.connect()
    s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    for _ in range(20):
        one(c, s)
    for i in range(60):
        one(c, f"select u from {w} where id={i % 3 + 1}")
    q(c, f"select id from {w} for update")
    m, t = metrics(P), P.totals()
    eq([m[f'funcache_answers_total{{source="{x}"}}'] for x in ("local", "shared", "waited", "database")], [19, 0, 0, 1])
    eq(m['funcache_answers_total{source="not_cached"}'], t["bypass"])
    eq(m['funcache_not_cached_total{reason="no_rule"}'], t["not_cached"]["no_rule"])
    eq(m['funcache_response_seconds_count{source="local"}'], 19)
    eq(m['funcache_response_seconds_bucket{source="local",le="+Inf"}'], 19)
    assert m["funcache_database_saved_seconds_total"] > 0
    i = pattern(P, w)["id"]
    eq(m[f'funcache_query_answers_total{{query="{i}",source="database"}}'], 60)
    r = json.loads(P.ctl("report", "--json"))
    d = [x for x in r["candidates"] if x["id"] == i][0]
    assert d["better"]["outdated_pct"] == 100, "uuid() changes every time"
    eq([x["calls"] for x in r["works"] if v in x["text"]], [20])
    assert "locking_read" in [x["reason"] for x in r["not_cached"]], r["not_cached"]
    text = P.ctl("report", "--since", "5m")
    assert d["command"] in text and "local cache" in text, text
    # The command works as it is.
    P.ctl(*d["command"].split()[1:])
    one(c, f"select u from {w} where id=1"); one(c, f"select u from {w} where id=1")
    assert pattern(P, w)["hit_local"] >= 1
    assert P.ctl("report", "--since", "0s", ok=False)[0] != 0
    for since in ("1m", "start"):
        x = [r for r in json.loads(P.ctl("queries", "--since", since, "--json")) if r["id"] == i][0]
        assert x["calls"] >= 60, (since, x["calls"])
    assert "start" in P.ctl("queries", "--since", "soon", ok=False)[1]


@test("local")
def outdated_answers_are_found(P):
    v = table("outd", rows=1)
    q(direct(db=DB), f"create table if not exists outd_t (id int primary key, n int)")
    q(direct(db=DB), "replace into outd_t values (1, 0)")
    c = P.connect()
    for i in range(40):
        if i % 4 == 0:
            q(c, f"update outd_t set n={i} where id=1")
        one(c, "select n from outd_t where id=1")
    r = pattern(P, "select n from outd_t")
    assert r["would_hit_pct"][2] >= 95 and r["outdated_pct"][2] >= 80, r


@test("prefetchuser")
def refreshes_used_or_not(P):
    # Slow enough to matter in the report next to the other tests of this proxy.
    v = table("ru", rows=2, slow=0.02)
    c = P.connect()
    a, b = (f"/* sqlcache: ttl=600ms */ select {x} from {v} where id=1" for x in ("u", "u, id"))
    end = time.time() + 3
    q(c, b); q(c, b); q(c, b)
    while time.time() < end:
        one(c, a); time.sleep(0.02)
    time.sleep(1.3)
    ra, rb = pattern(P, f"select u from {v}"), pattern(P, f"select u, id from {v}")
    assert ra["refresh_used"] >= 3 and ra["refresh_unused"] <= 1 and ra["refresh_hits"] > 50, ra
    eq((rb["refresh"], rb["refresh_used"], rb["refresh_unused"]), (1, 0, 1), "nobody used it")
    for r in (ra, rb):
        eq(r["refresh_used"] + r["refresh_unused"], r["refresh"])
        assert r["refresh_same"] == 0, "uuid() changes every time"
    t = json.loads(P.ctl("report", "--json"))
    assert t["refresh"]["unused"] >= 1 and rb["id"] in [x["id"] for x in t["wasted_refreshes"]], t["refresh"]


@test("quiet")
def statistics_switched_off(P):
    c = P.connect()
    v = table("qu", rows=1)
    for _ in range(5):
        one(c, f"/* sqlcache: ttl=60s */ select u from {v}")
    m = metrics(P)
    eq(m['funcache_answers_total{source="local"}'], 4)
    assert not [k for k in m if "response_seconds" in k or "query=" in k]
    eq(pattern(P, v)["sampled"], 0)
    assert "local cache" in P.ctl("report")


@test("fdb1", "tiny")
def evicted_too_early(A, T):
    v = table("ev", rows=1)
    c = T.connect()
    f = lambda i: q(c, f"/* sqlcache: ttl=60s */ select u, repeat('x', 200000), {i} from {v}")
    first = [f(i) for i in range(30)]
    time.sleep(1)
    eq([f(i) for i in range(30)], first, "from the shared cache")
    t = T.totals()
    assert t["evicted"] >= 20 and t["early_shared"] >= 15 and t["hit_shared"] >= 15, t
    assert t["shared_found"] >= 15 and t["shared_stored"] >= 25, t
    r = T.ctl("report")
    assert "Raise cache.local_size" in r and "lookups" in r, r


# ---------------------------------------------------------------- several proxies

@test("fdb1", "fdb2")
def shared_cache(A, B):
    v = table("sh")
    s = f"/* sqlcache: ttl=20s */ select u from {v} where id=1"
    a = one(A.connect(), s)
    time.sleep(0.3)
    eq(one(B.connect(), s), a, "second proxy uses the stored result")
    assert B.totals()["hit_shared"] >= 1
    # Larger than one FoundationDB value.
    s = f"/* sqlcache: ttl=20s */ select u, repeat(uuid(), 20000) from {v} where id=1"
    a = q(A.connect(), s); time.sleep(0.5); eq(q(B.connect(), s), a)


@test("fdb1", "fdb2")
def shared_coalescing(A, B):
    v = table("shc", rows=1, slow=1.5)
    s = f"/* sqlcache: ttl=10s, prefetch=off */ select u from {v}"
    cs = [(A, B)[i % 2].connect() for i in range(16)]
    eq(len(set(parallel(16, lambda i: one(cs[i], s)))), 1, "one execution for two proxies")


@test("fdb1", "fdb2")
def shared_rules_and_flush(A, B):
    v = table("shr")
    a, b = A.connect(), B.connect()
    s = f"select u from {v} where id=1"
    A.ctl("set", "table", f"{DB}.{v}", "--ttl", "60s")
    time.sleep(1); q(a, "select 1"); q(b, "select 1")
    x = one(a, s); eq(one(a, s), x)
    time.sleep(0.3); eq(one(b, s), x)
    B.ctl("flush", "--table", f"{DB}.{v}")
    time.sleep(1); q(a, "select 1"); q(b, "select 1")
    y = one(a, s); ne(y, x); time.sleep(0.3); eq(one(b, s), y)
    assert len(json.loads(A.ctl("status"))["nodes"]) >= 2


@test("fdb1", "victim")
def proxy_crash_releases_lease(A, V):
    v = table("cr", rows=1, slow=6)
    s = f"/* sqlcache: ttl=20s, prefetch=off */ select u from {v}"
    V.connect()._execute_command(3, s)
    time.sleep(1)
    r = {}
    t0 = time.time()
    t = threading.Thread(target=lambda: r.update(u=one(A.connect(), s)))
    t.start(); time.sleep(0.5); V.p.send_signal(signal.SIGKILL); t.join()
    dt = time.time() - t0
    assert r.get("u") and 6 < dt < 11.5, f"took {dt:.1f} s"


@test("fdb1", "fdb2", "stall")
def stalled_proxy_does_not_replace_newer_result(A, B, S):
    v = table("stalled", rows=1, slow=1)
    s = f"/* sqlcache: ttl=60s, prefetch=off */ select u from {v}"
    S.connect()._execute_command(3, s)
    time.sleep(0.4)
    S.p.send_signal(signal.SIGSTOP)
    try:
        new = one(A.connect(), s)
        time.sleep(1)
    finally:
        S.p.send_signal(signal.SIGCONT)
    time.sleep(1.5)
    eq(one(B.connect(), s), new, "the newer result stays")


@test("fdb1", "fdb2")
def shared_prefetch(A, B):
    v = table("shp", rows=1, slow=0.12)
    s = f"/* sqlcache: ttl=1s */ select u from {v}"
    cs = [(A, B)[i % 2].connect() for i in range(8)]
    for c in cs:
        one(c, s)
    ids, lat = set(), []
    def go(i):
        end = time.time() + 5
        while time.time() < end:
            t = time.time(); ids.add(one(cs[i], s)); lat.append(time.time() - t); time.sleep(0.02)
    parallel(4, go)
    assert 4 <= len(ids) <= 14, f"{len(ids)} executions"
    assert sum(l > 0.1 for l in lat) <= 4, sorted(lat)[-8:]


# ----------------------------------------------------------------

NOFDB = f"{TMP}/nobody.cluster"; open(NOFDB, "w").write("a:b@127.0.0.1:1")
FD = f'[shared]\nshare = "always"\n[fdb]\ncluster_file = "{FDB}"\nprefix = "fctest-{RUN}"\n'
AUTO = FD.replace('"always"', '"auto"')
PLAIN = '[backend]\ntls = "disabled"\n'
def group_proxy(name):
    """A proxy with two server groups, a and b, in front of the same server."""
    p = Proxy.__new__(Proxy)
    p.name, p.port, p.port_b, p.admin = name, free_port(), free_port(), free_port()
    p.log, p.conf = f"{TMP}/{name}.log", f"{TMP}/{name}.toml"
    back = f'[group.backend]\naddress = "{HOST}:{PORT}"\ntls = "disabled"\n'
    with open(p.conf, "w") as f:
        f.write(f'threads = 2\n{FD}[cache]\nlocal_size = "40MB"\n[admin]\nlisten = "127.0.0.1:{p.admin}"\n'
                f'[[group]]\nname = "a"\nlisten = "127.0.0.1:{p.port}"\n{back}[group.quota]\nlocal_size = "8MB"\nshared_size = "2MB"\n'
                f'[[group]]\nname = "b"\nlisten = "127.0.0.1:{p.port_b}"\n{back}[group.quota]\nmax_connections = 3\n')
    p.start()
    return p


@test("fdb1")
def server_groups(_):
    P, Q = group_proxy("groups1"), group_proxy("groups2")
    v = table("sg")
    r = direct(db=DB)
    q(r, "create table sg_big (id int primary key, b mediumblob)")
    q(r, "insert into sg_big select id, random_bytes(1000) from sg")
    for i in range(1, 6):
        q(r, f"update sg_big set b=concat({','.join(['random_bytes(1000)'] * 250)}) where id={i}")
    at = lambda p, port: pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, autocommit=True, ssl_disabled=True, read_timeout=15)
    use = lambda: {g["server_group"]: g for g in json.loads(P.ctl("groups", "--json"))}

    # Rules and results of one group mean nothing to the other.
    code, err = P.ctl("rules", ok=False)
    assert code and "a, b" in err, err
    P.ctl("-g", "a", "set", "user", "app", "--ttl", "60s")
    eq(json.loads(P.ctl("-g", "b", "rules"))["rules"]["users"], {})
    a, b = at(P, P.port), at(P, P.port_b)
    s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    ua, ub = one(a, s), one(b, s)
    ne(ua, ub, "groups share a result")
    eq((one(a, s), one(b, s)), (ua, ub), "from the cache")
    # Other proxies share results within the group.
    time.sleep(0.5)
    a2, b2 = at(Q, Q.port), at(Q, Q.port_b)
    eq((one(a2, s), one(b2, s)), (ua, ub), "through the shared cache")
    P.ctl("-g", "a", "flush", "--all")
    ne(one(a, s), ua, "flushed"); eq(one(b, s), ub, "not flushed")

    # Connections: the quota of b does not touch a, and counts those of the other proxy after a few seconds.
    more = [at(P, P.port_b)]
    t = time.time()
    while use()["b"]["connections_elsewhere"] != 1:
        assert time.time() - t < 10, use()["b"]
        time.sleep(0.2)
    raises(1040, lambda: at(P, P.port_b))
    at(P, P.port).close()
    [c.close() for c in more]
    # KILL finds the session by the number the client knows, in its own group.
    c = at(P, P.port)
    q(a, f"kill {c.thread_id()}")
    try:
        one(c, "select 1"); raise AssertionError("not killed")
    except pymysql.err.MySQLError:
        pass

    # Memory and storage: a fills its part, b keeps what it has.
    for i in range(80):
        q(a, f"/* sqlcache: ttl=60s */ select b, {i} from sg_big where id={i % 5 + 1}")
    g = use()
    assert 5e6 < g["a"]["local_bytes"] <= 8 << 20 and g["a"]["evicted"] > 30, g["a"]
    assert g["b"]["local_entries"] == 1 and g["b"]["evicted"] == 0, g["b"]
    eq(one(b, s), ub, "still cached")
    eq((g["a"]["local_quota_bytes"], g["b"]["local_quota_bytes"], g["b"]["local_max_bytes"]), (8 << 20, None, 32 << 20))
    eq((g["b"]["connections_refused"], g["b"]["connections"], g["b"]["connections_quota"]), (1, 1, 3))
    b2.close()
    # The last response is counted just after the client has it.
    until(lambda: use()["a"]["sent_bytes"] > 80 * 250000 and use()["a"]["database_ms"] > 0, "bytes and database time counted", 5)
    full = lambda n: json.loads(P.ctl("-g", n, "status"))["shared_cache"]["quota_used_up"]
    t = time.time()
    while not full("a"):
        assert time.time() - t < 20, "the quota of the shared cache has no effect"
        time.sleep(0.3)
    eq(full("b"), False)
    # 20 MB of new results against a limit of 2 MB.
    n = use()["a"]["shared_bytes"]
    assert 1_700_000 < n < 2_600_000, f"{n} bytes in the shared cache"
    for text in ("server group", "8.0 MB", "of 3"):
        assert text in P.ctl("groups"), P.ctl("groups")
    P.ctl("-g", "a", "flush", "--all")

    # Prometheus wants all lines of a metric together.
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode().splitlines()
    names = [x.split()[2] for x in m if x.startswith("# TYPE")]
    eq(len(names), len(set(names)), "repeated metrics")
    cur = ""
    for x in m:
        if x.startswith("# TYPE"):
            cur = x.split()[2]
        elif not x.startswith("#"):
            assert x.startswith(cur), f"{x} under {cur}"
    for x in ('funcache_local_cache_max_bytes{db_cluster="a",cache="a"} 8388608', 'funcache_local_cache_max_bytes{db_cluster="b",cache="common"} 33554432',
              'funcache_connections_max{db_cluster="b"} 3', 'funcache_shared_cache_quota_bytes{db_cluster="a"} 2097152',
              f'funcache_server_primary{{db_cluster="b",server="{HOST}:{PORT}"}} 1'):
        assert x in m, x

    # The sizes of a group while it is in use, on both proxies.
    big = lambda c, i: q(c, f"/* sqlcache: ttl=60s */ select b, {i} from sg_big where id={i % 5 + 1}")
    useq = lambda: {g["server_group"]: g for g in json.loads(Q.ctl("groups", "--json"))}
    code, err = P.ctl("-g", "b", "set", "quota", "--local-size", "38MB", ok=False)
    assert code and "has room for 31 MB" in err, err
    P.ctl("-g", "b", "set", "quota", "--local-size", "20MB", "--shared-size", "1MB")
    until(lambda: useq()["b"]["local_quota_bytes"] == 20 << 20, "limit known to the other proxy", 5)
    eq((useq()["b"]["local_max_bytes"], useq()["a"]["local_max_bytes"]), (20 << 20, 8 << 20))
    b = at(P, P.port_b)
    [big(b, i) for i in range(100)]
    x = use()["b"]
    assert 15 << 20 < x["local_bytes"] <= 20 << 20 and x["shared_bytes"] < 1_600_000, x
    P.ctl("-g", "b", "set", "quota", "--local-size", "2MB")
    until(lambda: use()["b"]["local_bytes"] <= 2 << 20, "less memory", 5)
    big(b, 1000); hits = use()["b"]["from_cache"]; big(b, 1000)
    eq(use()["b"]["from_cache"], hits + 1, "caches in the smaller part")
    P.ctl("-g", "b", "unset", "quota")
    until(lambda: use()["b"]["local_max_bytes"] == 32 << 20, "back in the common part", 5)
    big(b, 1000); hits = use()["b"]["from_cache"]; big(b, 1000)
    eq((use()["b"]["from_cache"], use()["b"]["shared_quota_bytes"]), (hits + 1, None))


@test("users1", "users2")
def users_as_tenants(P, Q):
    for u in ("ten_a", "ten_b", "ten_big"):
        user(u)
    v = table("ten")
    r = direct(db=DB)
    q(r, "create table ten_big (id int primary key, b mediumblob)")
    for i in range(1, 11):
        q(r, f"insert into ten_big values ({i}, concat({','.join(['random_bytes(1000)'] * 100)}))")
    at = lambda u, p=P: p.connect(u, u + "-pw")
    use = lambda p=P: {x["user"]: x for x in json.loads(p.ctl("users", "--json"))}

    def until(f, what):
        t = time.time()
        while not f():
            assert time.time() - t < 20, f"{what}: {use()}"
            time.sleep(0.3)

    # Connections: 2 for everyone, 3 for ten_big.
    a, a2 = at("ten_a"), at("ten_a")
    raises(1203, lambda: at("ten_a"))
    raises(1045, lambda: P.connect("ten_a", "wrong"))
    b = at("ten_b")
    big = [at("ten_big") for _ in range(3)]
    raises(1203, lambda: at("ten_big"))
    [c.close() for c in big]
    a2.close()
    until(lambda: use()["ten_a"]["connections"] == 1 and use()["ten_big"]["connections"] == 0, "connections closed")
    # Changing the user takes the place of the new one.
    c = P.connector("ten_b", "ten_b-pw")
    c.cmd_change_user("ten_a", "ten_a-pw", DB)
    eq((use()["ten_a"]["connections"], use()["ten_b"]["connections"]), (2, 1))
    raises(1203, lambda: at("ten_a"))
    d = at("ten_b")
    c2 = P.connector("ten_big", "ten_big-pw")
    raises(1203, lambda: c2.cmd_change_user("ten_a", "ten_a-pw", DB))
    [x.close() for x in (c, d)]

    # Memory: a may have 1 MB and pushes out only its own results, the least used ones first.
    s = f"/* sqlcache: ttl=100s */ select u from {v} where id="
    start = use()
    ub, ua = one(b, s + "1"), one(a, s + "2")
    for i in range(40):
        q(a, f"/* sqlcache: ttl=100s */ select b, {i} from ten_big where id={i % 10 + 1}")
        eq(one(a, s + "2"), ua, "a result in constant use stays")
    x = use()
    assert 700_000 < x["ten_a"]["local_bytes"] <= 1 << 20 and x["ten_a"]["evicted"] >= 25, x["ten_a"]
    more = lambda u, k: x[u][k] - start[u][k]
    eq((x["ten_b"]["local_entries"], x["ten_b"]["evicted"], more("ten_b", "queries")), (1, 0, 1))
    eq((more("ten_a", "queries"), more("ten_a", "from_cache")), (81, 40))
    assert x["ten_a"]["sent_bytes"] > 4_000_000 and x["ten_a"]["database_ms"] > 0
    eq(one(b, s + "1"), ub, "still cached")

    # Shared cache: the sum is exact and known to all proxies. The limit of 1 MB holds although 4 MB came at once.
    n = one(at("ten_a", Q), "select 1")
    until(lambda: 900_000 < use(Q)["ten_a"]["shared_bytes"] == use()["ten_a"]["shared_bytes"], "same size on both proxies")
    before = use()["ten_a"]
    assert before["shared_bytes"] <= 1_250_000 and before["shared_not_stored"] >= 25, before
    for i in range(5):
        q(a, f"/* sqlcache: ttl=100s */ select b, 100 + {i} from ten_big where id={i + 1}")
    assert use()["ten_a"]["shared_not_stored"] >= before["shared_not_stored"] + 4, use()["ten_a"]
    small = use()["ten_b"]["shared_bytes"]
    assert 0 < small < 1000, small
    # Replacing a result does not count it twice, and what expires is given back.
    for _ in range(4):
        q(b, "/* sqlcache: ttl=4s refresh */ select b from ten_big where id=1"); time.sleep(0.2)
    until(lambda: use()["ten_b"]["shared_bytes"] > 100_000, "stored")
    time.sleep(6)
    x = use()["ten_b"]["shared_bytes"]; assert x < 120_000, x  # one takes 112 KB of memory
    until(lambda: use()["ten_b"]["shared_bytes"] == small, "expired results are given back")
    assert use()["ten_a"]["shared_bytes"] <= 1_250_000, "of a"
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    assert re.search(r'funcache_user_queries_total{db_cluster="default",user="ten_b"} \d+', m), "metrics"
    assert "ten_big" in P.ctl("users") and "of 1.0 MB" in P.ctl("users"), P.ctl("users")


def until(f, what, limit=20):
    t = time.time()
    while not f():
        assert time.time() - t < limit, what
        time.sleep(0.2)


@test("rates1", "rates2")
def limits_while_running(P, Q):
    for u in ("lim_a", "lim_b"):
        user(u)
    v = table("lim")
    at = lambda u, p=P: p.connect(u, u + "-pw")
    use = lambda p=P: {x["user"]: x for x in json.loads(p.ctl("users", "--json"))}
    group = lambda p=P: json.loads(p.ctl("groups", "--json"))[0]
    rules = lambda p=P: [json.loads(p.ctl("rules"))["rules"].get(k) for k in ("quota", "user_quotas")]
    none = rules()
    a, b, aq = at("lim_a"), at("lim_b"), at("lim_a", Q)

    # Everyone is counted, with no limits by default. They change on all proxies, one by one; "default" takes one back.
    x = use()
    assert x["lim_a"]["limit"] is None and x["lim_a"]["connections_quota"] is None and group()["limit"] is None, x
    P.ctl("set", "quota", "--user", "lim_a", "--max-connections", "3", "--local-size", "2MB")
    P.ctl("set", "quota", "--user", "lim_a", "--local-size", "default")
    eq(rules()[1], {"lim_a": {"max_connections": 3}})
    until(lambda: use(Q)["lim_a"]["connections_quota"] == 3, "limit known to the other proxy", 5)
    until(lambda: use()["lim_a"]["connections_elsewhere"] == 1, "connections of the other proxy", 10)
    more = at("lim_a")
    raises(1203, lambda: at("lim_a"))
    more.close()
    P.ctl("set", "quota", "--user", "*", "--max-connections", "7")
    until(lambda: use()["lim_b"]["connections_quota"] == 7, "limit of every user", 5)
    eq(use()["lim_a"]["connections_quota"], 3)
    P.ctl("unset", "quota", "--user", "*")
    code, err = P.ctl("set", "quota", "--user", "lim_a", "--request-units", "2000000000", ok=False)
    assert code and "at most" in err, err
    code, err = P.ctl("set", "quota", "--user", "lim_a", ok=False)
    assert code and "which limit" in err, err

    # A user may use 200 units per second and has 400 saved, the whole group 500 and 500, on both proxies together.
    # Answers from memory count too: 1 unit each.
    P.ctl("set", "quota", "--user", "lim_a", "--request-units", "200", "--burst-seconds", "2", "--max-connections", "0")
    until(lambda: all(use(p)["lim_a"]["limit"] for p in (P, Q)), "limit known", 5)
    cached = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    cs = [(at("lim_a", p), at("lim_b", p)) for p in (P, Q) for _ in range(3)]
    [one(c, cached) for pair in cs for c in pair]
    units = lambda: [sum(use(p)[u]["request_units"] for p in (P, Q)) for u in ("lim_a", "lim_b")]
    hits = lambda: sum(use(p)[u]["from_cache"] for p in (P, Q) for u in ("lim_a", "lim_b"))
    def hot(seconds):
        """Both users ask for a cached result as fast as they can. Returns units per user and the time."""
        u0, h0, t = units(), hits(), time.time()
        def go(i):
            while time.time() < t + seconds:
                one(cs[i // 2][i % 2], cached)
        parallel(12, go)
        took, u1 = time.time() - t, units()
        got = [y - x for x, y in zip(u0, u1)]
        assert abs(sum(got) - (hits() - h0)) <= 0.05 * sum(got) + 8, (got, hits() - h0)
        return got, took
    (ua, ub), took = hot(4)
    want = 400 + 200 * took
    assert 0.8 * want < ua < 1.15 * want + 50, f"used {ua} units in {took:.1f} s, expected about {want:.0f}"
    print(f"      user: {ua} units in {took:.1f} s, allowed {want:.0f}; the other {ub}")
    assert ub > 2 * ua, f"the limit of one user slows down another: {ub}"
    x = use()["lim_a"]
    assert x["waited"] > 3 and x["waited_ms"] > 3000 and x["limit"]["saved_up_units"] < 200, x
    P.ctl("set", "quota", "--request-units", "500", "--burst-seconds", "1")
    until(lambda: all(group(p)["limit"] for p in (P, Q)), "limit of the group known", 5)
    alone = sum(open(p.log).read().count(": limit of ") for p in (P, Q)); (ua, ub), took = hot(4)
    want = 500 + 500 * took
    # While FoundationDB is slower than fdb.timeout, as on a busy machine, each proxy counts by itself: both may use it all.
    alone = sum(open(p.log).read().count(": limit of ") for p in (P, Q)) - alone
    assert 0.8 * want < ua + ub < (2 if alone else 1.15) * want + 50 and 100 < ua < 1.3 * (400 + 200 * took) and ub > ua / 2, (ua, ub, took, alone)
    print(f"      group: {ua} + {ub} units in {took:.1f} s, allowed {want:.0f}, {alone} times without FoundationDB")
    x = use()["lim_b"]
    assert x["limit"] is None and x["waited_ms"] > 1000, f"waiting for the limit of the group is not shown: {x}"
    P.ctl("unset", "quota")
    until(lambda: group()["limit"] is None and group(Q)["limit"] is None, "limit of the group removed", 5)

    # Large results cost more. In a transaction nothing waits, since it may hold locks, but it counts.
    P.ctl("set", "quota", "--user", "lim_a", "--request-units", "20", "--burst-seconds", "1", "--burst-request-units", "20")
    until(lambda: use()["lim_a"]["limit"]["units_per_second"] == 20, "new limit", 5)
    q(a, "set autocommit=0"); one(a, f"select count(*) from {v}")
    before, t = use()["lim_a"]["request_units"], time.time()
    for _ in range(4):
        q(a, "select repeat('x', 500000)")
    assert time.time() - t < 0.5, "waited in a transaction"
    n = use()["lim_a"]["request_units"] - before
    assert 40 <= n <= 60, f"{n} units"
    t = time.time()
    q(a, "commit"); q(a, "set autocommit=1")
    assert time.time() - t < 0.1, "commit waited"
    one(a, cached); assert time.time() - t > 0.7, "the debt of the transaction is forgotten"
    for text in ("limit", "20/s", "saved up"):
        assert text in P.ctl("users"), P.ctl("users")
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    assert re.search(r'funcache_user_limit_wait_seconds_total{db_cluster="default",user="lim_a"} [1-9]', m), "metrics"
    assert re.search(r'funcache_user_request_units_total{db_cluster="default",user="lim_b"} [1-9]', m), "metrics"
    P.ctl("unset", "quota", "--user", "lim_a")
    until(lambda: use()["lim_a"]["limit"] is None, "limit removed", 5)
    t = time.time(); [q(a, cached) for _ in range(100)]
    assert time.time() - t < 0.9, "still limited"

    # Suspended: the sessions end everywhere, others stay, and new ones are refused.
    Q.ctl("suspend", "lim_a")
    def gone(c):
        try:
            one(c, "select 1"); return False
        except pymysql.err.MySQLError:
            return True
    until(lambda: gone(a) and gone(aq), "sessions of a suspended user end", 5)
    eq(one(b, "select 1"), 1)
    raises(3118, lambda: at("lim_a"))
    raises(1045, lambda: P.connect("lim_a", "wrong"))
    assert "suspended" in P.ctl("users")
    P.ctl("resume", "lim_a")
    eq((one(at("lim_a"), "select 1"), rules()), (1, none))
    # The same for the whole group.
    code, err = P.ctl("suspend", ok=False)
    assert code and "--everyone" in err, err
    Q.ctl("suspend", "--everyone")
    until(lambda: gone(b), "sessions of a suspended group end", 5)
    raises(3118, lambda: at("lim_b"))
    P.ctl("resume", "--everyone")
    until(lambda: not group()["suspended"] and not group(Q)["suspended"], "resumed", 5)
    b = at("lim_b"); eq(one(b, "select 1"), 1)

    # Usage by hour: from both proxies, exact, and still there after a restart.
    total = lambda: {x["user"]: x for x in json.loads(P.ctl("usage", "--users", "--since", "2h", "--json"))}
    # The most connections at one time counts even if it lasted only a moment.
    rush = [at("lim_b") for _ in range(20)]
    [c.close() for c in rush]
    assert "default" in Q.ctl("usage")
    x, y = total(), [use(p) for p in (P, Q)]
    for u in ("lim_a", "lim_b"):
        eq(x[u]["queries"], sum(z[u]["queries"] for z in y), u)
    assert x["lim_b"]["max_connections"] >= 20, x["lim_b"]
    assert x["lim_a"]["max_connections"] >= 7 and x["lim_a"]["request_units"] > 1000 and x["lim_a"]["waited_ms"] > 5000, x
    P.p.send_signal(signal.SIGTERM); P.p.wait(10); P.start()
    time.sleep(1)
    for u in ("lim_a", "lim_b"):
        eq(total()[u]["queries"], x[u]["queries"], "after a restart")
    text = P.ctl("usage", "--hours", "--user", "lim_b")
    assert re.search(r"20\d\d-\d\d-\d\d \d\d:00 +lim_b", text) and "lim_a" not in text, text


@test("local")
def shared_port(_):
    """Two groups on one port: the user decides."""
    p = Proxy.__new__(Proxy)
    p.name, p.port, p.admin = "sameport", free_port(), free_port()
    p.log, p.conf = f"{TMP}/sameport.log", f"{TMP}/sameport.toml"
    user("port_b")
    dead = free_port()
    one_group = lambda name, addr, more="": (f'[[group]]\nname = "{name}"\nlisten = "127.0.0.1:{p.port}"\n{more}'
        f'[group.backend]\naddress = "{addr}"\ntls = "disabled"\nconnect_timeout = "1s"\n')
    def conf(*groups):
        with open(p.conf, "w") as f:
            f.write(f'threads = 2\n[admin]\nlisten = "127.0.0.1:{p.admin}"\n' + "".join(groups))
    here = f"{HOST}:{PORT}"
    conf(one_group("rest", here), one_group("b", here, 'users = ["port_b"]\n') + "[group.quota]\nmax_connections = 1\n",
         one_group("away", f"127.0.0.1:{dead}", 'users = ["port_away"]\n'))
    p.start()
    v = table("sp")
    a, b = p.connect(), p.connect("port_b", "port_b-pw")
    s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    ne(one(a, s), one(b, s)); eq(one(b, s), one(b, s))
    use = {g["server_group"]: g for g in json.loads(p.ctl("groups", "--json"))}
    eq([(use[g]["queries"], use[g]["connections"]) for g in ("rest", "b", "away")], [(2, 1), (4, 1), (0, 0)])  # each driver sends SET AUTOCOMMIT
    raises(1040, lambda: p.connect("port_b", "port_b-pw"))
    raises(1105, lambda: p.connect("port_away", "x"))
    raises(1045, lambda: p.connect("nobody", "x"))
    # With TLS too, and with a driver in Python and in C.
    b.close(); time.sleep(0.1)
    b = p.connector("port_b", "port_b-pw", ssl_disabled=False)
    k = b.cursor(); k.execute("select 1"); eq(k.fetchall(), [(1,)])
    # Another user of the same group is fine, one of another group needs another connection.
    c = p.connector()
    raises(1045, lambda: c.cmd_change_user("port_b", "port_b-pw", DB))
    use = {g["server_group"]: g for g in json.loads(p.ctl("groups", "--json"))}
    eq(use["b"]["connections"], 1)
    p.p.terminate(); p.p.wait(10)

    # Without a group for everyone else, others stay outside.
    conf(one_group("b", here, 'users = ["port_b"]\n'))
    p.start()
    eq(one(p.connect("port_b", "port_b-pw"), "select 1"), 1)
    raises(1045, lambda: p.connect())
    p.p.terminate(); p.p.wait(10)


def http(P, method, path, body=None, token=None, headers={}):
    """Status and answer of the admin interface."""
    h = {"Content-Type": "application/json", **headers, **({"Authorization": f"Bearer {token}"} if token else {})}
    r = urllib.request.Request(f"http://127.0.0.1:{P.admin}{path}", json.dumps(body).encode() if body is not None else None, h, method=method)
    try:
        with urllib.request.urlopen(r, timeout=15) as f:
            s, b = f.status, f.read()
    except urllib.error.HTTPError as e:
        s, b = e.code, e.read()
    try:
        return s, json.loads(b)
    except ValueError:
        return s, b.decode()


def tool(P, tool_, token=None, fail=False, **args):
    s, v = http(P, "POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool_, "arguments": args}}, token)
    eq((s, v["result"]["isError"]), (200, fail), str(v))
    return v["result"]["content"][0]["text"]


@test("local")
def assistant_finds_and_caches_a_query(P):
    """What an AI assistant does over MCP, from the question to the rule and back."""
    v = table("mcp1")
    c = P.connect()
    sql = f"select u from {v} where id = 1"
    ne(one(c, sql), one(c, sql))
    row = json.loads(tool(P, "list_queries", search=v, limit=5).splitlines()[0])
    eq((row["not_cached"], row["calls"]), ("no_rule", 2))
    e = json.loads(tool(P, "explain_query", sql=f"select u from {v} where id = 77", user="app", database=DB))
    eq((e["cached"], e["reason"], e["id"], e["seen"]["calls"]), (False, "no_rule", row["id"], 2))
    done = tool(P, "set_query_rule", id=row["id"], ttl="20s")
    assert "Before: null" in done and '"ttl":"20s"' in done, done
    eq(one(c, sql), one(c, sql))
    done = tool(P, "set_query_rule", id=row["id"], prefetch=False)
    assert '"ttl":"20s"' in done.split("Now:")[1], "the time should have stayed: " + done
    e = json.loads(tool(P, "explain_query", sql=sql, user="app", database=DB))
    eq((e["cached"], e["ttl_ms"], e["refreshed_before_expiry"]), (True, 20000, False))
    x = one(c, sql)
    tool(P, "flush", query=row["id"])
    ne(one(c, sql), x)
    tool(P, "remove_rule", kind="query", name=row["id"])
    assert "there is no query rule" in tool(P, "remove_rule", fail=True, kind="query", name=row["id"])
    ne(one(c, sql), one(c, sql))
    # Never cached, whatever the rules; and nothing is run or remembered by asking.
    for bad, why, note in ((f"update {v} set a = 1", ["not_select"], "which database"), (f"select now() from {DB}.{v}", ["no_rule", "nondeterministic"], "NOW()"),
                           (f"select a from {DB}.{v} for update", ["locking_read"], None)):
        e = json.loads(tool(P, "explain_query", sql=bad))
        # Other tests set rules for tables meanwhile, and then the function is the reason.
        assert e["reason"] in why, e
        # The same for users.
        notes = [n for n in e.get("notes", []) if "rules for users" not in n]
        assert note in str(notes) if note else not notes, e
    eq(tool(P, "list_queries", search="now ( ) from " + v), "No query patterns.")
    eq(json.loads(P.ctl("explain", sql, "--user", "app", "--database", DB))["reason"], "no_rule")
    for name, args in (("overview", {}), ("report", {}), ("usage", {}), ("usage", {"by": "user"}), ("list_rules", {}), ("list_queries", {"sort": "saved"})):
        assert len(tool(P, name, **args)) > 20, name
    log = open(P.log).read()
    assert "called set_query_rule" in log and "called list_queries" not in log, "changes should be in the log"


@test("local")
def assistant_limits_and_suspends(P):
    user("mcp_u")
    done = tool(P, "set_limits", user="mcp_u", max_connections=1)
    assert '"max_connections":1' in done.split("Now:")[1], done
    c = P.connect("mcp_u", "mcp_u-pw")
    raises(1203, lambda: P.connect("mcp_u", "mcp_u-pw"))
    tool(P, "suspend", user="mcp_u", suspended=True)
    try:
        one(c, "select 1")
        raise AssertionError("the session should have ended")
    except pymysql.err.MySQLError:
        pass
    done = tool(P, "suspend", user="mcp_u", suspended=False)
    assert '"max_connections":1' in done.split("Now:")[1], "the limit should have stayed: " + done
    P.connect("mcp_u", "mcp_u-pw").close()
    tool(P, "set_limits", user="mcp_u", max_connections=None)
    assert "mcp_u" not in tool(P, "list_rules")


@test("local")
def assistant_on_standard_input(P):
    meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}
    ask = [{"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}},
           {"method": "notifications/initialized"},
           {"id": 2, "method": "tools/list"},
           {"id": 3, "method": "tools/call", "params": {"name": "overview", "arguments": {}}},
           {"id": 4, "method": "tools/call", "params": {"name": "flush", "arguments": {"all": True}}},
           {"id": 5, "method": "server/discover", "params": {"_meta": meta}},
           {"id": 6, "method": "resources/read", "params": {"uri": "funcache://docs/configuration"}}]
    r = subprocess.run([BIN, "--admin", f"127.0.0.1:{P.admin}", "mcp", "--read-only"], capture_output=True, text=True, timeout=30,
                       input="".join(json.dumps({"jsonrpc": "2.0", **m}) + "\n" for m in ask))
    out = {m["id"]: m["result"] for m in map(json.loads, r.stdout.splitlines())}
    eq((r.returncode, sorted(out)), (0, [1, 2, 3, 4, 5, 6]), r.stderr)
    assert not [t["name"] for t in out[2]["tools"] if not t["annotations"]["readOnlyHint"]], "only reading was allowed"
    assert "local cache" in out[3]["content"][0]["text"] and not out[3]["isError"]
    eq(out[4]["isError"], True)
    eq(out[5]["supportedVersions"], ["2026-07-28"])
    assert "[backend]" in out[6]["contents"][0]["text"]


@test("tokens")
def token_that_only_reads(P):
    lst = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    eq([http(P, "GET", "/v1/status", token=t)[0] for t in (None, "wrong", "reader", "admin")], [401, 401, 200, 200])
    eq([http(P, "POST", "/mcp", lst, token=t)[0] for t in (None, "wrong", "reader", "admin")], [401, 401, 200, 200])
    n = [len(http(P, "POST", "/mcp", lst, token=t)[1]["result"]["tools"]) for t in ("reader", "admin")]
    assert 0 < n[0] < n[1], n
    for method, path, body in (("POST", "/v1/flush", {"all": True}), ("PATCH", "/v1/rules/tables/a.b", {"ttl": "1s"}),
                               ("PUT", "/v1/rules/users/a", {"ttl": "1s"}), ("DELETE", "/v1/rules/users/a", None)):
        eq(http(P, method, path, body, "reader")[0], 403, path)
    eq(http(P, "POST", "/v1/explain", {"sql": "select 1"}, "reader")[0], 200)
    assert "only read" in tool(P, "flush", token="reader", fail=True, all=True)
    tool(P, "flush", token="admin", all=True)


@test("tokens")
def many_connections_settings(P):
    """Addresses for connections to the server, and the number of open files."""
    cs = [P.connect() for _ in range(6)]
    mine = set()
    for f in os.listdir(f"/proc/{P.p.pid}/fd"):
        try:
            mine.add(os.stat(f"/proc/{P.p.pid}/fd/{f}").st_ino)
        except FileNotFoundError:
            pass  # closed in the meantime
    used = {}
    for l in open("/proc/net/tcp").readlines()[1:]:
        f = l.split()
        if int(f[9]) in mine and int(f[2].split(":")[1], 16) == PORT:
            ip = socket.inet_ntoa(bytes.fromhex(f[1].split(":")[0])[::-1])
            used[ip] = used.get(ip, 0) + 1
    # The proxy itself has a connection for watching the server.
    eq(sorted(used), ["127.0.0.2", "127.0.0.3"])
    assert min(used.values()) >= 3, used
    for c in cs:
        c.close()
    soft, hard = re.search(r"Max open files +(\d+) +(\d+)", open(f"/proc/{P.p.pid}/limits").read()).groups()
    eq(soft, hard, "open files")


# ---------------------------------------------------------------- changes in the database

def keeps(c, s, what, tries=8, gap=0.4):
    """The answer comes from the cache. Other tests change tables of their own, and sometimes that counts for all."""
    for _ in range(tries):
        a = one(c, s); time.sleep(gap)
        if one(c, s) == a:
            return a
    raise AssertionError(f"{what}: not cached")


def renewed(c, s, a, what):
    until(lambda: one(c, s) != a, f"{what}: still the old result", 4)


def working(P, limit=15):
    until(lambda: json.loads(P.ctl("changes", "--json"))[0]["working"], "changes are not followed: " + P.ctl("changes"), limit)


def cached_view(tables, name):
    r = direct(db=DB)
    q(r, f"create view {name} as select (select uuid()) u, {', '.join(f'(select count(*) from {t}) as n{i}' for i, t in enumerate(tables))}")
    r.close()
    return f"/* sqlcache: ttl=5m, prefetch=off */ select u from {name}"


def follow_changes(P, n):
    working(P)
    r, c = direct(db=DB), P.connect()
    for t in ("a", "b", "other"):
        q(r, f"create table {n}{t} (id int primary key, x int) engine=innodb")
        q(r, f"insert into {n}{t} values (1,1),(2,2),(3,3)")
    q(r, f"create table {n}child (id int primary key, p int, foreign key (p) references {n}a (id) on delete cascade)")
    q(r, f"insert into {n}child values (1,1),(2,3)")
    q(r, f"create table {n}log (id int auto_increment primary key, x int)")
    q(r, f"create trigger {n}trg after insert on {n}b for each row insert into {n}log (x) values (new.x)")
    a, b, child, log = (cached_view([n + t], f"{n}v_{t}") for t in ("a", "b", "child", "log"))
    both = cached_view([n + "a", n + "b"], f"{n}v_both")
    q(r, f"create view {n}outer as select * from {n}v_a")
    outer = f"/* sqlcache: ttl=5m, prefetch=off */ select u from {n}outer"
    direct_ = f"/* sqlcache: ttl=5m, prefetch=off */ select (select u from {n}v_other) from {n}a limit 1"
    cached_view([n + "other"], f"{n}v_other")
    time.sleep(1)

    def go(what, change, *queries, stays=()):
        old = [keeps(c, s, what) for s in queries]
        kept = [keeps(c, s, what) for s in stays]
        change()
        for s, o in zip(queries, old):
            renewed(c, s, o, what)
        time.sleep(0.3)
        for s, k in zip(stays, kept):
            if one(c, s) != k:
                keeps(c, s, what + ", other tables")

    go("insert", lambda: q(r, f"insert into {n}a values (10,1)"), a, both, outer, direct_, stays=(log,))
    go("update", lambda: q(r, f"update {n}a set x=x+1 where id=2"), a, both)
    go("trigger", lambda: q(r, f"insert into {n}b values (11,1)"), b, log, both, stays=(a,))
    go("foreign key", lambda: q(r, f"delete from {n}a where id=1"), a, child, stays=(b,))
    go("truncate", lambda: q(r, f"truncate table {n}log"), log)
    go("alter", lambda: q(r, f"alter table {n}other add y int"), direct_)

    def swap():
        q(r, f"create table {n}new like {n}b"); q(r, f"rename table {n}b to {n}old, {n}new to {n}b")
    go("rename", swap, b)

    def batch():
        q(r, "begin"); q(r, f"update {n}a set x=0"); q(r, f"insert into {n}log (x) values (5)"); q(r, "commit")
    go("transaction", batch, a, log)

    def xa():
        for s in ("start", "end", "prepare", "commit"):
            q(r, f"xa {s} '{n}'")
            if s == "start":
                q(r, f"update {n}a set x=7")
    go("two-phase commit", xa, a)
    q(r, f"set {'' if MARIADB else 'session '}binlog_format=statement")
    go("statement in the log", lambda: q(r, f"update {n}a set x=8"), a)
    q(r, "set binlog_format=row")
    if not MARIADB:
        q(r, "set session binlog_transaction_compression=on")
        go("compressed", lambda: q(r, f"update {n}a set x=x+1"), a)

    # Not committed, or without any change: nothing happens.
    k = keeps(c, a, "rollback")
    q(r, "begin"); q(r, f"update {n}a set x=99"); q(r, "rollback"); q(r, f"update {n}a set x=x where id=2")
    time.sleep(0.5)
    if one(c, a) != k:
        keeps(c, a, "rollback")
    # Prepared statements.
    pc = P.connector(); p = pc.cursor(prepared=True)
    def run():
        p.execute(a, ()); return p.fetchall()[0][0]
    until(lambda: run() == run(), "prepared statement not cached", 3)
    old = run()
    q(r, f"update {n}a set x=x+1")
    until(lambda: run() != old, "prepared statement: still the old result", 4)
    return f"{P.totals()['changed']} results given up"


def rows_by_key(P, prefix, all=True):
    """A change of one row ends only results about this row, whatever the key looks like; others know nothing of it."""
    working(P); r, c = direct(db=DB), P.connect(); n = iter(range(1000)); counts = [0, 0]
    def ask(t, cond): return f"/* sqlcache: ttl=5m, prefetch=off */ select count(*), max(v), uuid() from {t} where {cond}"
    def last(s, f=q): return f(c, s)[0][-1]
    def go(t, what, change, ends, stays, f=q, again=5):
        """Changes of definitions by others make everything end, and the keys are looked up again after that: try again."""
        for i in range(again):
            for s in ends + stays: until(lambda: last(s, f) == last(s, f), f"{what}: not cached: {s}", 5)
            time.sleep(0.05); old = {s: last(s, f) for s in ends + stays}; change(next(n))
            for s in ends: until(lambda: last(s, f) != old[s], f"{what}: still the old result: {s}", 4)
            time.sleep(0.1); lost = [s for s in stays if last(s, f) != old[s]]; counts[0] += len(stays) - len(lost); counts[1] += 1
            if not lost: return
            time.sleep(0.2)
        raise AssertionError(f"{t}, {what}: ended too: {lost}")
    def up(t, key): return lambda i: q(r, f"update {t} set v={i} where {key}")
    # (Name, columns and key, what is before the value in INSERT; two keys as conditions; the first one in other forms)
    wide = ("j json, d decimal(20,7), e enum('x','y'), s set('a','b'), b bit(11), dt datetime(5), ts timestamp(3) null, ti time(1), da date, ye year, fl float, du double, tx text, bl mediumblob, "
            "vs varchar(20), vl varchar(900), ch char(90) character set utf8mb4, bi binary(7), g geometry, nu int, ")
    vals = ("'{\"a\": [1, 2]}', -1234567.1234567, 'y', 'a,b', b'10101010101', '2026-01-02 03:04:05.678', '2026-01-02 03:04:05.678', '-11:12:13.4', '2026-01-02', 2026, 1.5, 2.5, 'text', "
            "repeat('b', 300), 'v', repeat('l', 400), 'char', 'bin', st_geomfromtext('point(1 2)'), null, ")
    for name, cols, pre, a, b, forms in (
        ("int", "id int primary key", "", "5", "-6", ["id='5'", "(id = 5) and v >= 0", "id in (5, 99)", "5=id and (v=-1 or v>=0)"]),
        ("big", "id bigint unsigned primary key", "", "18446744073709551615", "9223372036854775808", []),
        ("text", "id varchar(50) primary key", "", "'Abc'", "'other'", ["id='aBC'", "id='abc  '"]),
        ("char", "id char(30) character set latin1 primary key", "", "'Abc'", "'other'", []),
        ("bin", "id binary(16) primary key", "", "0x0A0000000000000000000000000000FF", "x'0A00000000000000000000000000FF00'", []),
        ("two", "x int, id mediumint, primary key (id, x)", "3, ", "5", "-7", ["id=5 and x=3", "x in (3,4) and id in (5)"]),
        ("wide", wide + "id smallint primary key", vals, "5", "-7", []),
    )[:None if all else 1]:
        t = f"{prefix}{name}"; q(r, f"create table {t} ({cols}, v int)"); q(r, f"insert into {t} values ({pre}{a}, 0), ({pre}{b}, 0)")
        time.sleep(0.5); up(t, f"id={a}")(1000); time.sleep(0.5)
        both, whole = [ask(t, x) for x in [f"id={a}"] + forms], ask(t, "v>=0")
        go(t, "update", up(t, f"id={a}"), both + [whole], [ask(t, f"id={b}")]); go(t, "update", up(t, f"id={b}"), [ask(t, f"id={b}"), whole], both)
        go(t, "delete", lambda i: q(r, f"delete from {t} where id={b}"), [ask(t, f"id={b}")], both, again=1)
        go(t, "insert", lambda i: q(r, f"insert into {t} values ({pre}{b}, 0)"), [ask(t, f"id={b}")], both, again=1)
    if not all: return f"{counts[0]} results kept in {counts[1]} changes"
    t = prefix + "int"; f, g, h = (ask(t, f"id={i}") for i in (5, 77, -6))
    def move(i): q(r, f"update {t} set id = {'77 where id = 5' if i % 2 == at % 2 else '5 where id = 77'}")
    at = next(n) + 1; go(t, "another key", move, [f, g], [h]); q(r, f"update {t} set id=5 where id=77")
    go(t, "two rows in a transaction", lambda i: (q(r, "begin"), q(r, f"update {t} set v={i} where id=5"), q(r, f"insert into {t} values ({i + 100}, 1)"), q(r, "commit")), [f], [h, g])
    q(r, "set binlog_row_image=minimal"); go(t, "minimal", up(t, "id=5"), [f], [h]); at = next(n) + 1; go(t, "another key, minimal", move, [f, g], [h]); q(r, "set binlog_row_image=full"); q(r, f"update {t} set id=5 where id=77")
    if not MARIADB: q(r, "set session binlog_transaction_compression=on"); go(t, "compressed", up(t, "id=5"), [f], [h]); q(r, "set session binlog_transaction_compression=off")
    # Many rows: all may have changed.
    q(r, f"insert into {t} select 1000 + a.x * 100 + b.x * 10 + c.x, 0 from " + ", ".join(f"(select 0 x {' '.join(f'union all select {i}' for i in range(1, 10))}) {k}" for k in "abc"))
    go(t, "many", lambda i: q(r, f"update {t} set v={i} where id >= 1000"), [h, ask(t, "id=1500")], [])
    # Foreign keys: the log does not have the rows of the other table.
    ch = prefix + "child"; q(r, f"create table {ch} (id int primary key, p int, v int, foreign key (p) references {t} (id) on delete cascade)"); q(r, f"insert into {ch} values (1, 77, 0), (2, 5, 0)"  if q(r, f"select 1 from {t} where id=77") else f"insert into {ch} values (1, -6, 0), (2, 5, 0)")
    time.sleep(0.5); up(ch, "id=2")(1); time.sleep(0.5); go(ch, "child", up(ch, "id=2"), [ask(ch, "id=2")], [ask(ch, "id=1")])
    go(ch, "cascade", lambda i: q(r, f"delete from {t} where id in (77, -6)"), [ask(ch, "id=1")], [], again=1)
    # Another key: what was known before does not count any more.
    k = prefix + "other"; q(r, f"create table {k} (id int primary key, b int not null, v int)"); q(r, f"insert into {k} values (1, 11, 0), (2, 12, 0)"); time.sleep(0.5); up(k, "id=1")(1); time.sleep(0.5)
    go(k, "before", up(k, "id=1"), [ask(k, "id=1"), ask(k, "b=11"), ask(k, "b=12")], [ask(k, "id=2")]); q(r, f"alter table {k} drop primary key, add primary key (b)")
    up(k, "b=11")(2); time.sleep(0.5); go(k, "after", up(k, "b=11"), [ask(k, "id=1"), ask(k, "id=2"), ask(k, "b=11")], [ask(k, "b=12")])
    # Prepared statements.
    pc = P.connector(); p = pc.cursor(prepared=True)
    def run(_, s): p.execute(s[0], s[1:]); return p.fetchall()
    for t, a, b in ((prefix + "int", 5, 1500), (prefix + "text", "abc", "other"), (prefix + "bin", bytes.fromhex("0A0000000000000000000000000000FF"), bytes.fromhex("0A00000000000000000000000000FF00"))):
        up(t, "id=" + (str(a) if isinstance(a, int) else f"'{a}'" if isinstance(a, str) else "0x" + a.hex()))(1); s = ask(t, "v >= %s and id = %s"); key = str(a) if isinstance(a, int) else f"'{a}'" if isinstance(a, str) else "0x" + a.hex()
        time.sleep(0.3); go(t, "prepared", up(t, f"id={key}"), [(s, 0, a)], [(s, 0, b)], run)
    return f"{counts[0]} results kept in {counts[1]} changes"


@test("inv")
def rows_by_key_local(P):
    return rows_by_key(P, "kl_")


@test("inv1", "inv2")
def rows_by_key_shared(A, B):
    return rows_by_key(A, "ks_", False) + "; the other: " + rows_by_key(B, "kt_", False)


@test("inv")
def changes_with_local_cache(P):
    return follow_changes(P, "il_")


@test("inv1", "inv2")
def changes_with_shared_cache(A, B):
    note = follow_changes(A, "is_")
    working(B)
    # Both know, whoever reads the log.
    r, a, b = direct(db=DB), A.connect(), B.connect()
    s = "/* sqlcache: ttl=5m, prefetch=off */ select u from is_v_a"
    for _ in range(3):
        old = keeps(a, s, "first proxy")
        until(lambda: one(b, s) == one(a, s), "the second proxy should find the result", 3)
        old = one(a, s)
        q(r, "update is_a set x=x+1")
        renewed(b, s, old, "second proxy"); renewed(a, s, old, "first proxy")
    readers = {json.loads(P.ctl("changes", "--json"))[0]["read_by_proxy"] for P in (A, B)}
    eq(len(readers), 1, "one proxy reads the log")
    return note


@test("inv")
def minimum_ttl(P):
    working(P)
    t = table("mint"); r, c = direct(db=DB), P.connect()
    s = f"/* sqlcache: ttl=5m, min_ttl=2s, prefetch=off */ select u from {t} where id=1"
    a = one(c, s); t0 = time.time()
    n = 0
    while time.time() - t0 < 1.7:
        q(r, "update mint set a=uuid() where id=1"); n += 1
        eq(one(c, s), a, "young enough"); time.sleep(0.1)
    time.sleep(0.5)
    ne(one(c, s), a, "too old now")
    # The session's own writes always count.
    own = "/* sqlcache: ttl=5m, min_ttl=1m, prefetch=off */ select uuid() from mint where id=1"
    a = keeps(c, own, "own write")
    q(c, "update mint set a='mine' where id=1")
    ne(one(c, own), a, "own write")
    # Without changes, the result stays after the minimum.
    time.sleep(2.5); one(c, s); a = keeps(c, s, "after the minimum"); time.sleep(2.3); eq(one(c, s), a)
    # By rules.
    sql = f"select u from {t} where id=2"
    id_ = json.loads(tool(P, "explain_query", sql=sql, user="app", database=DB))["id"]
    P.ctl("set", "query", id_, "--ttl", "5m", "--prefetch", "false")
    e = json.loads(tool(P, "explain_query", sql=sql, user="app", database=DB))
    eq((e["min_ttl_ms"], e["ends_early"]), (0, "when one of its tables changes"))
    done = tool(P, "set_query_rule", id=id_, min_ttl="10m")
    assert '"min_ttl":"600s"' in done and '"ttl":"300s"' in done, done
    a = one(c, sql); q(r, "update mint set a='x'"); time.sleep(0.6); eq(one(c, sql), a, "minimum from the rule")
    P.ctl("set", "query", id_, "--ttl", "5m", "--min-ttl", "default")
    until(lambda: one(c, sql) != a, "the rule has no minimum any more", 3)
    P.ctl("set", "table", f"{DB}.{t}", "--ttl", "5m", "--min-ttl", "0", "--hard")
    a = keeps(c, s, "limit of the table"); q(r, "update mint set a='y'"); renewed(c, s, a, "limit of the table")
    text = P.ctl("changes")
    assert "Changes are followed" in text and f"{DB}.mint" in text, text
    assert "asked again because of changes" in P.ctl("report"), P.ctl("report")
    m = metrics(P)
    assert m['funcache_changes_followed{db_cluster="inv"}'] == 1 and m['funcache_changed_total{db_cluster="inv"}'] > 0


@test("invfast")
def prefetch_at_the_minimum_ttl(P):
    """Data that changes all the time: refreshed when the minimum TTL ends, so that nobody waits."""
    working(P)
    v = table("minp", rows=1, slow=0.2); r = direct(db=DB)
    s = f"/* sqlcache: ttl=5m, min_ttl=1s */ select u from {v}"
    cs = [P.connect() for _ in range(6)]
    for c in cs:
        one(c, s)
    ids, slow, end = set(), [], time.time() + 6
    def go(i):
        while time.time() < end:
            if i == 0:
                q(r, "update minp set a=uuid()"); time.sleep(0.05); continue
            t = time.time(); ids.add(one(cs[i], s))
            if time.time() - t > 0.15:
                slow.append(time.time() - end)
            time.sleep(0.02)
    parallel(5, go)
    assert 5 <= len(ids) <= 10, f"{len(ids)} executions"
    assert len(slow) <= 4, slow


@test("inv")
def prefetch_seen_in_a_capture(P):
    """A recording says why queries were not answered from the cache, and has no values in it."""
    working(P)
    r = direct(db=DB)
    q(r, "create table cap (id int primary key, a varchar(99), n int)"); q(r, "insert into cap values (1, 'x', 0), (2, 'x', 0), (3, 'x', 0)")
    q(r, "create table capw (id int primary key, n int)"); q(r, "insert into capw values (1, 0)")
    c, w = P.connect(), P.connect()
    out = f"{TMP}/capture-{secrets.token_hex(4)}"
    cli = lambda *a: subprocess.Popen([BIN, "--admin", f"127.0.0.1:{P.admin}", "capture", "--for", "6s", *a], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    p = cli("-o", out)
    for _ in range(100):
        if json.loads(urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/v1/trace").read())["trace"]["running"]: break
        time.sleep(0.05)
    h = "/* sqlcache: ttl=%s, prefetch=off */ select n, 'secret-value' from "
    for i in range(8):
        for _ in range(3): q(c, h % "60s" + "cap where id=1")   # ends with changes
        for _ in range(2): q(c, h % "400ms" + "cap where id=2")   # the data of this one changes, too
        q(w, "update capw set n = n + 1"); q(w, h % "60s" + "capw")   # its own write
        q(c, h % "300ms" + "capw where n < 0")
        q(c, "select rand(), n from cap")
        time.sleep(0.25); q(r, "update cap set n = n + 1 where id < 3"); time.sleep(0.25)
    text = p.communicate(timeout=30)[0]
    eq(p.returncode, 0, text)
    raw = gzip.open(out, "rt").read()
    for x in ("secret-value", RP if len(RP) > 6 else "", "binlog-pw"): assert not x or x not in raw, x
    # Not after a quote: a number can have the same digits.
    assert not re.search(rf'[^"]:{P.port}\b', raw), "address"
    assert "select n, ? from cap where id = ?" in raw and ".cap" in raw
    tool = lambda *a: subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools/capture.py"), *a], capture_output=True, text=True, check=True).stdout
    j = json.loads(tool(out, "--json")); m = j["misses"]
    assert m["changed"]["queries"] >= 7 and m["own write or flush"]["queries"] >= 6 and m["first time"]["queries"] >= 3, m
    if os.environ.get("SHOW"): print(tool(out))
    model = j["replay"]["model of the present behaviour"]["hit_pct"]
    assert abs(model - j["hit_pct_of_cacheable"]) < 20, j
    # Without names.
    p = subprocess.run([BIN, "--admin", f"127.0.0.1:{P.admin}", "capture", "--for", "1s", "--no-names", "-o", out + "b"], capture_output=True, text=True)
    eq(p.returncode, 0, p.stderr); raw = gzip.open(out + "b", "rt").read(); tool(out + "b")
    for x in (DB, "capw", "from cap", "rand()"): assert x not in raw, x
    # An existing file stays as it is.
    assert subprocess.run([BIN, "--admin", f"127.0.0.1:{P.admin}", "capture", "-o", out], capture_output=True).returncode != 0


@test("inv")
def prefetch_not_too_early_for_changes(P):
    """Many writers and readers at once: when the writing ends, no old result may be left in the cache."""
    working(P)
    r = direct(db=DB)
    q(r, "create table race (id int primary key, n int)"); q(r, "insert into race select 1,0 union select 2,0 union select 3,0")
    cs, ws = [P.connect() for _ in range(6)], [direct(db=DB) for _ in range(2)]
    s = "/* sqlcache: ttl=5m, prefetch=off */ select n from race where id=%d"
    for round_ in range(15):
        end = time.time() + 0.3
        def go(i):
            while time.time() < end:
                k = random.randint(1, 3)
                if i < 2:
                    q(ws[i], f"update race set n=n+1 where id={k}"); time.sleep(random.random() / 50)
                else:
                    one(cs[i - 2], s % k)
        parallel(8, go)
        time.sleep(0.6)
        for k in (1, 2, 3):
            eq(one(cs[0], s % k), one(r, f"select n from race where id={k}"), f"round {round_}")


@test("invbad")
def changes_not_known(P):
    """Without the privilege, results are used for a short time, and operators can see why."""
    t = table("nk"); c = P.connect(); r = direct()
    s = f"/* sqlcache: ttl=5m, prefetch=off */ select u from {t} where id=1"
    a = one(c, s); eq(one(c, s), a); time.sleep(1.2); ne(one(c, s), a, "older than fallback_ttl")
    until(lambda: "PROBLEM: changes are not known" in P.ctl("changes") and "denied" in P.ctl("changes"), "no reason given: " + P.ctl("changes"), 5)
    assert "PROBLEM: changes in the database are not known" in tool(P, "overview")
    q(r, f"grant replication slave, {'binlog monitor' if MARIADB else 'replication client'} on *.* to nobinlog@'%'")
    until(lambda: "GRANT SELECT" in P.ctl("changes"), "views are hidden: " + P.ctl("changes"), 5)
    q(r, "grant select on *.* to nobinlog@'%'")
    working(P)
    # It may not see what the view reads, so writes of all other tests count until they pause for a moment.
    a = keeps(c, s, "followed now", tries=200, gap=0.1)
    assert "views: the account may not see" in P.ctl("changes")
    q(direct(db=DB), "create table nk_other (id int)")
    renewed(c, s, a, "view of unknown content")


@test("inv3", "inv4")
def proxy_crash_while_reading_changes(A, B):
    working(A); working(B)
    who = json.loads(A.ctl("changes", "--json"))[0]["read_by_proxy"]
    dies, stays = (A, B) if json.loads(A.ctl("status"))["node"] == who else (B, A)
    v = table("crash_inv"); r, c = direct(db=DB), stays.connect()
    s = f"/* sqlcache: ttl=5m, prefetch=off */ select u from {v} where id=1"
    a = keeps(c, s, "before")
    dies.p.send_signal(signal.SIGKILL); dies.p.wait()
    q(r, "update crash_inv set a='nobody saw it' where id=1")
    until(lambda: one(c, s) != a, "the change was missed", 10)
    working(stays)
    ne(json.loads(stays.ctl("changes", "--json"))[0]["read_by_proxy"], who)
    a = keeps(c, s, "after"); q(r, "update crash_inv set a='seen' where id=1"); renewed(c, s, a, "new reader")
    # All proxies gone for a while: the next one continues where they stopped.
    a = keeps(c, s, "last"); time.sleep(1.5)
    stays.p.terminate(); stays.p.wait()
    q(r, "update crash_inv set a='while all were down' where id=1")
    dies.start(); working(dies)
    c = dies.connect()
    ne(one(c, s), a, "a change while no proxy was running")
    assert "from now on" not in open(dies.log).read().split("stopping")[-1].split("node ")[-1], "should continue, not start anew"


@test("fdb1")
def changes_by_server_group(_):
    p = Proxy.__new__(Proxy)
    p.name, p.port, p.port_b, p.admin = "invgroups", free_port(), free_port(), free_port()
    p.log, p.conf = f"{TMP}/invgroups.log", f"{TMP}/invgroups.toml"
    back = f'[group.backend]\naddress = "{HOST}:{PORT}"\ntls = "disabled"\n'
    with open(p.conf, "w") as f:
        f.write(f'threads = 2\n{FD}[admin]\nlisten = "127.0.0.1:{p.admin}"\n'
                f'[[group]]\nname = "follows"\nlisten = "127.0.0.1:{p.port}"\n{back}[group.invalidation]\nenabled = true\nuser = "binlog"\npassword = "binlog-pw"\n'
                f'[[group]]\nname = "does-not"\nlisten = "127.0.0.1:{p.port_b}"\n{back}')
    p.start()
    get = lambda: {g["server_group"]: g for g in json.loads(p.ctl("changes", "--json"))}
    until(lambda: get()["follows"]["working"], "not followed")
    eq(get()["does-not"]["enabled"], False)
    v = table("ig")
    at = lambda port: pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, autocommit=True, ssl_disabled=True, read_timeout=15)
    a, b = at(p.port), at(p.port_b)
    s = f"/* sqlcache: ttl=5m, prefetch=off */ select u from {v} where id=1"
    x, y = keeps(a, s, "follows"), keeps(b, s, "does not")
    q(direct(db=DB), "update ig set a='x'")
    renewed(a, s, x, "follows"); eq(one(b, s), y, "the other group has its own rules")


INV = '[invalidation]\nenabled = true\nuser = "binlog"\npassword = "binlog-pw"\n'
CONFIGS = {
    "local": PLAIN,
    "byw": PLAIN + "[invalidation]\nwrites = true\n", "dear": PLAIN + "[cache]\nlocal_size = \"1MB\"\n",
    **{k: 'cluster = "byw12"\n' + PLAIN + FD + "[invalidation]\nwrites = true\n" for k in ("byw1", "byw2")},
    "tlsback": '[backend]\ntls = "required"\n',
    "pool": PLAIN + "[pool]\nenabled = true\n",
    "limit3": PLAIN + '[cache]\nmax_same_query = 3\nwith_warnings = false\n',
    "nowarn": PLAIN + '[cache]\nwith_warnings = false\n',
    "untilwrite": PLAIN + '[cache]\nin_transaction = "until_write"\n',
    "prefetchuser": PLAIN + '[prefetch]\nuser = "prefetcher"\npassword = "prefetcher-pw"\n',
    "statsonly": PLAIN,
    "tokens": 'max_connections = 100000\n' + PLAIN + '[backend]\nsource = ["127.0.0.2", "127.0.0.3"]\n[admin]\ntoken = "admin"\nread_token = "reader"\n',
    "conns": PLAIN + "[pool]\nenabled = true\n",
    "quiet": PLAIN + "[stats]\ntiming = false\nsample = 0\nhistory = false\nmetrics_queries = 0\n",
    "tiny": PLAIN + FD + '[cache]\nlocal_size = "2MB"\nmax_result = "500KB"\n',
    **{k: PLAIN + FD + '[prefetch]\nenabled = false\n[user_quota]\nmax_connections = 2\nlocal_size = "1MB"\nshared_size = "1MB"\n[user_quotas.ten_big]\nmax_connections = 3\n' for k in ("users1", "users2")},
    **{k: PLAIN + FD for k in ("rates1", "rates2")},
    **{k: 'cluster = "load"\n' + PLAIN + FD + 'exchange_interval = "200ms"\n' for k in ("load1", "load2")},
    "inv": 'cluster = "inv"\n' + PLAIN + INV + '[backend]\ncompression = ["zstd", "zlib"]\n', "invfast": PLAIN + INV,
    "invpre": PLAIN + INV + '[prefetch]\nuser = "prefetcher"\npassword = "prefetcher-pw"\n',
    "invbad": PLAIN + INV.replace("binlog", "nobinlog") + 'fallback_ttl = "1s"\n',
    # It compares the results of both, so only one may run a query.
    **{k: 'cluster = "inv12"\n' + PLAIN + FD + INV for k in ("inv1", "inv2")},
    **{k: 'cluster = "inv34"\n' + PLAIN + FD + INV + '[backend]\ncompression = ["zlib"]\n' for k in ("inv3", "inv4")},
    # Local databases make both tiers fast; a high gain makes clear what is worth it.
    **{k: 'cluster = "auto"\n' + PLAIN + AUTO + "[shared]\nshare_gain = 20.0\n" for k in ("auto1", "auto2")},
    **{k: 'cluster = "one"\n' + PLAIN + FD for k in ("one1", "one2")},
    **{k: 'cluster = "roll"\n' + PLAIN + FD.replace("fctest-", "fcroll-") for k in ("roll1", "roll2")},
    **{k: 'cluster = "many"\n' + PLAIN + FD.replace("fctest-", "fcmany-") + '[shared]\ntimeout = "150ms"\n' for k in ("many1", "many2")},
    "fdbgone": PLAIN + f'[fdb]\ncluster_file = "{NOFDB}"\nprefix = "x"\n', "stall": PLAIN + FD, "fdb1": PLAIN + FD, "fdb2": PLAIN + FD, "victim": PLAIN + FD,
}


class Node:
    """A cache node. The proxies with this prefix find it by themselves."""
    all = []
    def __init__(self, prefix, name, size="64MB", leave="2s", port=None, called=None, file=None, exe=None):
        """`called`: its name for the others, apart from the address."""
        self.exe = exe or BIN; self.name, self.port = name, port or free_port(); self.log = f"{TMP}/{name}.log"; self.conf = f"{TMP}/{name}.toml"; self.health = free_port()
        self.args = ["--node-name", called, "--node-address", f"127.0.0.1:{self.port}"] if called else []
        open(self.conf, "w").write(f'[fdb]\ncluster_file = "{FDB}"\nprefix = "{prefix}-{RUN}"\n' + (f'[health]\nlisten = "127.0.0.1:{self.health}"\nmetrics = true\n' if not exe else "") +
                                   f'[node]\nlisten = "127.0.0.1:{self.port}"\nsize = "{size}"\nleave_time = "{leave}"\n')
        Node.all.append(self); self.start()
    def start(self):
        at = os.path.getsize(self.log) if os.path.exists(self.log) else 0
        self.p = subprocess.Popen([self.exe, "node", "-c", self.conf, *self.args], stderr=open(self.log, "a"), env={**os.environ, "FUNCACHE_LOG": "debug"})
        until(lambda: "MB for results" in open(self.log).read()[at:], f"{self.name} started", 15)


@test("many1", "many2")
def cache_nodes_come_and_go(A, B):
    """Each result is at one node. Lost: only its part is gone. Added or stopped properly: nothing is."""
    v = table("lost", rows=1); s = lambda i: f"/* sqlcache: ttl=10m, prefetch=off */ select u, {i} from {v} where id=1"
    a, b = A.connect(), B.connect(); N = 90; n = [0]
    def fresh(): n[0] += N; [q(a, s(i)) for i in range(n[0] - N, n[0])]; time.sleep(0.4); return range(n[0] - N, n[0])
    def found(X, c, r): t = X.totals()["hit_shared"]; [q(c, s(i)) for i in r]; return X.totals()["hit_shared"] - t
    nodes = lambda X: {m["address"]: m for m in json.loads(X.ctl("status"))["shared_cache"]["nodes"]}
    up = lambda X: sum(m["available"] and not m["leaving"] for m in nodes(X).values())
    both = lambda k, what: until(lambda: up(A) == up(B) == k, what, 15)
    both(0, "no nodes yet"); eq(found(B, b, fresh()), 0, "works without nodes")
    x, y, z = [Node("fcmany", f"many-{k}") for k in "xyz"]; both(3, "found without being told")
    eq(found(B, b, fresh()), N, "all found by the other proxy")
    until(lambda: all(m["entries"] > 10 for m in nodes(A).values()), "each has a part", 10)
    r = fresh(); y.p.send_signal(signal.SIGSTOP)  # As if the machine had no power: connections stay open.
    try:
        both(2, "noticed without a query"); k = found(B, b, r); assert N * 0.45 < k < N * 0.87, f"{k} of {N} are left"
        eq(found(B, b, fresh()), N, "new results are shared by those that are left")
    finally: y.p.send_signal(signal.SIGCONT)
    both(3, "it goes on"); eq(found(B, b, fresh()), N)
    r = fresh(); w = Node("fcmany", "many-w"); both(4, "one more")
    eq(found(B, b, r), N, "nothing is lost when a node is added"); eq(found(B, b, fresh()), N)
    until(lambda: nodes(A)[f"127.0.0.1:{w.port}"]["entries"] > 5, "the new one has a part", 10)  # The proxies ask now and then.
    r = fresh(); x.p.terminate(); both(3, "one leaves"); eq(found(B, b, r), N, "nothing is lost when a node leaves"); x.p.wait(10)
    until(lambda: len(nodes(A)) == len(nodes(B)) == 3, "gone from the list", 5); eq(found(B, b, fresh()), N)
    r = fresh(); z.p.kill(); z.p.wait(); both(2, "killed"); k = found(B, b, r); assert N * 0.4 < k < N * 0.9, k
    z.start(); both(3, "started again at the same address"); eq(found(B, b, fresh()), N)
    page = urllib.request.urlopen(f"http://127.0.0.1:{A.admin}/metrics").read().decode()
    eq([l.rsplit(" ", 1)[1] for l in page.splitlines() if l.startswith("funcache_cache_node_available{")], ["1"] * 3)
    assert re.search(r"^funcache_foundationdb_available\{.*\} 1$", page, re.M) and "\nfuncache_cache_node_moved_results_total" in page
    # Who does not know the secret, or speaks something else, gets nowhere and does no harm.
    for bad in (b"\0" * 100, b"GET / HTTP/1.1\r\n\r\n"):
        c = socket.create_connection(("127.0.0.1", w.port)); c.sendall(bad); c.settimeout(8); c.recv(100); c.close()
    eq(found(B, b, fresh()), N)


@test("roll1", "roll2")
def nodes_replaced_one_after_another(A, B):
    """As Kubernetes does it: each comes back with another address and the same name, and the next one goes when this one is ready."""
    r = direct(db=DB); q(r, "create table roll (id int primary key, a mediumtext)")
    for i in range(4): q(r, "insert into roll values (%s, %s)", (i, base64.b64encode(os.urandom(22500)).decode()))
    s = lambda i: f"/* sqlcache: ttl=10m, prefetch=off */ select a, uuid() u, {i} from roll where id={i % 4}"
    made = lambda k, **kw: Node("fcroll", f"roll-{k}-{free_port()}", size="256MB", leave="20s", called=f"cache-{k}", **kw)
    t = time.time(); nodes = [made(k) for k in range(3)]; until(lambda: all(ready(n.health) for n in nodes), "a new cluster is ready", 10); first = round(time.time() - t, 1)
    state = lambda X: {n["name"]: n for n in json.loads(X.ctl("status"))["shared_cache"]["nodes"]}
    until(lambda: set(state(A)) == set(state(B)) == {"cache-0", "cache-1", "cache-2"}, "by their names", 10)
    N, part = 0, lambda: [n["bytes"] / n["max_bytes"] for n in state(A).values()]
    def fill(r):
        c = A.connect(); [q(c, s(i)) for i in r]
    while sum(part()) / 3 < 0.6:
        with cf.ThreadPoolExecutor(6) as x: list(x.map(fill, [range(N + k, N + 1200, 6) for k in range(6)]))
        N += 1200; time.sleep(1.1)  # The proxies ask now and then.
    full = [round(x, 2) for x in part()]
    stop, other = threading.Event(), [0]
    def load():
        c = A.connect()
        while not stop.is_set(): other[0] += 1; q(c, s(N + other[0] % 50)); time.sleep(0.002)
    l = threading.Thread(target=load); l.start(); took = []
    try:
        for k in range(3):
            t = time.time(); old = nodes[k]; old.p.terminate(); eq(old.p.wait(25), 0); new = nodes[k] = made(k)
            assert not ready(new.health); until(lambda: ready(new.health), "ready again", 30); took.append(round(time.time() - t, 1))
            last = [l for l in open(old.log).read().splitlines() if "results handed over in" in l]; assert len(last) == 1 and "all" in last[0], last
            page = health(new.health, "metrics")[1]; assert "funcache_node_to_hand_over 0\n" in page, page
    finally: stop.set(); l.join()
    until(lambda: {n["address"] for n in state(B).values()} == {f"127.0.0.1:{n.port}" for n in nodes}, "the new addresses", 10)
    c = B.connect(); h = B.totals()["hit_shared"]; [q(c, s(i)) for i in range(N)]; kept = (B.totals()["hit_shared"] - h) / N
    assert kept >= 0.95, f"{kept:.1%} are left"; assert f'cache_node="cache-0"' in urllib.request.urlopen(f"http://127.0.0.1:{B.admin}/metrics").read().decode()
    # Two with one name: the later one counts, and the other one does not come back when it goes.
    twin = made(0); until(lambda: state(B)["cache-0"]["address"] == f"127.0.0.1:{twin.port}", "the later one counts", 5)
    until(lambda: "another process has this name now" in open(nodes[0].log).read(), "the other one knows", 8); time.sleep(6)
    nodes[0].p.terminate(); eq(nodes[0].p.wait(25), 0); eq(state(B)["cache-0"]["address"], f"127.0.0.1:{twin.port}"); assert not state(B)["cache-0"]["leaving"]; nodes[0] = twin
    until(lambda: ready(twin.health), "ready", 30)
    # The end of all: nobody waits for anybody.
    t = time.time(); [n.p.terminate() for n in nodes]; [eq(n.p.wait(25), 0) for n in nodes]; end = time.time() - t; assert end < 5, end
    return f"first {first} s, full {full}, replaced in {took} s, {kept:.1%} of {N} kept, all ended in {end:.1f} s"


@test("auto1", "auto2")
def shared_where_worth_it(A, B):
    v, w = table("worth"), table("worthslow", rows=3, slow=0.2)
    a, b = A.connect(), B.connect()
    fast = lambda i: f"/* sqlcache: ttl=60s, prefetch=off */ select u, {i} from {v} where id=1"
    slow = lambda i: f"/* sqlcache: ttl=60s, prefetch=off */ select u, {i} from {w} where id=1"
    for i in range(30):
        q(a, fast(i)); q(b, fast(1000 + i))
    x, y = A.totals(), B.totals()
    r = q(a, fast(5000)); time.sleep(0.3); q(b, fast(5000)); q(b, fast(5000))
    assert A.totals()["shared_not_worth"] > x["shared_not_worth"] or A.totals()["shared_missing"] > x["shared_missing"]
    assert y["shared_not_worth"] >= 20, y
    e = json.loads(B.ctl("explain", "--user", "app", "--database", DB, fast(1)))["shared_cache"]
    assert e["used"] is False and e["query_ms"] < 20 * e["lookup_ms"], e
    # On a busy machine a lookup may take so long that it is not worth it for a moment, and then A does not store the result.
    stored, skipped = 0, 0
    for i in range(20):
        old = [p.totals() for p in (A, B)]; r = q(a, slow(i)); time.sleep(0.2); got = q(b, slow(i))
        new = [{k: y - x[k] for k, y in p.totals().items() if k.startswith("shared_") and y != x[k]} for p, x in zip((A, B), old)]
        if any("shared_not_worth" in x for x in new): skipped += 1; continue
        eq(got, r, f"worth it: {i} from the other proxy; A and B: {new}"); stored += 1
        if stored == 4: break
    assert stored, f"never worth it: {skipped} times"
    e = json.loads(B.ctl("explain", "--user", "app", "--database", DB, slow(1)))["shared_cache"]
    assert "used" in e, e
    assert "a lookup takes" in B.ctl("report")
    return f"{skipped} times not worth it" if skipped else None


@test("fdbgone")
def start_without_foundationdb(P):
    """Its application works, and nothing is cached, since the rules may forbid it. (The cluster file names a server that is not there.)"""
    v = table("nofdb"); c = P.connect(); s = f"/* sqlcache: ttl=60s */ select u from {v} where id=1"
    ne(one(c, s), one(c, s), "not cached"); eq(P.totals()["not_cached"].get("rules_unknown"), 2)
    assert "rules_unknown" in P.ctl("explain", "--user", "app", "--database", DB, s) or "rules could not be read" in P.ctl("explain", "--user", "app", "--database", DB, s)
    page = lambda: urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    until(lambda: re.search(r"^funcache_foundationdb_available\{.*\} 0$", page(), re.M), "the metrics say so", 10)


@test("one1", "one2")
def one_proxy_runs_the_query(A, B):
    v = table("oneq", rows=1, slow=0.6); s = lambda i: f"/* sqlcache: ttl=60s, prefetch=off */ select u, {i} from {v}"
    ca, cb = [A.connect() for _ in range(5)], [B.connect() for _ in range(5)]
    for i in range(3):
        eq(len(set(str(x) for x in parallel(10, lambda k: q((ca + cb)[k], s(i))))), 1, "at the same moment, one result")
    # A query that ends without a result gives its right back, and so does a client that is gone.
    a, b = ca[0], cb[0]; a._execute_command(3, s(20)); d = direct(); end = time.time() + 5
    while not (r := q(d, "select id from information_schema.processlist where info like %s and info not like %s limit 1", ("%, 20 from%oneq%", "%processlist%"))):
        assert time.time() < end, "the query did not start"; time.sleep(0.01)
    q(d, f"kill query {r[0][0]}")
    time.sleep(0.2); t = time.time(); q(b, s(20)); assert time.time() - t < 1.5, time.time() - t
    c = A.connect(); c._execute_command(3, s(21)); time.sleep(0.2); c._sock.close(); t = time.time(); q(b, s(21)); assert time.time() - t < 2, time.time() - t


MARIADB = "MariaDB" in one(direct(), "select version()")


# ---------------------------------------------------------------- limits of the database

class Load:
    """A user of its own, with helpers."""
    def __init__(self, *ps):
        self.u, self.ps = "db_" + sys._getframe(1).f_code.co_name[:20], ps
        user(self.u)
    def at(self, p=None, **k):
        return (p or self.ps[0]).connect(self.u, self.u + "-pw", **k)
    def now(self, p=None):
        return [x for x in json.loads((p or self.ps[0]).ctl("users", "--json")) if x["user"] == self.u][0]["database"]
    def limit(self, **k):
        self.at().close()
        args = [y for a, b in k.items() for y in ("--" + a.replace("_", "-"), str(b))]
        self.ps[0].ctl("set", "quota", "--user", self.u, *args)
        for p in self.ps:
            self.at(p).close()
            want = {a: {"database_running": "running", "database_queries": "queries_per_second", "database_time": "seconds_per_second"}.get(a) for a in k}
            until(lambda: self.now(p)["limits"] and all(f is None or self.now(p)["limits"][f] == (k[a] or None) for a, f in want.items())
                  and ("database_trial" not in k or self.now(p)["limits"]["trial"] == (k["database_trial"] == "true")), "limit known", 5)
    def running(self, r):
        return one(r, f"select count(*) from information_schema.processlist where user='{self.u}' and command in ('Query','Execute') and info like '%slow%'")


@test("load1", "load2")
def database_queries_at_once(P, Q):
    """Over two proxies. Answers from the cache need no turn; those who wait too long get an error and can go on."""
    L = Load(P, Q); v = table("slowq", rows=1, slow=0.25); r = direct()
    L.limit(database_running=4)
    cached = "/* sqlcache: ttl=60s, prefetch=off */ select 'free'"
    cs = [L.at(p) for p in (P, Q) for _ in range(10)]
    free = L.at(); one(free, cached)
    stop, most, lat = time.time() + 5, [], []
    def go(i):
        n = 0
        while time.time() < stop:
            if i == 20:
                most.append((time.time(), L.running(r))); t = time.time(); one(free, cached); lat.append(time.time() - t); time.sleep(0.02)
            else:
                one(cs[i], f"select u from {v}"); n += 1
        return n
    n = sum(parallel(21, go)[:20])
    late = [x for t, x in most if t > stop - 3.5]
    assert max(late) <= 4 and sum(late) / len(late) > 3.5, late
    assert sorted(lat)[len(lat) * 9 // 10] < 0.05, "answers from the cache waited"
    x = L.now()
    assert x["waited"] > 10 and x["refused"] == 0 and x["limits"]["wait_ms"] == 10000, x
    until(lambda: L.now()["running"] == 0 and L.now()["waiting"] == 0, "nothing is left over", 3)
    # Alone again, a proxy may use the whole limit.
    time.sleep(1)
    t = time.time(); parallel(4, lambda i: one(cs[i], f"select u from {v}")); took = time.time() - t
    assert took < 0.45, took
    # Too long: an error, after which the connection works. The next in line is not held up by a client that has gone.
    L.limit(database_running=1, database_wait="100ms")
    time.sleep(0.5)
    with cf.ThreadPoolExecutor(3) as ex:
        a = ex.submit(one, cs[0], f"select u from {v}"); time.sleep(0.05)
        e = raises(1226, lambda: one(cs[1], f"select u from {v}"))
        assert f"user '{L.u}'" in str(e) and "limit of 1 database queries at the same time" in str(e), e
        a.result()
    one(cs[1], f"select u from {v}")
    L.limit(database_wait="0")
    g = L.at(read_timeout=0.1)
    with cf.ThreadPoolExecutor(3) as ex:
        a = ex.submit(one, cs[0], f"select u, sleep(0.5) from {v}"); time.sleep(0.05)
        raises(2013, lambda: q(g, "insert into slowq values (77, 'gone')"))
        a.result()
    time.sleep(0.4)
    eq(one(r, f"select count(*) from {DB}.slowq where id=77"), 0, "ran for a client that has gone")
    eq(L.now()["running"], 0)
    # Clients that want the same result need one turn together.
    s = f"/* sqlcache: ttl=60s, prefetch=off */ select u from {v}"
    t = time.time(); got = parallel(8, lambda i: one(cs[i], s))
    assert len(set(got)) == 1 and time.time() - t < 0.8, (got, time.time() - t)
    assert "Limits of the database" in P.ctl("users") and "0 of 1" in P.ctl("users"), P.ctl("users")
    m = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode()
    assert re.search(rf'funcache_user_database_limit_waits_total{{db_cluster="load",user="{L.u}"}} [1-9]', m), "metrics"


@test("load1", "load2")
def database_queries_and_time(P, Q):
    L = Load(P, Q); v = table("slowt", rows=1, slow=0.05)
    table("dbw")
    L.limit(database_queries=40, burst_seconds=1)
    cs = [L.at(p) for p in (P, Q) for _ in range(3)]
    def rate(seconds, f):
        end, t = time.time() + seconds, time.time()
        def go(i):
            n = 0
            while time.time() < end:
                f(cs[i], i, n); n += 1
            return n
        return sum(parallel(6, go)), time.time() - t
    # Reads, writes and prepared statements; both proxies together.
    n, took = rate(4, lambda c, i, n: one(c, f"select {n}") if i % 2 else q(c, f"update dbw set a='{n}' where id={i + 1}"))
    want = 40 + 40 * took
    assert 0.8 * want < n < 1.2 * want + 10, f"{n} queries in {took:.1f} s, expected {want:.0f}"
    # 0.5 s of database time per second: at 50 ms each, 10 per second.
    L.limit(database_queries=0, database_time=0.5)
    n, took = rate(4, lambda c, i, n: one(c, f"select u from {v}"))
    want = (0.5 + 0.5 * took) / 0.051
    assert 0.7 * want < n < 1.3 * want + 6, f"{n} queries of 50 ms in {took:.1f} s, expected {want:.0f}"
    # In a transaction nothing waits, but it counts, and the next one waits before it starts.
    c = cs[0]
    q(c, "begin"); t = time.time()
    for _ in range(12):
        one(c, f"select u from {v}")
    assert time.time() - t < 1.0, "waited inside of a transaction"
    t = time.time(); q(c, "commit"); assert time.time() - t < 0.1, "commit waited"
    t = time.time(); q(c, "start transaction"); w = time.time() - t; q(c, "rollback")
    assert w > 0.2, f"the next transaction did not wait: {w}"
    assert L.now()["refused"] == 0


@test("load1")
def database_timeout(P):
    """The server ends queries that run too long; a shorter limit of the client stays, and comes back."""
    L = Load(P); v = table("slowr", rows=2, slow=0.6)
    var, unit, code = ("max_statement_time", 1, 1969) if MARIADB else ("max_execution_time", 1000, 3024)
    c = L.at(); have = lambda c: float(one(c, f"select @@{var}")) / unit
    old = have(c)
    L.limit(database_timeout="300ms")
    eq(have(c), 0.3)
    t = time.time(); raises(code, lambda: one(c, f"select u from {v}")); assert time.time() - t < 0.5
    raises(code, lambda: one(c, f"/* sqlcache: ttl=60s */ select u from {v}"))
    k = P.connect(L.u, L.u + "-pw", cursorclass=pymysql.cursors.Cursor)
    # Many at once share the one error instead of trying one after the other.
    cs = [L.at() for _ in range(6)]
    t = time.time(); parallel(6, lambda i: raises(code, lambda: one(cs[i], f"/* sqlcache: ttl=61s */ select u from {v}")))
    assert time.time() - t < 0.8, time.time() - t
    pc = P.connector(L.u, L.u + "-pw"); p = pc.cursor(prepared=True)
    raises(code, lambda: (p.execute(f"select u from {v} where id > ?", (0,)), p.fetchall()))
    n = L.now(); assert n["timed_out"] >= 4, n
    # Writes: MariaDB ends them, with MySQL they can only be counted.
    w = f"insert into slowr select id + 100, a from {v}"
    if MARIADB:
        raises(code, lambda: q(c, w))
    else:
        q(c, w); eq(L.now()["overran"], n["overran"] + 1)
    # What the client sets itself.
    q(c, f"set {var}={0.1 * unit:g}"); eq(have(c), 0.1); one(c, "select 1"); eq(have(c), 0.1)
    q(c, f"set session {var}={5 * unit}"); one(c, "select 1"); eq(have(c), 0.3)
    # Nothing in between that changes the answer.
    d = L.at(); q(d, "update slowr set a='x' where id=1"); eq(one(d, "select row_count()"), 1)
    # New limits for open sessions, and none again.
    L.limit(database_timeout="2s")
    until(lambda: have(c) == 2, "new limit", 5); eq(have(k), 2)
    P.ctl("set", "quota", "--user", L.u, "--database-timeout", "default")
    until(lambda: L.now()["limits"] is None, "limit removed", 5)
    eq((have(c), have(k), have(d)), (5, old, old))
    L.limit(database_timeout="300ms")
    x = P.connector(L.u, L.u + "-pw"); y = x.cursor()
    y.execute("select 1"); y.fetchall(); x.cmd_reset_connection(); y = x.cursor()
    y.execute(f"select @@{var}"); eq(float(y.fetchall()[0][0]) / unit, 0.3, "after a reset")


@test("load1", "load2")
def rules_for_bad_queries(P, Q):
    """Without a change in the application: refuse a pattern, limit how many of it run, give it more or less time."""
    L = Load(P, Q); v = table("slowb", rows=3, slow=1); table("dbb")
    c, e = L.at(), L.at(Q)
    def pid(P, sql):
        return json.loads(P.ctl("explain", "--user", L.u, "--database", DB, sql))["id"]
    def rule(sql, *a):
        i = pid(P, sql); P.ctl("set", "query", i, *a)
        until(lambda: "-".join(a) and json.loads(Q.ctl("rules"))["rules"]["queries"].get(i) == json.loads(P.ctl("rules"))["rules"]["queries"].get(i), "rule at the other proxy", 5)
        return i
    # Refused: as text, prepared, from the cache, in a transaction, for writes; whatever the values.
    s = f"/* sqlcache: ttl=60s */ select a from dbb where id=%s"
    one(c, s % 1); i = rule(s % 1, "--blocked", "true", "--message", "ask the DBA")
    for k in (c, e):
        x = raises(1148, lambda: one(k, s % 1)); assert "ask the DBA" in str(x) and i in str(x), x
        raises(1148, lambda: one(k, "select a from dbb where id=2")); eq(one(k, "select count(*) from dbb"), 5)
    pc = P.connector(L.u, L.u + "-pw"); p = pc.cursor(prepared=True)
    raises(1148, lambda: (p.execute("select a from dbb where id=?", (1,)), p.fetchall()))
    w = "update dbb set a='w' where id=3"; rule(w, "--blocked", "true")
    q(c, "begin"); q(c, "update dbb set a='y' where id=1 and a<>'y'"); raises(1148, lambda: q(c, w)); q(c, "commit")
    eq(one(direct(db=DB), "select group_concat(a order by id) from dbb where id in (1,3)").split(",")[0], "y"); ne(one(direct(db=DB), "select a from dbb where id=3"), "w")
    x = json.loads(P.ctl("explain", "--user", L.u, "--database", DB, s % 5)); eq((x["cached"], x["reason"]), (False, "blocked"))
    row = [x for x in json.loads(P.ctl("queries", "--json", "--limit", "1000", "--sort", "calls")) if x["id"] == i][0]
    assert row["refused"] >= 3 and row["not_cached"] == "blocked", row
    code, err = P.ctl("set", "query", pid(P, "commit"), "--blocked", "true", ok=False); assert code and "transactions" in err, err
    rule(s % 1, "--blocked", "default", "--message", "default"); eq(one(c, s % 1), "y")
    one(e, s % 1)  # answered again; may be the result from before the update, for its 60 s
    assert i not in json.loads(P.ctl("rules"))["rules"]["queries"], "an empty rule stays"
    # At most one at a time, over both proxies; others of the same user do not wait.
    h = f"select u from {v} where id=%d"; n = rule(h % 1, "--database-running", "1", "--database-wait", "5s")
    cs = [L.at(p) for p in (P, P, P)]
    t = time.time(); parallel(3, lambda k: one(cs[k], h % (k + 1))); assert time.time() - t > 2.9, time.time() - t
    with cf.ThreadPoolExecutor(2) as ex:
        a = ex.submit(one, cs[0], h % 1); time.sleep(0.1)
        t = time.time(); one(cs[1], "select count(*) from dbb"); assert time.time() - t < 0.2, "another query waited"
        P.ctl("set", "query", n, "--database-wait", "100ms"); time.sleep(0.05)
        x = raises(1226, lambda: one(cs[1], h % 2)); assert n in str(x) and "1 at the same time" in str(x), x
        a.result()
        a = ex.submit(one, cs[0], h % 1); time.sleep(0.1)
        q(cs[2], "begin"); raises(1226, lambda: one(cs[2], h % 2)); q(cs[2], "commit")
        a.result()
    row = [x for x in json.loads(P.ctl("queries", "--json", "--limit", "1000", "--sort", "calls")) if x["id"] == n][0]
    eq((row["running"], row["waiting"]), (0, 0)); assert row["refused"] >= 2 and row["waited"] >= 2, row
    P.ctl("unset", "query", n)
    # More time than everybody else, and less. With only one row, MySQL interrupts the sleep without an error.
    g = f"select u from {v} where id > 1"
    var, unit, code = ("max_statement_time", 1, 1969) if MARIADB else ("max_execution_time", 1000, 3024)
    def too_long(f):
        # MySQL says 1045 if the time ends while it looks up who has defined the view, which takes long while other tests change accounts.
        for _ in range(5):
            try: return raises(code, f)
            except AssertionError as e:
                if "got 1045" not in str(e): raise
        raise AssertionError("always 1045")
    L.limit(database_timeout="100ms"); too_long(lambda: one(c, g))
    n = rule(g, "--database-timeout", "10s"); one(c, g); too_long(lambda: one(c, f"select max(u) from {v} where id>1"))
    P.ctl("set", "quota", "--user", L.u, "--database-timeout", "default"); q(c, f"set session {var}={0.1 * unit:g}")
    one(c, g); too_long(lambda: one(c, f"select max(u) from {v} where id>1"))
    eq(float(one(c, f"select @@{var}")) / unit, 0.1, "the value of the client")
    d = L.at(); P.ctl("set", "query", n, "--database-timeout", "100ms"); too_long(lambda: one(d, g)); one(d, f"select max(u) from {v} where id>1")
    r = tool(P, "set_query_rule", id=n, database_timeout=None, blocked=True); raises(1148, lambda: one(d, g)); P.ctl("unset", "query", n); one(d, g)


@test("load1")
def database_trial(P):
    """Nothing waits or fails, but it is counted."""
    L = Load(P); v = table("slowtr", rows=1, slow=0.5)
    L.limit(database_running=1, database_timeout="100ms", database_wait="1ms", database_trial="true")
    cs = [L.at() for _ in range(4)]
    t = time.time(); parallel(4, lambda i: one(cs[i], f"select u from {v}")); assert time.time() - t < 0.65
    x = L.now()
    eq((x["would_wait"], x["overran"], x["waited"], x["refused"], x["timed_out"]), (3, 4, 0, 0, 0))
    assert "would wait" in P.ctl("users") and "trial" in P.ctl("users"), P.ctl("users")
    r = tool(P, "set_limits", user=L.u, database_time=1, database_trial=False, database_running=None, database_timeout=None)
    until(lambda: L.now()["limits"]["seconds_per_second"] == 1 and not L.now()["limits"]["trial"], "set by an assistant", 5)
    code, err = P.ctl("set", "quota", "--user", L.u, "--database-time", "much", ok=False)
    assert code and "not possible" in err, err


@test("invpre", "inv3", "inv4")
def revoked_privileges(P, A, B):
    """Who loses privileges is not answered from the cache any more, also not from refreshes. Others are not affected."""
    r = direct(db=DB); v = table("revo"); names = ("rv_a", "rv_b", "rv_c", "rv_d", "rv_e")
    for x in q(r, "select user from mysql.user where user like 'rv\\_%'"): q(r, f"drop {'role' if x[0][3:] in ('r', 's') else 'user'} {x[0]}")
    for n in names: user(n); q(r, f"revoke all on {DB}.* from {n}@'%'")
    for x in ("rv_r", "rv_s"): q(r, f"create role {x}")
    q(r, f"grant select on {DB}.{v} to rv_r")
    for n in ("rv_a", "rv_b"): q(r, f"grant select on {DB}.{v} to {n}@'%'")
    q(r, "grant rv_r to rv_c@'%'"); q(r, "grant rv_r to rv_s"); q(r, "grant rv_s to rv_d@'%'"); q(r, "grant rv_r to rv_e@'%'")
    for n, x in (("rv_c", "rv_r"), ("rv_d", "rv_s"), ("rv_e", "rv_r")): q(r, f"set default role {x} for {n}@'%'" if MARIADB else f"set default role {x} to {n}@'%'")
    time.sleep(1)
    s = f"/* sqlcache: ttl=2s */ select u from {DB}.{v} where id=1"; long = s.replace("2s", "10m")
    # Keep them popular at the first proxy, whose own account refreshes them.
    seen, end, again, keep = {n: [] for n in names}, [False], set(), []
    def ask(n):
        c = P.connect(n, n + "-pw", None)
        while not end[0]:
            if n in again: again.remove(n); keep.append(c); c = P.connect(n, n + "-pw", None)
            try: x = one(c, s)
            except pymysql.err.MySQLError as e: x = e.args[0]
            seen[n].append((time.time(), x)); time.sleep(0.02)
    T = [threading.Thread(target=ask, args=(n,)) for n in names]; [t.start() for t in T]
    try:
        C = {(X.name, n): X.connect(n, n + "-pw", None) for X in (A, B) for n in names}
        for c in C.values(): one(c, long)
        time.sleep(0.5)  # What another proxy has stored meanwhile may take its place.
        old = {k: one(c, long) for k, c in C.items()}; eq({k: one(c, long) for k, c in C.items()}, old, "cached")
        def lose(sql, who, left, renew=False):
            q(r, sql); t = time.time()
            if renew:
                # MariaDB lets sessions keep the role that they use. They must not provide results for new sessions.
                time.sleep(0.5)
                for n in who:
                    for X in (A, B):
                        one(C[X.name, n], long); eq(one(C[X.name, n], long), one(C[X.name, n], long), "cached for old sessions"); keep.append(C[X.name, n]); C[X.name, n] = X.connect(n, n + "-pw", None)
                    again.add(n)
            for k in ("inv3", "inv4"):
                for n in who:
                    def refused():
                        try: one(C[k, n], long)
                        except pymysql.err.MySQLError: return True
                    until(refused, f"{sql}: {n} still gets the result on {k}", 2)
                    time.sleep(0.05); assert refused(), n
            for k in ("inv3", "inv4"): eq({n: one(C[k, n], long) for n in left}, {n: old[k, n] for n in left}, sql)
            time.sleep(3)
            for n in who:
                late = [x for at, x in seen[n] if at > t + 1.5]; assert len(late) > 5 and all(isinstance(x, int) for x in late), (sql, n, late[:5])
            for n in left: assert all(isinstance(x, str) for _, x in seen[n]), (sql, n)
        lose(f"revoke select on {DB}.{v} from rv_a@'%'", ["rv_a"], ["rv_b", "rv_c", "rv_d", "rv_e"])
        lose(f"revoke rv_r from rv_e@'%'", ["rv_e"], ["rv_b", "rv_c", "rv_d"], renew=MARIADB)
        lose(f"revoke select on {DB}.{v} from rv_r", ["rv_c", "rv_d"], ["rv_b"])
        for i in range(3): q(r, f"create user rv_tmp{i}@'%'"); q(r, f"grant select on {DB}.* to rv_tmp{i}@'%'"); q(r, f"drop user rv_tmp{i}@'%'")
        time.sleep(0.5); eq(one(C["inv4", "rv_b"], long), old["inv4", "rv_b"], "accounts that come and go end nothing")
        lose("drop user rv_b@'%'", ["rv_b"], [])
    finally:
        end[0] = True; [t.join() for t in T]


class Relay:
    """Another address of the server, which can be slow, hang or be away. Remembers the commands that pass."""
    def __init__(self):
        self.mode, self.seen, self.by, self.socks, self.most, self.now = "ok", [], {}, set(), 0, 0
        self.port = free_port(); self.listen()

    def listen(self):
        # Seen once: the port was taken. If that lasts, say by whom.
        for i in range(25):
            try: self.l = socket.create_server(("127.0.0.1", self.port), reuse_port=False, backlog=200); break
            except OSError as e:
                who = subprocess.run(["ss", "-tanp", f"sport = :{self.port}"], capture_output=True, text=True).stdout
                print(f"      port {self.port}, try {i}: {e}\n{who}", flush=True)
                if i == 24: raise
                time.sleep(0.2)
        threading.Thread(target=self.accept, args=(self.l,), daemon=True).start()

    def accept(self, l):
        while True:
            try: c, _ = l.accept()
            except OSError: return
            try: b = socket.create_connection((HOST, PORT))
            except OSError: c.close(); continue
            self.socks |= {c, b}
            for x in (c, b): x.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self.pump, args=(c, b, True), daemon=True).start()
            threading.Thread(target=self.pump, args=(b, c, False), daemon=True).start()

    def pump(self, a, b, up):
        self.now += up; self.most = max(self.most, self.now)
        try:
            while d := a.recv(1 << 16):
                if up: self.seen.append(d); self.by.setdefault(id(a), []).append(d)
                if up and self.mode == "slow": time.sleep(0.1)
                while self.mode == "hang": time.sleep(0.02)
                b.sendall(d)
        except OSError: pass
        self.now -= up
        for x in (a, b):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
            x.close()

    def away(self):
        self.l.shutdown(socket.SHUT_RDWR); self.l.close()
        for x in list(self.socks):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        self.socks.clear()

    def count(self, text): return sum(d.count(text.encode()) for d in self.seen)


def mirrored(P): return json.loads(P.ctl("mirror", "--json"))


def mirror_conf(R, more=""):
    a = [f"127.0.0.1:{r.port}" for r in (R if isinstance(R, list) else [R])]
    return f'[mirror]\naddress = {json.dumps(a)}\nuser = "mir"\npassword = "mir-pw"\ntls = "disabled"\n{more}'


def mirror_user():
    r = direct(db=DB)
    with LOCK:
        if not q(r, "select 1 from mysql.user where user='mir'"):
            q(r, f"create user mir@'%' {identified('mysql_native_password' if MARIADB else 'caching_sha2_password', 'mir-pw')}")
            q(r, f"grant select, show view, execute on {DB}.* to mir@'%'")
    return r


LOCK = threading.Lock()


@test()
def mirror_copies_selects():
    r = mirror_user(); R = Relay(); table("mir"); table("mir_other")
    q(r, "create table mir_log (x int)")
    q(r, f"create database {DB}_m"); q(r, f"create table {DB}_m.only_here (a int)"); q(r, f"insert into {DB}_m.only_here values (5)"); q(r, f"grant all on {DB}_m.* to app@'%'")
    P = Proxy("mirror1", '[admin]\ntoken = "admin"\nread_token = "reader"\n' + mirror_conf(R));
    ctl = lambda *a, **k: P.ctl("--token", "admin", *a, **k)
    look = lambda: json.loads(ctl("mirror", "--json"))
    c = P.connect()
    def sent(sql, n, m=None):
        """The mirror gets it so many times."""
        until(lambda: R.count(m or sql) >= n and look()["running"] == 0, f"{sql} {R.count(m or sql)}"); time.sleep(0.1); eq(R.count(m or sql), n, sql)
    # Whether or not the cache answers.
    h = "select a, 'one' from mir where id = 1 /* sqlcache: ttl=1m */"
    for _ in range(5): eq(q(c, h), (("row 1", "one"),))
    sent("'one'", 5)
    v = look(); eq((v["finished"], v["failed"], v["on"], v["queries"], v["percent"]), (5, 0, True, "all", 100)); eq(sum(v["dropped"].values()), 0)
    p = v["patterns"][0]; assert p["finished"] == 5 and p["avg_ms"] > 0 and p["database_avg_ms"] is not None, p
    # Not: writes, and what is about the session.
    q(c, "insert into mir values (100, 'no1')"); q(c, "set @x = 'no2'"); q(c, "select 'no3', @x"); q(c, "select 'no4', a from mir where id=1 for update")
    q(c, "select 'no5', get_lock('mir', 0)"); q(c, "create temporary table mir_t (a int)"); q(c, "select 'no6', a from mir_t"); q(c, "select 'no7', last_insert_id()")
    q(c, "select 'yes1'"); sent("yes1", 1)
    eq([R.count(f"no{i}") for i in range(1, 8)], [0] * 7)
    k = look()["skipped"]; eq((k["variable"], k["locking_read"], k["session_function"], k["temporary_table"]), (1, 1, 2, 1), str(k))
    # Prepared statements stay prepared, and are prepared once.
    pc = P.connector(); k = pc.cursor(prepared=True)
    for i in (1, 2, 3): k.execute("select a, 'pre' p from mir where id = %s", (i,)); eq(k.fetchall(), [(f"row {i}", "pre")])
    pre = lambda: [(x["failed"], x["finished"]) for x in look()["patterns"] if x["text"].startswith("select a, ? p")]
    until(lambda: pre() == [(0, 3)], "prepared"); n = R.count("select a, 'pre'"); assert 1 <= n <= 3
    for i in range(10): k.execute("select a, 'pre' p from mir where id = %s", (i,)); k.fetchall(); time.sleep(0.02)
    until(lambda: pre() == [(0, 13)], "prepared"); assert R.count("select a, 'pre'") <= n + 1, "prepared again and again"
    # The state of the session goes along.
    x = P.connect(db=f"{DB}", charset="latin1"); q(x, "set session sql_mode='ANSI_QUOTES'"); q(x, "set time_zone='+03:00'"); q(x, 'select "a", \'ansi\' from mir where id=1'); sent("'ansi'", 1)
    assert R.count("SET NAMES latin1") and R.count("+03:00") and R.count("ANSI_QUOTES")
    eq(look()["failed"], 0)
    # An error there is no error here. The example is only for those who may change something.
    x = P.connect(db=f"{DB}_m"); eq(one(x, "select a from only_here where a = 5"), 5)
    until(lambda: look()["failed"] == 1, "failed")
    e = look()["patterns"][0]["last_error"]; assert e["code"] in (1044, 1142, 1046) and e["message"] and e["example"] == "select a from only_here where a = 5" and e["database"] == f"{DB}_m", e
    assert "only_here where a = 5" in ctl("mirror") and "where a = 5" in tool(P, "mirroring", token="admin")
    for t in (http(P, "GET", "/v1/mirror", token="reader")[1], tool(P, "mirroring", token="reader")): assert "a = 5" not in str(t) and str(e["code"]) in str(t), t
    eq(http(P, "PATCH", "/v1/mirror", {"on": False}, "reader")[0], 403)
    # Functions cannot write.
    eq(one(c, "select mir_f()"), 7); until(lambda: any(x.get("last_error", {}).get("code") == 1792 for x in look()["patterns"]), "read-only"); eq(one(r, "select count(*) from mir_log"), 1)
    # Only what runs on the database.
    ctl("mirror", "--queries", "misses"); m = "select a, 'miss' from mir where id = 1 /* sqlcache: ttl=1m */"
    for _ in range(5): q(c, m)
    for _ in range(3): q(c, "select 'uncached'")
    sent("'miss'", 1); sent("'uncached'", 3)
    # A part, or more than all.
    tool(P, "set_mirroring", token="admin", percent=25, queries="all")
    for _ in range(100): q(c, "select 'part'")
    time.sleep(0.5); n = R.count("'part'"); assert 22 <= n <= 28, (n, look())
    ctl("mirror", "--percent", "300")
    for _ in range(10): q(c, "select 'thrice'")
    sent("'thrice'", 30)
    assert "Off" in ctl("mirror", "off"); q(c, "select 'off1'"); time.sleep(0.2); eq(R.count("off1"), 0); until(lambda: R.now == 0, "connections closed")
    assert "On: 300%" in ctl("mirror", "on"); q(c, "select 'on1'"); sent("on1", 3)
    eq(ctl("mirror", "--percent", "0", ok=False)[0], 1)
    page = http(P, "GET", "/metrics", token="admin")[1]
    v = look(); assert f'funcache_mirror_queries_total{{db_cluster="default",server="127.0.0.1:{R.port}",result="error"}} {v["failed"]}\n' in page and "funcache_mirror_available" in page


@test()
def mirror_never_holds_up_clients():
    mirror_user(); R = Relay(); table("mirb")
    P = Proxy("mirror2", mirror_conf(R, 'connections = 8\nmax_wait = "300ms"\ntimeout = "2s"\nmax_memory = "64KB"\n'))
    cs = [P.connect() for _ in range(20)]
    def load(s, what):
        end, n, worst = time.time() + s, [0] * 20, [0] * 20
        def go(i):
            while time.time() < end:
                t = time.time(); eq(one(cs[i], f"select a, '{what}' from mirb where id=1"), "row 1"); worst[i] = max(worst[i], time.time() - t); n[i] += 1
        parallel(20, go); return sum(n), max(worst)
    n, w = load(1, "good"); base = n
    until(lambda: mirrored(P)["waiting_bytes"] == 0, "done"); v = mirrored(P); assert v["finished"] + sum(v["dropped"].values()) == n and v["finished"] > 0, v
    assert 1 < R.most <= 8, R.most
    out = [f"good {n}/{w * 1e3:.0f}ms"]
    for mode, why in (("slow", ("late", "full")), ("hang", ("late", "full"))):
        R.mode = mode; before = mirrored(P); n, w = load(1.5, mode); now = mirrored(P); out.append(f"{mode} {n}/{w * 1e3:.0f}ms")
        assert n > base / 3 and w < 0.5, (mode, n, base, w)
        assert sum(now["dropped"][k] - before["dropped"][k] for k in why) > n / 2, now["dropped"]
        assert now["waiting_bytes"] <= 64 << 10, now["waiting_bytes"]
    until(lambda: any(x.get("last_error", {}).get("message") == "no answer within mirror.timeout" for x in mirrored(P)["patterns"]), "timeout", 6)
    R.mode = "ok"; R.away(); n, w = load(1.5, "away"); out.append(f"away {n}/{w * 1e3:.0f}ms"); assert n > base / 3 and w < 0.5, (n, w)
    until(lambda: mirrored(P)["dropped"]["unreachable"] > 0 and mirrored(P)["servers"][0]["error"], "unreachable")
    assert "Connection refused" in P.ctl("mirror"), P.ctl("mirror")
    R.listen(); until(lambda: one(cs[0], "select 'back'") and R.count("'back'"), "back again", 10); until(lambda: not mirrored(P)["servers"][0]["error"], "ok")
    until(lambda: mirrored(P)["waiting_bytes"] == 0, "memory is free")
    return ", ".join(out)


@test()
def mirror_transactions():
    """Those of clients are transactions there, too, on one connection, and as long."""
    r = mirror_user(); R = Relay(); table("mirt"); P = Proxy("mirror4", mirror_conf(R, "connections = 6\nmax_wait = \"2s\"\n"))
    told = lambda seen=None: re.findall(r"(START TRANSACTION(?: WITH CONSISTENT SNAPSHOT)?|COMMIT|ROLLBACK|SET TRANSACTION ISOLATION LEVEL [A-Z ]+[A-Z]|select 't\d+')", b"\n".join(R.seen if seen is None else seen).decode("latin1"))
    trx = lambda: mirrored(P)["transactions"]
    def units(l):
        """Transactions and single queries. In which order those of different connections run does not matter."""
        out, now = [], []
        for x in l:
            now.append(x)
            if x in ("COMMIT", "ROLLBACK") or x[0] == "s" and len(now) == 1: out.append(now); now = []
        return sorted(out + [now] * bool(now))
    def gets(want, f):
        R.seen.clear(); R.by.clear(); f(); wait = time.time() + 5
        while len(told()) < len(want) and time.time() < wait: time.sleep(0.02)
        time.sleep(0.05); eq(sorted(u for x in list(R.by.values()) for u in units(told(x))), units(want))
    def runs(*all): return lambda: [q(c, s) for s in all]
    ST, SN = "START TRANSACTION", "START TRANSACTION WITH CONSISTENT SNAPSHOT"
    c = P.connect()
    gets([ST, "select 't1'", "select 't2'", "COMMIT"], runs("begin", "select 't1'", "insert into mirt values (50, 'x')", "select 't2'", "commit"))
    gets([SN, "select 't3'", "ROLLBACK"], runs("start transaction with consistent snapshot", "select 't3'", "rollback"))
    # Without a statement: BEGIN and DDL commit, and so does the end of the connection.
    gets([ST, "select 't4'", "COMMIT", ST, "select 't5'", "COMMIT", "select 't6'"], runs("begin", "select 't4'", "begin", "select 't5'", "create table mirt_ddl (a int)", "select 't6'"))
    gets([ST, "select 't7'", "COMMIT", ST, "select 't8'", "COMMIT"], runs("start transaction", "select 't7'", "commit and chain", "select 't8'", "commit"))
    gets(["select 't9'"], runs("select 't9'"))
    x = P.connect(autocommit=False)
    gets([ST, "select 't1'", "select 't2'", "COMMIT"], lambda: [q(x, "select 't1' from mirt where id=1"), q(x, "select 't2'"), x.commit()])
    gets([ST, "select 't3'", "COMMIT"], lambda: [q(x, "select 't3' from mirt where id=1"), x.close()])
    # Isolation levels: for one transaction, and for all.
    L = "SET TRANSACTION ISOLATION LEVEL "
    gets([L + "READ COMMITTED", ST, "COMMIT", ST, "COMMIT"], runs("set transaction isolation level read committed", "begin", "commit", "begin", "commit"))
    gets([L + "SERIALIZABLE", ST, "COMMIT", L + "SERIALIZABLE", ST, "COMMIT"], runs("set session transaction isolation level serializable", "begin", "commit", "begin", "commit"))
    # A real snapshot, which can only be read.
    c = P.connect()
    n = trx()["finished"]; q(c, "start transaction with consistent snapshot"); until(lambda: trx()["open"] == 1, "open")
    q(c, "select mirt_f()"); q(c, "use information_schema"); q(c, "select schema()"); q(c, f"use {DB}"); q(c, "select 'last' from mirt where id = 1")
    until(lambda: R.count("'last'"), "after another database"); time.sleep(0.8); eq((trx()["open"], trx()["finished"]), (1, n)); q(c, "commit")
    until(lambda: trx()["finished"] == n + 1, "finished"); t = trx(); assert t["max_ms"] > 800 and not t["failed"], t
    v = mirrored(P); eq([(p["last_error"]["code"], p["failed"]) for p in v["patterns"] if p["failed"]], [(1792, 1)]); assert any(p["text"].lower() == "commit" and p["database_avg_ms"] for p in v["patterns"]), v["patterns"]
    q(c, "select 'after'"); until(lambda: R.count("'after'"), "usable again"); eq(mirrored(P)["failed"], 1)
    # More transactions than connections: whole ones are left out, and others are complete.
    cs = [P.connect() for _ in range(10)]; before = mirrored(P)["dropped"]
    for x in cs: q(x, "begin")
    until(lambda: trx()["open"] == 6, "six"); time.sleep(2.2)
    for x in cs: q(x, "select 'many'"); q(x, "commit")
    until(lambda: trx()["open"] == 0, "none"); d = mirrored(P)["dropped"]
    eq((R.count("'many'"), d["late"] - before["late"], d["transaction"] - before["transaction"]), (6, 4, 4)); eq(mirrored(P)["waiting_bytes"], 0)
    # A part of the transactions, not of their queries.
    P.ctl("mirror", "--percent", "50"); R.seen.clear()
    for _ in range(20): runs("begin", "select 't1'", "select 't2'", "commit")(); time.sleep(0.01)
    until(lambda: trx()["open"] == 0 and mirrored(P)["running"] == 0 and told().count("COMMIT") >= 9, "half"); a = told(); n = a.count(ST); assert 9 <= n <= 11, a
    eq((a.count("select 't1'"), a.count("select 't2'"), a.count("COMMIT")), (n, n, n))
    # Every query by itself.
    P.ctl("mirror", "--percent", "100", "--transactions", "false"); gets(["select 't1'"], runs("begin", "select 't1'", "commit")); assert "Each query runs by itself" in P.ctl("mirror")
    # Switched off in the middle, and back on.
    P.ctl("mirror", "--transactions", "true"); q(c, "begin"); until(lambda: trx()["open"] == 1, "open"); P.ctl("mirror", "off"); until(lambda: trx()["open"] == 0 and R.now == 0, "ended")
    P.ctl("mirror", "on"); q(c, "select 'lost'"); q(c, "commit"); gets([ST, "select 't1'", "COMMIT"], runs("begin", "select 't1'", "commit")); eq(R.count("'lost'"), 0)
    # The connection breaks in a transaction.
    q(c, "begin"); q(c, "select 't1'"); until(lambda: trx()["open"] == 1, "open"); time.sleep(0.1); R.away(); R.listen()
    q(c, "select 't2'"); until(lambda: trx()["open"] == 0, "broken"); q(c, "select 't3'"); q(c, "commit"); until(lambda: mirrored(P)["dropped"]["transaction"] > d["transaction"], "counted")
    gets([ST, "select 't4'", "COMMIT"], runs("begin", "select 't4'", "commit"))


@test()
def mirror_several_nodes():
    """All get the same load, also when only one client asks, and share that of one that is away."""
    mirror_user(); Rs = [Relay() for _ in range(3)]; table("mirn"); P = Proxy("mirror5", mirror_conf(Rs, "connections = 12\n")); cs = [P.connect() for _ in range(24)]
    done = lambda: [s["finished"] for s in mirrored(P)["servers"]]
    def load(n, clients, trx=False):
        before = done()
        def go(i):
            for _ in range(n // clients):
                if trx: q(cs[i], "begin")
                q(cs[i], "select a, 'node' from mirn where id=1")
                if trx: q(cs[i], "commit")
                time.sleep(0.002)
        parallel(clients, go); until(lambda: mirrored(P)["waiting_bytes"] == 0, "done"); return [a - b for a, b in zip(done(), before)]
    out = []
    # Fewer transactions at the same time than connections: without a free one, a transaction is dropped.
    for n, clients, trx in ((90, 1, False), (90, 1, True), (960, 24, False), (960, 6, True)):
        # A node that is busy just then gets less, which shows with few queries on a slow machine; but not each time.
        for again in range(3):
            x = load(n, clients, trx); fair = sum(x) > n * 0.9 and max(x) < (1.3 if n > 500 else 2) * min(x)
            if fair: break
        out.append(x); assert fair, (n, clients, trx, x)
    eq([s["connections"] for s in mirrored(P)["servers"]], [4, 4, 4])
    Rs[1].away(); load(240, 24); x = load(960, 24); out.append(x); eq(x[1], 0); assert sum(x) > 900 and max(x) < 1.3 * min(x[0], x[2]), x
    def taken(): load(240, 24); c = [s["connections"] for s in mirrored(P)["servers"]]; return c[1] == 0 and c[0] > 4 and c[2] > 4
    until(taken, "the connections of the one that is away")
    Rs[1].listen()
    def back(): load(48, 24); return [s["connections"] for s in mirrored(P)["servers"]] == [4, 4, 4]
    until(back, "its share again", 40); x = load(960, 24); out.append(x); assert max(x) < 1.3 * min(x), x
    m = {k: v for k, v in metrics(P).items() if "mirror_queries_total" in k and '"ok"' in k}; assert len(m) == 3 and all(m.values()), m
    return str(out)


@test()
def mirror_not_to_the_database_itself():
    if MARIADB: return "MySQL only"
    r = mirror_user(); R = Relay(); q(r, "create user mirmon@'%' identified by 'mirmon-pw'"); q(r, "grant replication client on *.* to mirmon@'%'")
    direct("mirmon", "mirmon-pw").close()
    P = Proxy("mirror3", '[monitor]\nuser = "mirmon"\npassword = "mirmon-pw"\ndiscover = false\n' + mirror_conf(R))
    until(lambda: json.loads(P.ctl("status"))["servers"][0]["state"], "monitored"); c = P.connect(); q(c, "select 'self'")
    until(lambda: "database itself" in str(mirrored(P)["servers"][0]["error"]), "refused"); eq(R.count("'self'"), 0)
    eq(mirrored(P)["finished"], 0); eq(q(c, "select 'x'"), (("x",),))


# ---------------------------------------------------------------- start and end, as Kubernetes and others do it

def healthy(name, extra="", **kw):
    h = free_port(); P = Proxy(name, f'[health]\nlisten = "127.0.0.1:{h}"\nmetrics = true\n{extra}', **kw); P.health = h; return P


def process(name, kind, conf):
    """FunCache that need not start properly."""
    f = f"{TMP}/{name}.toml"; open(f, "w").write(conf); log = f"{TMP}/{name}.log"
    p = subprocess.Popen([BIN, kind, "-c", f], stderr=open(log, "w"), env={**os.environ, "FUNCACHE_LOG": "debug"}); p.log = lambda: open(log).read(); p.name = name
    extra_procs.append(p); return p


extra_procs = []


@test()
def health_of_a_proxy():
    """Ready although the database is away: the cache and other groups go on."""
    r = Relay(); P = healthy("health1", server=f"127.0.0.1:{r.port}", extra="[shutdown]\ndelay = \"1s\"\ndrain = \"5s\"\n")
    eq(health(P.health, "livez")[0], 200); until(lambda: health(P.health) == (200, '{"ready":true,"reasons":[]}'), "ready", 5); eq(health(P.health, "v1/status")[0], 404)
    r.away(); time.sleep(0.5); eq(health(P.health)[0], 200); r.listen()
    page = health(P.health, "metrics")[1]; assert "funcache_draining 0\n" in page and "funcache_answers_total{db_cluster=" in page, page[:500]
    c = P.connect(); q(c, "begin"); q(c, "select 1"); P.p.terminate(); until(lambda: health(P.health)[0] == 503, "not ready", 1)
    eq(json.loads(health(P.health)[1])["reasons"], ["draining"]); eq(health(P.health, "livez")[0], 200); assert "funcache_draining 1\n" in health(P.health, "metrics")[1]
    P.connect().close()  # As long as load balancers may send somebody.
    q(c, "commit"); eq(P.p.wait(10), 0)
    other = Proxy("health2", ""); r = urllib.request.urlopen(f"http://127.0.0.1:{other.admin}/metrics").read(); assert b"funcache_draining 0" in r


@test()
def draining_ends_sessions_in_order():
    P = healthy("drain1", extra='[shutdown]\ndrain = "5s"\n'); cs = [P.connect() for _ in range(30)]; [q(c, "select 1") for c in cs]
    trx, temp, long, late = P.connect(), P.connect(), P.connect(), P.connect()
    q(trx, "begin"); q(trx, "select 1"); q(temp, "create temporary table tmpdrain (a int)"); q(late, "begin"); q(late, "select 1"); t0 = time.time(); got = {}
    def query(): eq(one(long, "select sleep(2)+1"), 1); got["long"] = time.time() - t0
    t = threading.Thread(target=query); t.start(); time.sleep(0.2); P.p.terminate(); time.sleep(0.3)
    try: P.connect(); raise AssertionError("still accepts")
    except pymysql.err.OperationalError as e: eq(e.args[0], 2003)
    def gone(c):  # The server has closed it, maybe with a last word.
        c._sock.settimeout(0.01)
        try: return c._sock.recv(200, socket.MSG_PEEK)
        except TimeoutError: return None
    n = [sum(gone(c) is not None for c in cs)]; time.sleep(0.5); n.append(sum(gone(c) is not None for c in cs)); time.sleep(1.5); n.append(sum(gone(c) is not None for c in cs))
    assert n[0] < 15 < n[1] + 10 and n[0] < n[2] == 30, n
    v = one(direct(), "select version()"); said = gone(cs[0])
    if not MARIADB and tuple(map(int, re.findall(r"\d+", v)[:3])) >= (8, 0, 24): assert said[3] == 0 and said[4] == 255 and int.from_bytes(said[5:7], "little") == 4031, said
    else: eq(said, b"")
    eq(gone(temp), None, "with a temporary table: later"); eq(gone(trx), None); q(trx, "select 2"); q(trx, "commit"); until(lambda: gone(trx) is not None, "ends after its transaction", 1)
    t.join(); assert got, "the query was cut"; eq(P.p.wait(10), 0); took = time.time() - t0; assert 4.5 < took < 8, took
    log = open(P.log).read(); assert "cut: 1 of app in default" in log, log[-500:]; m = re.search(r"connections ended: (\d+) idle, (\d+) after finishing, (\d+) cut", log); eq(tuple(map(int, m.groups())), (31, 2, 1))
    return str(n)


@test()
def goodbye_is_understood():
    """Client libraries take the last word for a lost connection, which pools and applications know how to handle."""
    P = healthy("drain2", extra='[shutdown]\ndrain = "3s"\n'); a, b = P.connect(), P.connector(); cext = P.connector(use_pure=False) if mysql.connector.HAVE_CEXT else None
    q(a, "select 1"); P.p.terminate(); time.sleep(1.5); out = []
    for name, f, codes in (("pymysql", lambda: q(a, "select 1"), (2013, 2006, 4031)), ("connector", lambda: b.cmd_query("select 1"), (2013, 2055, 2006, 4031)), ("C", lambda: cext and cext.cmd_query("select 1"), (2013, 2006, 4031))):
        try: f(); assert name == "C" and not cext, name
        except (pymysql.err.OperationalError, mysql.connector.Error) as e: assert e.args[0] in codes, (name, e); out.append(f"{name} {e.args[0]}")
    eq(P.p.wait(10), 0); return ", ".join(out)


@test()
def second_signal_ends_at_once():
    P = healthy("drain3", extra='[shutdown]\ndelay = "20s"\ndrain = "20s"\n'); c = P.connect(); q(c, "begin"); q(c, "select 1"); P.p.terminate(); time.sleep(0.5); eq(P.p.poll(), None)
    P.p.terminate(); eq(P.p.wait(3), 0)
    P = healthy("drain4"); c = P.connect(); q(c, "begin"); q(c, "select 1"); t = time.time(); P.p.terminate(); eq(P.p.wait(5), 0); assert time.time() - t < 3, "without settings, as before"


@test()
def proxies_replaced_under_load():
    table("repl"); r = direct(db=DB); q(r, "create table repl_log (id int auto_increment primary key, a int)")
    def session(port):
        c = pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, read_timeout=15, ssl_disabled=True)
        def go():
            try: q(c, "begin")
            except pymysql.err.OperationalError as e: assert e.args[0] in (2006, 2013, 4031), e; c.close() if c.open else None; return "again"
            q(c, "/* sqlcache: ttl=5s */ select a from repl where id=1"); q(c, "insert into repl_log (a) values (1)"); q(c, "commit")
        return go
    n = replaced(lambda i: healthy(f"repl{i}", extra='[shutdown]\ndelay = "1500ms"\ndrain = "6s"\n'), session)
    eq(one(r, "select count(*) from repl_log"), n["done"]); return str(n)


@test("fdb1")
def parts_start_in_any_order(_):
    """FoundationDB, the cluster file and the database come late; nothing ends because of that."""
    late, state = f"{TMP}/late.cluster", f"{TMP}/late.state"; h, hn, port, pnode = (free_port() for _ in range(4)); r = Relay(); r.away()
    common = f'[fdb]\ncluster_file = "{late}"\nstate_dir = "{state}%s"\nprefix = "late-{RUN}"\n[shared]\nshare = "always"\n'
    n = process("late-node", "node", common % "n" + f'[node]\nlisten = "127.0.0.1:{free_port()}"\nsize = "32MB"\nleave_time = "1s"\n[health]\nlisten = "127.0.0.1:{hn}"\nmetrics = true\n')
    until(lambda: health(hn)[0] == 503, "alive, and not ready", 5); eq(json.loads(health(hn)[1])["reasons"], ["starting"]); eq(health(hn, "livez")[0], 200)
    # Somebody who stops it now need not wait.
    x = process("late-stop", "node", open(f"{TMP}/late-node.toml").read().replace(str(hn), str(free_port()))); until(lambda: "no cluster file" in x.log(), "waits", 5); x.terminate(); eq(x.wait(3), 0)
    shutil.copy(NOFDB, late)
    until(lambda: json.loads(health(hn)[1])["reasons"] == ["joining"], "has a file, but nobody answers", 10)
    p = process("late-proxy", "serve", f'listen = "127.0.0.1:{port}"\nbackend.address = "127.0.0.1:{r.port}"\nbackend.tls = "disabled"\n{common % "p"}[admin]\nlisten = "127.0.0.1:{free_port()}"\n[node]\nlisten = "127.0.0.1:{pnode}"\nsize = "32MB"\n[health]\nlisten = "127.0.0.1:{h}"\n')
    until(lambda: ready(h), "the proxy is ready", 10)
    conn = lambda: pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, ssl_disabled=True, read_timeout=10)
    try: conn(); raise AssertionError("there is no database")
    except pymysql.err.OperationalError: pass
    r.listen(); until(lambda: not raises_any(conn), "serves while FoundationDB is away", 10); eq(json.loads(health(hn)[1])["reasons"], ["joining"])
    shutil.copy(FDB, late + ".new"); os.replace(late + ".new", late); t = time.time()
    until(lambda: ready(hn), "joined", 30); took = time.time() - t; until(lambda: p.log().count("MB for results") == 1, "the other one, too", 15)
    for z in (n, p): eq(z.poll(), None); assert z.log().count("will keep trying") <= 2, z.log()
    page = health(hn, "metrics")[1]; assert "funcache_node_max_bytes 33554432\n" in page and "funcache_node_foundationdb_available 1\n" in page, page
    assert open(FDB).read().split("\n")[-2] in open(state + "n/fdb.cluster").read()
    for z in (n, p): z.terminate(); eq(z.wait(15), 0); assert "panicked" not in z.log()
    return f"{took:.1f}s after the cluster file"


def raises_any(f):
    try: f().close(); return None
    except pymysql.err.MySQLError as e: return e


@test()
def starts_without_what_it_cannot_repair():
    for name, conf, says in (("bad1", '[health]\nlisten = "127.0.0.1:0"\n[monitor]\nuser = "x"\npassword_file = "/nowhere/x"\n', "reading /nowhere/x"),
                             ("bad2", '[admin]\ntoken = "a"\ntoken_file = "/etc/hostname"\n', "admin.token and admin.token_file: set only one"),
                             ("bad3", '[health]\nmetrics = true\n', "health.metrics needs health.listen"),
                             ("bad4", f'[health]\nlisten = "{HOST}:{PORT}"\n', "health.listen")):
        p = process(name, "serve", conf); assert p.wait(10) != 0; assert says in p.log(), p.log()


@test("fdb1")
def cluster_file_that_cannot_be_written(_):
    d = f"{TMP}/ro"; os.mkdir(d); shutil.copy(FDB, d + "/fdb.cluster"); os.chmod(d + "/fdb.cluster", 0o444); os.chmod(d, 0o555)
    P = healthy("rofdb", extra=f'[fdb]\ncluster_file = "{d}/fdb.cluster"\nstate_dir = "{TMP}/rostate"\nprefix = "ro-{RUN}"\n')
    P.ctl("set", "user", "app", "--ttl", "5s"); assert "app" in P.ctl("rules"); os.chmod(d, 0o755)


@test("fdb1")
def cluster_file_that_is_filled_in_later(_):
    """Somebody makes it empty at first: both wait, and say so; nobody ends."""
    d = f"{TMP}/later"; os.mkdir(d); f = d + "/fdb.cluster"; whole = open(FDB).read(); open(f, "w").close(); ps = []
    for i, cmd in enumerate(("serve", "node", "serve")):
        h = free_port(); conf = f"{d}/{i}.toml"; log = f"{d}/{i}.log"
        open(conf, "w").write(f'listen = "127.0.0.1:{free_port()}"\n[backend]\naddress = "{HOST}:{PORT}"\n[admin]\nlisten = "127.0.0.1:{free_port()}"\n[health]\nlisten = "127.0.0.1:{h}"\n[fdb]\ncluster_file = "{f}"\nprefix = "later-{RUN}"\n'
                              + (f'state_dir = "{d}/state"\n' if i == 2 else "") + (f'[node]\nlisten = "127.0.0.1:{free_port()}"\nsize = "32MB"\n' if cmd == "node" else ""))
        ps.append((subprocess.Popen([BIN, cmd, "-c", conf], stderr=open(log, "w")), h, log))
    def ready(h):
        try: return urllib.request.urlopen(f"http://127.0.0.1:{h}/readyz", timeout=2).status == 200
        except OSError: return False
    try:
        for text in ("", "# made by the operator\n", whole.strip()[:-5] + ":"):
            open(f, "w").write(text); time.sleep(1.2); eq([(p.poll(), ready(h)) for p, h, _ in ps], [(None, False)] * 3)
        for _, _, log in ps: t = open(log).read(); assert "is empty" in t and t.count("will keep trying") == 1, t
        open(f, "w").write(whole); until(lambda: all(ready(h) for _, h, _ in ps), "all are ready", 12); eq(open(d + "/state/fdb.cluster").read(), whole)
    finally: [p.terminate() for p, _, _ in ps]; [p.wait(10) for p, _, _ in ps]


@test()
def secrets_in_files():
    """Passwords and tokens change without a restart, before or after the database."""
    r = direct(); q(r, "create user filemon@'%' identified by 'first'"); q(r, "create user filemon2@'%' identified by 'second'")
    for u in ("filemon", "filemon2"): q(r, f"grant {'binlog monitor, slave monitor' if MARIADB else 'replication client'} on *.* to {u}@'%'"); q(r, f"grant select, show view on {DB}.* to {u}@'%'")
    direct("filemon", "first").close(); direct("filemon2", "second").close()
    d = f"{TMP}/secret"; os.makedirs(d + "/1")
    def put(k, **v):  # As Kubernetes does it: the link points to another directory all of a sudden.
        os.makedirs(f"{d}/{k}", exist_ok=True); [open(f"{d}/{k}/{n}", "w").write(x) for n, x in v.items()]
        os.symlink(str(k), d + "/new"); os.replace(d + "/new", d + "/now")
    put(1, user="filemon\n", pw="first\n", token="t1\n", read="r1\n"); R = Relay()
    P = Proxy("files", f'[monitor]\nuser_file = "{d}/now/user"\npassword_file = "{d}/now/pw"\n[prefetch]\nuser_file = "{d}/now/user"\npassword_file = "{d}/now/pw"\n[admin]\ntoken_file = "{d}/now/token"\nread_token_file = "{d}/now/read"\n', server=f"127.0.0.1:{R.port}")
    up = lambda t: http(P, "GET", "/v1/servers", token=t)[1]; state = lambda t="t1": [s["state"] for s in up(t)["servers"]] if isinstance(up(t), dict) else up(t)
    eq(http(P, "GET", "/v1/status", token="t1")[0], 200); eq(http(P, "GET", "/v1/status", token="no")[0], 401); eq(http(P, "GET", "/v1/status")[0], 401)
    eq(http(P, "POST", "/v1/flush", {"all": True}, token="r1")[0], 403)
    works = lambda: P.connect().close()
    until(lambda: not raises_any(P.connect), "the primary is known", 10)
    def again():  # The monitor has to log in again.
        R.away(); time.sleep(2.5); R.listen(); until(lambda: not raises_any(P.connect), "monitored again", 15)
    put(2, user="filemon2", pw="wrong yet", token="t1\nt2\n", read="")
    for t in ("t1", "t2"): eq(http(P, "GET", "/v1/status", token=t)[0], 200)
    for t in ("r1", "", "t1\\nt2"): eq(http(P, "GET", "/v1/status", token=t)[0], 401)
    again(); until(lambda: "the previous one does" in open(P.log).read(), "the previous account goes on", 10)
    q(r, "drop user filemon@'%'"); put(3, user="filemon2", pw="second", token="t2"); again(); eq(http(P, "GET", "/v1/status", token="t1")[0], 401)
    log = open(P.log).read(); assert not [x for x in ("first", "second", "wrong yet") if re.search(rf"\b{x}\b", log)], "a password in the log"


# ---------------------------------------------------------------- other settings without a restart

def ends(c):
    """The proxy has closed it, maybe with a last word."""
    c._sock.settimeout(0.01)
    try: return c._sock.recv(200, socket.MSG_PEEK) is not None
    except TimeoutError: return False


def certificate(name, ca=None, days=90):
    """A key and a certificate for 127.0.0.1, signed by itself or by another one."""
    f = f"{TMP}/{name}"; run = lambda *a: subprocess.run(["openssl", *a], check=True, capture_output=True)
    open(f + ".ext", "w").write("subjectAltName=IP:127.0.0.1\n" if ca else "basicConstraints=critical,CA:true\nkeyUsage=critical,keyCertSign,cRLSign,digitalSignature\n")
    run("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", f + ".key", "-out", f + ".csr", "-subj", f"/CN={name}")
    run("x509", "-req", "-in", f + ".csr", "-days", str(days), "-extfile", f + ".ext", "-out", f + ".crt", *(["-CA", ca + ".crt", "-CAkey", ca + ".key", "-CAcreateserial"] if ca else ["-signkey", f + ".key"]))
    return f


@test()
def certificates_change_by_themselves():
    ca1, ca2 = certificate("ca1"), certificate("ca2"); one_, two = certificate("cert-one", ca1), certificate("cert-two", ca2); d = f"{TMP}/certs"; os.mkdir(d)
    def put(f, name):
        for x in (".crt", ".key") if name == "tls" else (".crt",): shutil.copy(f + x, d + "/new"); os.replace(d + "/new", f"{d}/{name}{x}")
    put(one_, "tls"); put(ca1, "ca")
    A = Proxy("cert-a", f'[tls]\ncert = "{d}/tls.crt"\nkey = "{d}/tls.key"\n'); B = Proxy("cert-b", f'[backend]\ntls = "verify"\nca = "{d}/ca.crt"\n', server=f"127.0.0.1:{A.port}")
    def sees():
        c = A.connect(ssl_disabled=False, ssl_verify_cert=False); x = c._sock.getpeercert(True); c.close(); return b"cert-one" in x, b"cert-two" in x
    old = B.connect(); eq(one(old, "select 1"), 1); eq(sees(), (True, False)); open(d + "/tls.key", "w").write("nonsense"); time.sleep(2.5); eq(sees(), (True, False), "the old one goes on")
    until(lambda: "changed certificate is not used" in open(A.log).read(), "says so", 3)
    put(two, "tls"); until(lambda: sees() == (False, True), "the new one is used", 6); eq(one(old, "select 2"), 2); e = raises_any(B.connect); assert e, "B does not trust it yet"
    put(ca2, "ca"); until(lambda: not raises_any(B.connect), "B trusts the new one", 6); eq(one(old, "select 3"), 3); eq(json.loads(A.ctl("status"))["config"]["error"], None)


def reloaded(P, text, ok=True):
    open(P.conf, "w").write(text); r = P.ctl("reload", ok=ok); return json.loads(r) if ok else r


@test()
def server_groups_come_and_go():
    R = Relay(); P = Proxy("groups-reload", '[shutdown]\ndrain = "6s"\n'); pa, pb, pc = P.port, free_port(), free_port()
    def conf(*groups, more=""):
        g = lambda n, port, x="": f'[[group]]\nname = "{n}"\nlisten = "127.0.0.1:{port}"\n[group.backend]\naddress = "{HOST}:{PORT}"\n{x}'
        return f'threads = 2\n{more}[admin]\nlisten = "127.0.0.1:{P.admin}"\n[shutdown]\ndrain = "6s"\n' + "".join(g(*x) for x in groups)
    at = lambda port: lambda: pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, autocommit=True, ssl_disabled=True, read_timeout=15)
    status = lambda: json.loads(P.ctl("status")); names = lambda: [g["server_group"] for g in status().get("server_groups", [status()])]
    first = P.connect(); q(first, "begin"); eq(one(first, "select 1"), 1); idle = P.connect(); q(idle, "select 1")
    # Another name: the group is another one, on the same port.
    r = reloaded(P, conf(("a", pa), ("b", pb))); eq((r["restart_needed"], r["error"]), ([], None)); eq(r["applied"], hashlib.sha256(open(P.conf, "rb").read()).hexdigest()); eq(names(), ["a", "b"])
    a, b = at(pa)(), at(pb)(); [q(c, "begin") for c in (a, b)]; [eq(one(c, "select 1"), 1) for c in (a, b)]; eq(one(first, "select 2"), 2); until(lambda: ends(idle), "the idle one ends", 4); q(first, "commit"); until(lambda: ends(first), "ends after its transaction", 2)
    # One goes, one comes, the third notices nothing.
    reloaded(P, conf(("a", pa), ("c", pc))); eq(names(), ["a", "c"]); c = at(pc)(); eq(one(c, "select 3"), 3); eq(raises_any(at(pb)).args[0], 2003); eq(one(b, "select 4"), 4); eq(one(a, "select 5"), 5)
    time.sleep(0.5); assert not ends(b) and not ends(a); q(b, "commit"); until(lambda: ends(b), "b is done", 2); until(lambda: "server group b has ended" in open(P.log).read(), "b is gone", 4); eq(one(a, "select 6"), 6)
    page = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read(); assert b'db_cluster="c"' in page and b'db_cluster="b"' not in page
    # Limits, and settings for which it has to start again.
    r = reloaded(P, conf(("a", pa, "[group.quota]\nmax_connections = 1\n"), ("c", pc), more='max_connections = 50\n').replace("threads = 2", "threads = 3")); eq(r["restart_needed"], ["threads"])
    until(lambda: raises_any(at(pa)).args[0] in (1040, 1226, 1203), "one connection is there", 5); eq(one(a, "select 7"), 7)
    used = status()["server_groups"][0]["config"]["applied"]
    # Nothing of a wrong file is used.
    for bad, says in ((conf(("a", pa), ("d", free_port(), 'surprise = 1\n')), "surprise"), (conf(("a", pa), ("d", PORT if HOST == "127.0.0.1" else P.admin)), "listening on"), (conf(("a", pa), ("d", free_port(), 'tls = "verify"\nca = "/nowhere"\n')), "/nowhere"), ("x", "expected")):
        code, err = reloaded(P, bad, ok=False); assert code and says in err, err; eq(names(), ["a", "c"]); s = status()["server_groups"][0]["config"]; eq(s["applied"], used); eq(s["seen"], hashlib.sha256(bad.encode()).hexdigest()); assert says in s["error"], s
    eq(one(a, "select 8"), 8); eq(one(c, "select 9"), 9); assert raises_any(at(pa)), "the limit is still there"
    r = reloaded(P, conf(("a", pa), ("c", pc))); eq((r["restart_needed"], r["error"]), ([], None)); until(lambda: not raises_any(at(pa)), "no limit any more", 3)


@test()
def one_group_with_a_mistake():
    """It is named, and with skip_invalid_groups the others start, change, and go on without it."""
    d = f"{TMP}/skip"; os.mkdir(d); P = Proxy("skip"); pa, pb, pc = P.port, free_port(), free_port()
    def conf(*groups, skip=True):
        g = lambda n, port, x="": f'[[group]]\nname = "{n}"\nlisten = "127.0.0.1:{port}"\n[group.backend]\naddress = "{HOST}:{PORT}"\n{x}'
        return f'reload_interval = "200ms"\nskip_invalid_groups = {str(skip).lower()}\n[admin]\nlisten = "127.0.0.1:{P.admin}"\n' + "".join(g(*x) for x in groups)
    at = lambda port: pymysql.connect(host="127.0.0.1", port=port, user="app", password="app-pw", database=DB, autocommit=True, ssl_disabled=True, read_timeout=15)
    state = lambda: http(P, "GET", "/v1/state")[1]; names = lambda: sorted(g["name"] for g in state()["server_groups"]); log = lambda: open(P.log).read()
    invalid = lambda: sorted((p["server_group"], p["severity"]) for p in state()["problems"] if p["code"] == "GroupInvalid")
    def use(t): open(P.conf + ".new", "w").write(t); os.replace(P.conf + ".new", P.conf); h = "sha256:" + hashlib.sha256(t.encode()).hexdigest(); until(lambda: state()["config"]["seen"] == h, "seen", 5); return state()["config"]
    # Strict: nothing of it is used, and every mistake has its group.
    pw = d + "/pw"; late = f'[group.prefetch]\nuser = "someone"\npassword_file = "{pw}"\n'
    open(P.conf, "w").write(conf(("a", pa), ("b", pb), skip=False)); P.ctl("reload"); a, b = at(pa), at(pb); eq(one(a, "select 1"), 1); eq(one(b, "select 1"), 1)
    c = use(conf(("a", pa, "colour = 1\n"), ("b", pb), ("c", pc, late), skip=False)); eq((c["error_group"], [e["server_group"] for e in c["errors"]]), ("a", ["a", "c"])); assert "colour" in c["error"] and "line" in c["error"] and pw in c["errors"][1]["message"], c; eq((names(), invalid()), (["a", "b"], []))
    r = subprocess.run([BIN, "check", "-c", P.conf], capture_output=True, text=True); assert r.returncode and "colour" in r.stderr and pw in r.stderr, r
    # A file that comes later: tried again without being asked, and the log has it once.
    c = use(conf(("a", pa), ("b", pb), ("c", pc, late), skip=False)); eq(c["error_group"], "c"); time.sleep(1); n = log().count("is not used"); time.sleep(1); eq(log().count("is not used"), n, "the same again and again in the log")
    open(pw, "w").write("x"); until(lambda: names() == ["a", "b", "c"] and not state()["config"]["error"], "the file is there", 5); eq(state()["config"]["errors"], []); at(pc).close()
    # Not strict: the others get their changes, and the one goes on as it was.
    c = use(conf(("a", pa, "colour = 1\n"), ("b", pb, "[group.quota]\nmax_connections = 1\n"))); eq((c["error"], [e["server_group"] for e in c["errors"]]), (None, ["a"])); eq(names(), ["a", "b"]); until(lambda: invalid() == [("a", "warning")], "problem", 4); assert raises_any(lambda: at(pb)), "the limit of b is in use"; eq(one(a, "select 2"), 2); eq(one(b, "select 2"), 2)
    said = tool(P, "overview"); assert "GroupInvalid (warning, server group a)" in said and "except for server groups" in said, said
    page = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode(); assert re.search(r'funcache_problems\{code="GroupInvalid"\} 1\b', page), [l for l in page.splitlines() if "GroupInvalid" in l]
    n = len(log()); time.sleep(1.5); eq(log()[n:].count("settings of a server group"), 0, log()[n:])
    # A port that is taken, by somebody else and by another group.
    taken = socket.create_server(("127.0.0.1", 0)); pt = taken.getsockname()[1]
    use(conf(("new", pa), ("a", pa), ("b", pb), ("t", pt))); until(lambda: invalid() == [("new", "error"), ("t", "error")], "ports", 4); eq(names(), ["a", "b"]); eq(one(a, "select 3"), 3)
    taken.close(); until(lambda: names() == ["a", "b", "t"], "the port is free", 5); at(pt).close(); until(lambda: invalid() == [("new", "error")], "only one is left", 4)
    # The same at the start; and not without any group.
    P.p.terminate(); P.p.wait(20); os.remove(pw); taken = socket.create_server(("127.0.0.1", 0)); pt = taken.getsockname()[1]
    def start(t, by={}):
        open(P.conf, "w").write(t); return subprocess.Popen([BIN, "serve", "-c", P.conf], env={**os.environ, **by}, stdout=open(P.log, "a"), stderr=subprocess.STDOUT)
    for bad in (conf(("a", pa), ("c", pc, late), skip=False), conf(("c", pc, late)), conf(("t", pt))): x = start(bad); assert x.wait(10), bad
    V = "FUNCACHE_SKIP_INVALID_GROUPS"; x = start(conf(("a", pa), ("c", pc, late), skip=False), {V: "false"}); assert x.wait(10)
    # Empty is the same as not there, for all variables.
    r = subprocess.run([BIN, "state"], env={**os.environ, V: "", "FUNCACHE_ADMIN": "", "FUNCACHE_CA": "", "FUNCACHE_TOKEN": "", "FUNCACHE_SERVER_GROUP": ""}, capture_output=True, text=True); assert "127.0.0.1:3380" in r.stderr and "invalid value" not in r.stderr, r
    x = start(conf(("a", pa), ("c", pc, late), skip=False), {V: ""}); assert x.wait(10) == 1, "ends because of the file"
    # The variable is enough, since versions that do not know the setting refuse the file; also for a reload.
    P.p = start(conf(("c", pc, late), ("a", pa), ("t", pt), skip=False).replace("skip_invalid_groups = false\n", ""), {V: "true"}); until(lambda: socket.socket().connect_ex(("127.0.0.1", P.admin)) == 0, "starts", 10); until(lambda: invalid() == [("c", "error"), ("t", "error")], "problems", 4); eq(names(), ["a"]); eq(one(at(pa), "select 4"), 4); assert raises_any(lambda: at(pc))
    open(pw, "w").write("x"); taken.close(); until(lambda: names() == ["a", "c", "t"], "all are there", 5); eq(state()["config"]["errors"], [])
    c = use(conf(("a", pa, "colour = 1\n"), ("b", pb), skip=False)); eq((c["error"], [e["server_group"] for e in c["errors"]], names()), (None, ["a"], ["a", "b"])); P.p.terminate(); P.p.wait(20)


@test()
def other_server_without_a_restart():
    R1, R2 = Relay(), Relay(); table("moved"); P = Proxy("moved", 'reload_interval = "100ms"\n[backend]\ntls = "disabled"\n', server=f"127.0.0.1:{R1.port}"); old = open(P.conf).read(); conf = old.replace(str(R1.port), str(R2.port))
    a, b = P.connect(), P.connect(); q(a, "begin"); sql = "/* sqlcache: ttl=60s */ select a from moved where id = 1"; r = direct(db=DB); past = lambda v: q(r, f"update moved set a = '{v}' where id = 1"); x = one(b, sql); past("d1"); eq(one(b, sql), x, "cached"); eq(one(a, "select 'through-1'"), "through-1"); assert R1.count("through-1") and not R2.count("through-1")
    def use(t):  # Found without being asked.
        open(P.conf + ".new", "w").write(t); os.replace(P.conf + ".new", P.conf); h = hashlib.sha256(t.encode()).hexdigest(); until(lambda: json.loads(P.ctl("status"))["config"]["applied"] == h, "applied", 5)
    use(conf); until(lambda: ends(b), "goes to the other server", 4); c = P.connect(); eq(one(c, "select 'through-2'"), "through-2"); assert R2.count("through-2") and not R1.count("through-2")
    eq(one(c, sql), x, "results stay"); eq(one(a, "select 1"), 1, "its transaction goes on"); q(a, "commit"); until(lambda: ends(a), "then it goes, too", 3)
    # From now on writes end results, and none from before is used.
    use(conf + "[invalidation]\nwrites = true\n"); eq(one(c, sql), "d1"); past("d2"); eq(one(c, sql), "d1"); w = P.connect(); q(w, "update moved set a = 'n' where id = 1"); eq(one(c, sql), "n"); time.sleep(0.05); eq(one(c, sql), "n"); past("d3"); eq(one(c, sql), "n")
    use(conf); eq(one(c, sql), "d3"); q(w, "update moved set a = 'm' where id = 1"); eq(one(c, sql), "d3", "writes do not count any more")
    # With a monitor, and by a signal.
    q(r, "create user reloadmon@'%' identified by 'x1'"); q(r, f"grant {'binlog monitor, slave monitor' if MARIADB else 'replication client'} on *.* to reloadmon@'%'"); direct("reloadmon", "x1").close()
    t = conf.replace('reload_interval = "100ms"', "") + '[monitor]\nuser = "reloadmon"\npassword = "x1"\ndiscover = false\n'; use(t); until(lambda: json.loads(P.ctl("status"))["servers"][0]["monitored"], "monitored", 5); eq(one(c, "select 1"), 1)
    open(P.conf, "w").write(conf + "[cache]\nwith_warnings = false\n"); P.p.send_signal(signal.SIGHUP); until(lambda: json.loads(P.ctl("status"))["servers"][0]["monitored"] is False, "not monitored", 5); eq(one(c, "select 1"), 1); eq(one(P.connect(), "select 1"), 1)


@test()
def check_a_configuration():
    f = f"{TMP}/check.toml"; run = lambda t: (open(f, "w").write(t), subprocess.run([BIN, "check", "-c", f], capture_output=True, text=True))[1]
    r = run(f'listen = "{HOST}:{PORT}"\n'); eq((r.returncode, r.stdout), (0, f"{f} is valid\n"), r.stderr)
    for t, says in (("x = 1", "unknown field"), ('[tls]\ncert = "/nowhere/c"\nkey = "/nowhere/k"', "/nowhere/c"), ('[backend]\ntls = "verify"', "backend.ca"), ('[monitor]\nuser = "x"\npassword_file = "/nowhere/p"', "/nowhere/p")):
        r = run(t); assert r.returncode == 1 and says in r.stderr, r


@test()
def kill_at_another_proxy():
    """Each of three proxies can end a query that runs through any of the others; and nobody gets more rights by it."""
    if not FDB: return print("      not run without FDB_CLUSTER_FILE: kill_at_another_proxy")
    r = direct(); q(r, "create user killother@'%' identified by 'pw'"); q(r, f"grant select on {DB}.* to killother@'%'")
    c = f'[fdb]\ncluster_file = "{FDB}"\nprefix = "kill-{RUN}"\n'; Ps = [Proxy(f"kill{i}", c) for i in range(3)]; alone = Proxy("kill-alone")
    number = lambda id: (id & 0x7fffffff) >> 20
    def numbered(P):
        x = P.connect(); n = number(x.thread_id()); x.close(); return n
    for P in Ps: until(lambda: numbered(P) > 0, "a number")
    eq(len({numbered(P) for P in Ps}), 3, "numbers")
    took = []
    def one_(i, j, how):
        """A query through proxy i, which proxy j ends."""
        a, b = Ps[i].connect(), Ps[j].connect(); id = a.thread_id(); said = []
        def run():
            t = time.time()
            try: said.append((one(a, "select sleep(9)"), None))
            except pymysql.err.MySQLError as e: said.append((e.args[0], None))
            said.append(time.time() - t)
        th = threading.Thread(target=run); th.start(); time.sleep(0.5); t = time.time()
        if how == "command": b._execute_command(0x0c, struct.pack("<I", id)); b._read_ok_packet()
        else: q(b, f"{how} {id}")
        took.append((time.time() - t, i, j, how)) if i != j else None
        th.join(); assert said[1] < 3 and said[0][0] in (1, 1317, 2013, 1927), (i, j, how, said)
        eq(one(a, "select 5") if how == "kill query" else 5, 5, "the session goes on"); b.close()
    jobs = [(i, j, how) for i in range(3) for j in range(3) for how in ("kill query", "kill")] + [(i % 3, (i + 1) % 3, "command") for i in range(6 * MARIADB)]  # MySQL has removed it.
    parallel(len(jobs), lambda k: one_(*jobs[k]))
    print(f"      asking another proxy: {1000 * statistics.median(t[0] for t in took):.0f} ms, at most {sorted(took)[-4:]}")
    # With the rights of the one who asks, and as the server says it.
    a, o = Ps[0].connect(), Ps[1].connect("killother", "pw"); id = a.thread_id()
    raises(1095, lambda: q(o, f"kill {id}")); eq(one(a, "select 1"), 1)
    b = Ps[1].connect(); t = time.time(); raises(1094, lambda: q(b, f"kill query {id ^ 0x3ff}")); assert time.time() - t < 1, time.time() - t
    # A number that nobody has, and a proxy that does not use FoundationDB.
    free = next(n for n in range(1, 2048) if n not in {numbered(P) for P in Ps}); t = time.time()
    raises(1094, lambda: q(b, f"kill {0x80000000 | free << 20 | 5}")); assert time.time() - t < 1
    x, y = alone.connect(), alone.connect(); q(y, f"kill query {x.thread_id()}"); raises(1094, lambda: q(y, f"kill {id}")); eq(one(x, "select 1"), 1)
    # One that is gone gives its number back; one that crashed is not waited for long.
    n = numbered(Ps[0]); Ps[0].p.terminate(); Ps[0].p.wait(20); t = time.time(); raises(1094, lambda: q(b, f"kill {id}")); assert time.time() - t < 1
    id = Ps[2].connect().thread_id(); Ps[2].p.kill(); Ps[2].p.wait(); t = time.time(); raises(1094, lambda: q(b, f"kill {id}")); assert time.time() - t < 4, time.time() - t
    Ps[1].p.terminate(); alone.p.terminate()


@test()
def state_for_programs():
    """A healthy proxy has no problems; a sick one names each with its code, at once."""
    r = direct(); q(r, "create user statemon@'%' identified by 'right'"); q(r, f"grant {'binlog monitor, slave monitor, replication slave' if MARIADB else 'replication client, replication slave'} on *.* to statemon@'%'"); q(r, "grant select, show view on *.* to statemon@'%'"); direct("statemon", "right").close()
    d = f"{TMP}/state"; os.mkdir(d); ca = certificate("state-ca"); soon = certificate("state-over", ca, days=0); put = lambda n, x: open(f"{d}/{n}", "w").write(x); put("pw", "right"); put("read", "looks")
    R = Relay(); mon = f'[monitor]\nuser = "statemon"\npassword_file = "{d}/pw"\ninterval = "200ms"\n[admin]\ntoken = "changes"\nread_token_file = "{d}/read"\n[tls]\ncert = "{ca}.crt"\nkey = "{ca}.key"\n[health]\nlisten = "127.0.0.1:{free_port()}"\n'
    fdb = f'[fdb]\ncluster_file = "{FDB}"\nprefix = "state-{RUN}"\n' if FDB else ""
    if FDB: n = Node("state", "state-node")
    P = Proxy("state", 'name = "shop-0"\nmax_connections = 77\n' + mon + fdb + "[invalidation]\nenabled = true\n", server=f"127.0.0.1:{R.port}")
    plain = Proxy("state-plain"); v = http(plain, "GET", "/v1/state")[1]; eq((v["foundationdb"], v["problems"]), ({"configured": False, "available": False, "client": None, "server": None}, [])); plain.p.terminate()
    def state(P=P, token="looks"): t = time.time(); code, v = http(P, "GET", "/v1/state", token=token); assert code == 200 and time.time() - t < 0.5, (code, v); return v
    def until_(f, what, limit=15):
        try: until(f, what, limit)
        except AssertionError: raise AssertionError(f"{what}: {json.dumps(state()["problems"])}")
    codes = lambda P=P: {(p["code"], p["severity"]) for p in state(P)["problems"]}
    c = P.connect(); q(c, "begin"); q(c, "select 1"); until_(lambda: not codes() and state()["server_groups"][0]["changes"]["followed"], "nothing is wrong", 15); s = state()
    eq((s["format"], s["name"], s["role"], s["version"], s["draining"], s["connections"]), (1, "shop-0", "proxy", json.loads(P.ctl("--token", "looks", "status"))["version"], False, {"open": 1, "active": 0, "in_transaction": 1, "max": 77}))
    g, = s["server_groups"]; eq((g["protocol"], g["suspended"], g["primary"], g["changes"]), ("mysql", False, f"127.0.0.1:{R.port}", {"enabled": True, "followed": True})); eq([(x["address"], x["up"], x["role"]) for x in g["servers"]], [(f"127.0.0.1:{R.port}", True, "primary")])
    eq(s["config"]["applied"], "sha256:" + hashlib.sha256(open(P.conf, "rb").read()).hexdigest()); assert abs(time.time() - __import__("calendar").timegm(time.strptime(s["started"], "%Y-%m-%dT%H:%M:%SZ"))) < 60, s["started"]
    if FDB:
        eq((s["foundationdb"]["configured"], s["foundationdb"]["available"]), (True, True)); assert s["foundationdb"]["client"][:2] in ("7.", "8."), s; until_(lambda: (state()["foundationdb"]["server"] or "")[:2] in ("7.", "8."), "version of the servers", 8)
        x, = s["cache_nodes"]; eq((x["available"], x["leaving"], x["max_bytes"]), (True, False, 64 << 20)); until_(lambda: state()["cache_nodes"][0]["settled"], "settled", 10)
        v = g["rules"]["version"]; eq(http(P, "PUT", "/v1/rules/users/someone", {"ttl": "5s"}, token="changes")[0], 200); assert state()["server_groups"][0]["rules"]["version"] > v
        own_ = lambda: json.load(urllib.request.urlopen(f"http://127.0.0.1:{n.health}/v1/state")); until_(lambda: not own_()["problems"], "the node has joined", 5); own = own_(); eq((own["role"], own["problems"], len(own["cache_nodes"]), own["server_groups"]), ("node", [], 1, [])); assert own["config"]["applied"].startswith("sha256:")
        n.p.terminate(); n.p.wait(); until_(lambda: codes() & {("CacheNodeUnavailable", "warning"), ("NoCacheNodes", "warning")}, "no node", 15)
    # Everything goes wrong.
    R.away(); until_(lambda: {("NoPrimary", "error"), ("ServerUnreachable", "error")} <= codes() and "ChangesNotFollowed" in str(codes()), "the server is away", 15); since = {p["code"]: p["since"] for p in state()["problems"]}
    os.remove(d + "/pw"); conf = open(P.conf).read(); open(P.conf, "w").write("nonsense"); P.ctl("--token", "changes", "reload", ok=False); until_(lambda: {("ConfigInvalid", "warning"), ("SecretUnreadable", "warning")} <= codes(), "files", 15)
    eq([p["since"] for p in state()["problems"] if p["code"] == "NoPrimary"], [since["NoPrimary"]], "since stays")
    put("pw", "wrong"); open(P.conf, "w").write(conf.replace("connections = 77", "connections = 78").replace("shop-0", "shop-1")); P.ctl("--token", "changes", "reload"); R.listen()
    q(r, "alter user statemon@'%' identified by 'new'"); q(r, "flush privileges")
    for (i,) in q(r, "select id from information_schema.processlist where user='statemon'"): raises_any(lambda: q(r, f"kill {i}"))
    until_(lambda: {("RestartNeeded", "warning"), ("MonitorLoginFailed", "warning"), ("ChangesLoginFailed", "warning")} <= codes(), "logins fail", 20); assert "ConfigInvalid" not in str(codes()); eq(state()["connections"]["max"], 78)
    page = urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P.admin}/metrics", headers={"Authorization": "Bearer looks"})).read().decode(); name = state()["server_groups"][0]["name"]
    for line in (f'funcache_problems{{code="MonitorLoginFailed",db_cluster="{name}"}} 1', 'funcache_problems{code="RestartNeeded"} 1', 'funcache_problems{code="ConfigInvalid"} 0', f'funcache_certificate_expires_seconds{{file="{ca}.crt"}} 7'): assert line in page, line
    put("pw", "new"); open(P.conf, "w").write(conf.replace(ca, soon)); P.ctl("--token", "changes", "reload"); until_(lambda: {x for x in codes() if x[0] not in ("NoCacheNodes", "CacheNodeUnavailable")} == {("CertificateExpiring", "error")}, "all but the certificate", 30)
    # Without a monitor, and with FoundationDB away: the answer comes as fast.
    Q = Proxy("state-plain", ('[fdb]\ncluster_file = "%s"\ntimeout = "500ms"\n' % (d + "/fdb") if FDB and put("fdb", "a:b@127.0.0.1:1") else ""), server="127.0.0.1:1")
    state_ = lambda: http(Q, "GET", "/v1/state")[1]; raises_any(Q.connect); until_(lambda: "ServerUnreachable" in str(state_()["problems"]) and (not FDB or "FoundationDBUnavailable" in str(state_()["problems"])), "both are away", 15); t = time.time(); s = state_(); assert time.time() - t < 0.5; eq(s["server_groups"][0]["servers"][0]["up"], False); eq(s["name"], socket.gethostname())


@test()
def memory_within_a_limit():
    """Close to the limit: caches get smaller first, at last there are no new connections, and all comes back."""
    d = direct(db=DB); q(d, "create table lim2 (id int primary key, b longtext)"); q(d, "insert into lim2 select seq, repeat(lpad(seq, 32, 'x'), 30000) from (with recursive s as (select 1 seq union all select seq + 1 from s where seq < 60) select * from s) x" if not MARIADB else "insert into lim2 select seq, repeat(lpad(seq, 32, 'x'), 30000) from seq_1_to_60")
    P = Proxy("limit", 'max_connections = 50\n[memory]\nlimit = "300MB"\n[cache]\nlocal_size = "50%"\n'); show = lambda: http(P, "GET", "/v1/status")[1]; state = lambda: http(P, "GET", "/v1/state")[1]
    until(lambda: show()["memory"].get("limit"), "the limit is known"); m = show()["memory"]; eq(m["limit"], 300 << 20); assert 0 < m["counted"] < 100 << 20, m
    eq(show()["local_cache"]["max_bytes"] >> 20, 150, "50%"); c = P.connect(); fill = lambda n=60: [q(c, f"/* sqlcache: ttl=60s */ select b from lim2 where id = {i}") for i in range(1, n + 1)]; fill(); eq(state()["problems"], [])
    until(lambda: show()["local_cache"]["bytes"] > 50 << 20, "results are kept"); assert 0 <= state()["load"] <= 1; few = state()["load"]
    more = [P.connect() for _ in range(39)]; until(lambda: state()["load"] >= 0.8, "load follows connections"); assert few < 0.8; [x.close() for x in more]
    page = urllib.request.urlopen(f"http://127.0.0.1:{P.admin}/metrics").read().decode(); assert all(re.search(x, page, re.M) for x in ('^funcache_memory_bytes.*kind="limit"} 314572800$', '^funcache_memory_bytes.*kind="counted"} ', "^funcache_load(\\{.*\\})? 0")), [x for x in page.splitlines() if re.match("funcache_(load|memory)", x)]
    # A limit below what the program needs at all. The open connection goes on, with right results.
    conf = open(P.conf).read(); open(P.conf, "w").write(conf.replace('"300MB"', '"6MB"')); P.ctl("reload"); eq(state()["config"]["restart_needed"], [])
    until(lambda: ("MemoryShort", "error") in {(p["code"], p["severity"]) for p in state()["problems"]}, "MemoryShort", 10); raises_any(P.connect); fill(5); until(lambda: show()["local_cache"]["bytes"] < 1 << 20, "the cache is nearly empty", 10)
    open(P.conf, "w").write(conf); P.ctl("reload"); until(lambda: "MemoryShort" not in str(state()["problems"]), "enough again", 30); P.connect().close(); eq(q(c, "select length(b) from lim2 where id = 3"), ((960000,),))
    until(lambda: (fill(), show()["local_cache"]["bytes"] > 40 << 20)[1], "the cache gets larger again", 30)
    for bad, why in (('local_size = "0%"', "%"), ('local_size = "101%"', "%")):
        open(f"{TMP}/limit-bad.toml", "w").write(f'listen = "127.0.0.1:1"\n[backend]\naddress = "127.0.0.1:1"\n[cache]\n{bad}\n'); r = subprocess.run([BIN, "check", "-c", f"{TMP}/limit-bad.toml"], capture_output=True, text=True); assert r.returncode and why in r.stderr, r
    log = open(P.log).read(); assert "no new connections" in log and "at most 300 MB" in log, log[-2000:]


@test()
def version_for_programs():
    v = json.loads(subprocess.run([BIN, "--version", "--json"], capture_output=True, text=True, check=True).stdout); text = subprocess.run([BIN, "--version"], capture_output=True, text=True).stdout
    eq(sorted(v), ["fdb_api", "fdb_client", "protocols", "state", "tree", "version", "wire"]); assert text.startswith(f"funcache {v['version']} (tree {v['tree']})"), text
    eq((v["wire"], v["state"], v["protocols"]), (1, 1, ["mysql", "postgresql", "mongodb"])); assert (v["fdb_api"], v["fdb_client"]) == (None, None) or v["fdb_api"] == 740 and re.match(r"[78]\.\d+\.\d+$", v["fdb_client"]), v


# ---------------------------------------------------------------- two versions together

OLD = os.environ.get("FUNCACHE_OLD")


def update(order):
    """Replace all processes of the last release one by one while clients work, and go back again. Both versions use the state of
    the other, share results, and lose no more than the connections of the proxy that is stopped."""
    r = direct(db=DB); t = f"upd_{order}"; q(r, f"create table {t} (id int primary key, v int)"); q(r, f"insert into {t} values (1, 0)"); p = f"upd{order}"
    conf = f'[fdb]\ncluster_file = "{FDB}"\nprefix = "{p}-{RUN}"\n[shared]\nshare = "always"\n'
    nodes = [Node(p, f"{p}-n{i}", exe=OLD) for i in (1, 2)]; proxies = [Proxy(f"{p}-{x}", conf, exe=OLD) for x in "ab"]; A, B = proxies
    A.ctl("set", "table", f"{DB}.{t}", "--ttl", "1s"); up = lambda P: sum(n["available"] and not n["leaving"] for n in json.loads(P.ctl("status"))["shared_cache"]["nodes"])
    until(lambda: up(A) == up(B) == 2, "both nodes are known", 15); ver = lambda P: json.loads(P.ctl("status"))["version"]; old, n = ver(A), [0]
    changed, stop, busy, wrong, done = [time.time()], threading.Event(), set(), [], [0]; gone = {}
    def client(i):
        rnd = random.Random(i); c = None; P = None
        while not stop.is_set():
            try:
                if c is None: P = rnd.choice([x for x in proxies if x not in busy] or proxies); c = P.connect(read_timeout=10)
                v, = q(c, f"select v from {t} where id = 1")[0]; now = time.time(); done[0] += 1
                # The next value was written more than the time to live ago, and one second for what takes time here.
                if v + 1 < len(changed) and changed[v + 1] < now - 2.0: wrong.append(f"{now - changed[v + 1]:.1f} s old from {P.name}")
                time.sleep(0.002)
            except Exception as e:
                if P not in busy and gone.get(P, 0) + 1 < time.time(): wrong.append(f"{P.name}: {type(e).__name__} {e}")
                c = None; time.sleep(0.02)
    def writer():
        w = direct(db=DB)
        while not stop.is_set(): time.sleep(0.05); changed.append(time.time()); q(w, f"update {t} set v = {len(changed) - 1}")
    work = [threading.Thread(target=client, args=(i,)) for i in range(8)] + [threading.Thread(target=writer)]; [x.start() for x in work]
    def replace(x, exe):
        busy.add(x); x.p.terminate(); x.p.wait(); x.exe = exe; x.start(); gone[x] = time.time(); busy.discard(x)
    def check(what):
        until(lambda: up(A) == up(B) == 2, f"{what}: both nodes are used", 20); n[0] += 1
        for X, Y in ((A, B), (B, A)):
            a, b = X.connect(), Y.connect(); s = lambda i: f"/* sqlcache: ttl=5m, prefetch=off */ select {i}, '{X.name} {n[0]}' from {t}"
            [q(a, s(i)) for i in range(40)]; time.sleep(0.4); h = Y.totals()["hit_shared"]; [q(b, s(i)) for i in range(40)]; eq(Y.totals()["hit_shared"] - h >= 40, True, f"{what}: results of {X.name} are found by {Y.name}")
            X.ctl("set", "user", f"{p}{n[0]}", "--ttl", "7s"); until(lambda: f"{p}{n[0]}" in str(http(Y, "GET", "/v1/rules")[1]), f"{what}: rules of {X.name} are known to {Y.name}", 10)
            X.ctl("unset", "user", f"{p}{n[0]}"); until(lambda: f"{p}{n[0]}" not in str(http(Y, "GET", "/v1/rules")[1]), f"{what}: and removed", 10)
            m = Y.totals()["miss"]; X.ctl("flush", "--all"); time.sleep(0.5); q(b, s(1)); assert Y.totals()["miss"] > m, f"{what}: flush of {X.name} counts for {Y.name}"
            a.close(); b.close()
    check("the last release")
    for x in (nodes + proxies if order == "nodes" else proxies + nodes):
        replace(x, BIN)
        if x in (nodes[0], proxies[0], nodes[1], proxies[1]): check(f"{x.name} is new")
    eq((ver(A) != old, ver(B) != old), (True, True)); owned_rules(A, "k8s:x", {"users": {"kept": {"ttl": "9s"}}}); http(A, "PUT", "/v1/rules/users/nobody", {"ttl": "3s"})
    for x in (proxies + nodes if order == "nodes" else nodes + proxies): replace(x, OLD)
    check("back to the last release"); eq((ver(A), ver(B)), (old, old)); assert "kept" in str(http(A, "GET", "/v1/rules")[1]), "rules of the new version stay"
    stop.set(); [x.join() for x in work]; eq(wrong[:5], [], f"{len(wrong)} problems in {done[0]} queries"); assert done[0] > 2000, done
    for x in nodes + proxies:
        text = open(x.log).read(); bad = [l for l in text.splitlines() if "panicked" in l or "unreadable" in l or "ERROR" in l]; eq(bad[:3], [], x.name)
    [x.p.terminate() for x in nodes + proxies]
    return f"{done[0]} queries, {old}"


if OLD and FDB:
    @test()
    def updated_nodes_first(): return update("nodes")
    @test()
    def updated_proxies_first(): return update("proxies")


# ---------------------------------------------------------------- rules with an owner, and what is left of a server group

def owned_rules(P, owner, want, ok=200, **how):
    args = "".join(f"&{k}={str(v).lower()}" for k, v in how.items()); code, v = http(P, "PUT", f"/v1/rules/owned/{urllib.parse.quote(owner, safe='')}?x=1{args}", want); eq(code, ok, v); return v


@test()
def rules_with_an_owner():
    F = f'[fdb]\ncluster_file = "{FDB}"\nprefix = "owned-{RUN}"\n' if FDB else ""; A = Proxy("owned-a", F); B = Proxy("owned-b", F) if FDB else A; table("own")
    rules = lambda P=A: http(P, "GET", "/v1/rules")[1]; sql = f"select a from own where id = 1"; c = A.connect(); q(c, sql); raw = http(A, "POST", "/v1/explain", {"sql": sql, "database": DB})[1]; id_ = raw["id"]
    want = {"tables": {f"{DB}.OWN": {"ttl": "30s"}}, "users": {"app": {"group": "x"}}, "queries": [{"sql": "select  a from own where id = ?", "database": DB, "ttl": "40s"}], "quota": {"max_connections": 500}}
    r = owned_rules(A, "k8s:shop/rules", want); eq(r["query_ids"], [id_], "the same id with ? and another number of spaces"); eq(sorted(x["rule"] for x in r["changed"]), ["queries/" + id_, "quota", f"tables/{DB}.own", "users/app"])
    again = owned_rules(B, "k8s:shop/rules", want); eq((again["changed"], again["version"]), ([], r["version"]), "nothing to do"); until(lambda: rules(B)["version"] == r["version"], "B knows", 3); eq(len(rules(B)["rules"]["owners"]), 4)
    e = http(A, "POST", "/v1/explain", {"sql": sql, "database": DB, "user": "app"})[1]; eq(e["ttl_ms"], 40000); eq(set(e["owners"].values()), {"k8s:shop/rules"}); eq(len(e["owners"]), 3)
    # Others: refused, by all ways; and with --force until the next time.
    code, err = A.ctl("set", "table", f"{DB}.own", "--ttl", "1s", ok=False); assert code and "This rule is managed by `k8s:shop/rules`. Change it there, or use --force" in err, err
    code, err = A.ctl("unset", "user", "app", ok=False); assert code and "managed by" in err; code, err = A.ctl("set", "query", "--sql", sql, "--database", DB, "--ttl", "1s", ok=False); assert code and "managed by" in err, err
    m = http(A, "POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "set_table_rule", "arguments": {"table": f"{DB}.own", "ttl": "1s"}}})[1]; assert m["result"]["isError"] and "managed by" in str(m), m
    m = http(A, "POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "set_table_rule", "arguments": {"table": f"{DB}.own?force=true", "ttl": "1s", "force": True}}})[1]; assert "no argument" in str(m), m
    A.ctl("set", "--force", "table", f"{DB}.own", "--ttl", "1s"); eq(rules()["rules"]["tables"][f"{DB}.own"]["ttl"], "1s"); r = owned_rules(B, "k8s:shop/rules", want); eq(r["changed"], [{"rule": f"tables/{DB}.own", "was": {"ttl": "1s"}, "now": {"ttl": "30s"}}])
    # Emergencies need no force, and a synchronization does not take them back.
    A.ctl("set", "query", id_, "--blocked", "true", "--message", "not at night"); x = raises_any(lambda: q(c, sql)); assert "not at night" in str(x), x
    eq(owned_rules(B, "k8s:shop/rules", want)["changed"], []); assert raises_any(lambda: q(c, sql)); A.ctl("set", "query", id_, "--blocked", "false", "--message", "default"); q(c, sql); eq(rules()["rules"].get("emergency"), None)
    A.ctl("suspend", "--everyone"); eq(owned_rules(B, "k8s:shop/rules", want)["changed"], []); assert raises_any(A.connect); A.ctl("resume", "--everyone"); A.connect().close()
    owned_rules(A, "k8s:shop/rules", {**want, "quota": {"max_connections": 500, "suspended": True}}); assert raises_any(A.connect); A.ctl("resume", "--everyone"); A.connect().close(); owned_rules(A, "k8s:shop/rules", want); eq(rules()["rules"]["quota"], {"max_connections": 500, "suspended": False}); http(A, "PATCH", "/v1/rules/quota", {"suspended": None})
    # Rules that exist already.
    A.ctl("set", "table", f"{DB}.live", "--ttl", "3s"); more = {**want, "tables": {**want["tables"], f"{DB}.live": {"ttl": "4s"}}}; before = rules()["version"]
    v = owned_rules(A, "k8s:shop/rules", more, ok=409); eq(v["conflicts"], [{"rule": f"tables/{DB}.live", "owner": None}]); eq(rules()["version"], before)
    v = owned_rules(A, "other", {"users": {"app": {"ttl": "1s"}}}, ok=409, take_over=True); eq(v["conflicts"], [{"rule": "users/app", "owner": "k8s:shop/rules"}])
    owned_rules(A, "k8s:shop/rules", more, take_over=True); owned_rules(A, "k8s:shop/rules", want); assert f"{DB}.live" not in rules()["rules"]["tables"], "missing in the set: removed"
    # Two writers notice each other.
    def put(version): r = urllib.request.Request(f"http://127.0.0.1:{A.admin}/v1/rules/users/two", json.dumps({"ttl": "1s"}).encode(), {"If-Match": version, "Content-Type": "application/json"}, method="PUT"); return urllib.request.urlopen(r).status
    tag = urllib.request.urlopen(f"http://127.0.0.1:{A.admin}/v1/rules").headers["etag"]; eq(put(tag), 200)
    try: put(tag); raise Exception("not noticed")
    except urllib.error.HTTPError as e: eq(e.code, 412)
    for bad in ({"queries": [{"ttl": "1s"}]}, {"queries": [{"sql": sql, "id": id_}]}, {"queries": [{"sql": sql, "ttl": "1s"}, {"sql": sql + "0", "ttl": "2s"}]}, {"owners": {}}, {"tables": {"x": {"ttl": "1s"}}}): owned_rules(A, "x", bad, ok=422 if "owners" in bad else 400)
    # Both sides at the same time, over both proxies: nothing is lost.
    stop, errors, n = time.time() + 12, [], [0] * 4
    def sync():
        try:
            while time.time() < stop: n[0] += 1; owned_rules((A, B)[n[0] % 2], "k8s:shop/rules", {**want, "users": {"app": {"ttl": f"{n[0] % 7 + 1}s"}, **({"now": {"ttl": "1s"}} if n[0] % 2 else {})}}); time.sleep(0.03)
        except Exception as e: errors.append(e)
    def live(i):
        try:
            while time.time() < stop:
                n[i] += 1; eq(http((A, B)[(n[i] + i) % 2], "PUT", f"/v1/rules/users/live{i}_{n[i]}", {"ttl": "1s"})[0], 200)
                if n[i] % 3 == 0: eq(http((A, B)[n[i] % 2], "DELETE", f"/v1/rules/users/live{i}_{n[i] - 1}")[0], 200)
                time.sleep(0.05)
        except Exception as e: errors.append(e)
    ts = [threading.Thread(target=f, args=a) for f, a in ((sync, ()), (live, (1,)), (live, (2,)), (live, (3,)))]; [t.start() for t in ts]; [t.join() for t in ts]; assert not errors, errors[0]; owned_rules(A, "k8s:shop/rules", want)
    left = {f"live{i}_{k}" for i in (1, 2, 3) for k in range(1, n[i] + 1) if not (k % 3 == 2 and k < n[i])}; time.sleep(0.5)
    for P in (A, B): r = rules(P)["rules"]; eq(set(r["users"]), left | {"app", "two"}); eq(r["users"]["app"], {"group": "x"}); eq(len(r["owners"]), 4)
    if not FDB:  # In the file, too.
        was = rules()["rules"]; A.p.terminate(); A.p.wait(); A.start(); eq(rules()["rules"], was)
    eq(owned_rules(A, "k8s:shop/rules", {})["ok"], True); assert "owners" not in rules()["rules"]
    return f"{n[0]} synchronizations, {sum(n[1:])} live changes"


@test()
def no_live_rules():
    P = Proxy("noliverules", '[admin]\nlive_rules = "deny"\n'); table("nolive"); c = P.connect(); sql = "select a from nolive where id = 1"; q(c, sql); set_ = lambda *a: P.ctl("set", *a, ok=False)
    for a in (("user", "app", "--ttl", "1s"), ("--force", "table", f"{DB}.nolive", "--ttl", "1s"), ("quota", "--max-connections", "5"), ("query", "--sql", sql, "--ttl", "1s")): code, err = set_(*a); assert code and "live_rules" in err, err
    P.ctl("set", "query", "--sql", sql, "--blocked", "true"); assert raises_any(lambda: q(c, sql)); P.ctl("set", "query", "--sql", sql, "--blocked", "false"); q(c, sql)
    P.ctl("suspend", "app"); assert raises_any(P.connect); P.ctl("resume", "app"); owned_rules(P, "git", {"users": {"app": {"ttl": "9s"}}}); c = P.connect(); P.ctl("flush", "--all"); one(c, "select uuid() from nolive where id = 1")


@test()
def log_for_programs():
    P = Proxy("logjson", '[admin]\ntoken = "t"\nread_token = "r"\n', env={"FUNCACHE_LOG_FORMAT": "json", "FUNCACHE_LOG": "info"})
    lines = lambda: [json.loads(l) for l in open(P.log)]; table("logj")
    for l in lines(): assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", l["time"]) and l["level"] in ("info", "warn", "error") and l["message"], l
    first = lines(); assert any(l.get("server") == f"{HOST}:{PORT}" and l["server_group"] == "default" for l in first), first
    c = P.connect(); q(c, "select a from logj where id = 1"); assert not any(l["level"] == "debug" for l in lines())
    eq(http(P, "GET", "/v1/log", token="r"), (200, {"filter": "info"})); eq(http(P, "PATCH", "/v1/log", {"filter": "debug"}, "r")[0], 403)
    eq(http(P, "PATCH", "/v1/log", {"filter": "a=b=c"}, "t")[0], 400); eq(http(P, "PATCH", "/v1/log", {"filter": "info,funcache=debug"}, "t"), (200, {"filter": "info,funcache=debug"}))
    P.ctl("--token", "t", "suspend", "app")
    want = lambda l: l.get("user") == "app" and l.get("connection") == c.thread_id() and l["server_group"] == "default"
    until(lambda: any(want(l) for l in lines()), "a line about this session", 5)
    eq(json.loads(P.ctl("--token", "t", "log", "warn")), {"filter": "warn"}); P.ctl("--token", "t", "resume", "app"); n = len(lines()); P.connect().close(); time.sleep(0.3); eq(len(lines()), n)
    # Values in queries.
    P.ctl("--token", "t", "log", "info"); tool(P, "set_query_rule", "t", True, id="0" * 16, sql="select a from logj where b = 'secret-4711'"); text = open(P.log).read(); assert "called set_query_rule" in text and "secret-4711" not in text, text[-600:]
    # As text, what is only for programs is left out.
    T = Proxy("logtext"); T.connect().close(); text = open(T.log).read(); assert "default authentication" in text and "server=" not in text and "server_group" not in text, text
    code = subprocess.run([BIN, "serve", "-c", T.conf], env={**os.environ, "FUNCACHE_LOG_FORMAT": "xml"}, capture_output=True, text=True); assert code.returncode and "neither text nor json" in code.stderr, code.stderr


@test()
def admin_interface_with_tls():
    ca, other = certificate("adm-ca"), certificate("adm-ca2"); a, b = certificate("adm-one", ca), certificate("adm-two", ca); d = f"{TMP}/adm"; os.mkdir(d); h = free_port()
    def put(f):
        for x in (".crt", ".key"): shutil.copy(f + x, d + "/new"); os.replace(d + "/new", f"{d}/tls{x}")
    put(a); pair = f'cert = "{d}/tls.crt"\nkey = "{d}/tls.key"\n'
    P = Proxy("admtls", f'[admin]\ntoken = "t"\n[admin.tls]\n{pair}[health]\nlisten = "127.0.0.1:{h}"\nmetrics = true\n[health.tls]\n{pair}')
    def ctl(*args, at=None, ca_=ca): r = subprocess.run([BIN, "--admin", at or f"https://127.0.0.1:{P.admin}", "--token", "t", *(["--ca", ca_ + ".crt"] if ca_ else []), *args], capture_output=True, text=True); return r.returncode, r.stdout or r.stderr
    code, t = ctl("status"); eq(code, 0, t); assert json.loads(t)["totals"]; files = [x[0] for x in re.findall(r'certificate_expires_seconds\{file="([^"]+)"\} (\d+)', get_(P.admin, "metrics", ca, "t"))]; eq(files, [d + "/tls.crt"])
    for how in ({"at": f"127.0.0.1:{P.admin}"}, {"ca_": other}, {"ca_": None}, {"at": f"https://localhost:{P.admin}"}): code, t = ctl("status", **how); assert code and "totals" not in t, (how, t)
    eq(get_(h, "livez", ca), '{"alive":true}'); assert "funcache_answers_total" in get_(h, "metrics", ca); eq(plain(f"http://127.0.0.1:{h}/livez"), None)
    # Someone who connects and says nothing stops nobody.
    idle = [socket.create_connection(("127.0.0.1", p)) for p in (P.admin, h) for _ in range(5)]; eq(ctl("status")[0], 0); [s.close() for s in idle]
    cn = lambda p: ssl.get_server_certificate(("127.0.0.1", p)); one_ = open(a + ".crt").read(); two = open(b + ".crt").read(); eq([cn(P.admin).split(), cn(h).split()], [one_.split()] * 2)
    put(b); until(lambda: [cn(P.admin).split(), cn(h).split()] == [two.split()] * 2, "the new certificate at both", 6); eq(ctl("status")[0], 0)
    # An assistant that runs as a program.
    m = subprocess.run([BIN, "--admin", f"https://127.0.0.1:{P.admin}", "--token", "t", "--ca", ca + ".crt", "mcp"], input='{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"overview","arguments":{}}}\n', capture_output=True, text=True); assert '"isError":false' in m.stdout, m
    # Without, after a reload.
    conf = open(P.conf).read(); open(P.conf, "w").write(conf.replace("[admin.tls]\n" + pair, "")); eq(ctl("reload")[0], 0); eq(ctl("status", at=f"127.0.0.1:{P.admin}")[0], 0)


def plain(url):
    try: return urllib.request.urlopen(url, timeout=3).read()
    except (OSError, http_client.HTTPException): return None


def get_(port, path, ca, token=None):
    r = urllib.request.Request(f"https://127.0.0.1:{port}/{path}", headers={"Authorization": f"Bearer {token}"} if token else {})
    with urllib.request.urlopen(r, timeout=5, context=ssl.create_default_context(cafile=ca + ".crt")) as f: return f.read().decode()


@test()
def connections_of_some_age():
    P = Proxy("aged", "connection_max_age = \"3s\"\n"); q(direct(db=DB), "create table agd (id int primary key, b varchar(9))"); 
    for _ in range(5):  # On a slow machine, they may be old before all are there.
        t0 = time.time(); cs = [P.connect() for _ in range(40)]; tx, temp, lock = P.connect(), P.connect(), P.connect()
        try: ids = {one(c, "select connection_id()") for c in cs + [tx, temp, lock]}
        except pymysql.err.MySQLError: continue
        if time.time() < t0 + 1.5: break
    q(tx, "begin"); q(tx, "insert into agd values (1, 'x')"); q(temp, "create temporary table agt (a int)"); q(lock, "select get_lock('aged', 1)")
    def gone(c):
        try: q(c, "select 1"); return None
        except pymysql.err.MySQLError as e: return e
    # One that is in a long query at that time, and then has something to lose.
    slow = P.connect(); th = threading.Thread(target=lambda: q(slow, "create temporary table agslow select sleep(4) s")); th.start()
    r = direct(); here = lambda: len(ids & {x for x, in q(r, "select id from information_schema.processlist")})
    time.sleep(max(0, t0 + 2.3 - time.time())); k = here(); assert k == 43 or time.time() > t0 + 2.65, k; n = []
    opened = time.time()
    while here() > 3 and time.time() < opened + 6: n.append(here()); time.sleep(0.05)
    n.append(here())
    assert n[-1] == 3 and len(set(n)) > 2, n
    e = gone(cs[0]); assert e.args[0] in ((2006, 2013) if MARIADB else (2006, 2013, 4031)), e; assert "connection_max_age" in str(e) or MARIADB or e.args[0] != 4031, e
    th.join(); eq(q(slow, "select count(*) from agslow"), ((1,),)); eq(q(temp, "select count(*) from agt"), ((0,),)); eq(one(lock, "select release_lock('aged')"), 1)
    q(tx, "commit"); eq(one(direct(db=DB), "select b from agd where id = 1"), "x"); until(lambda: here() == 2, "the one with the transaction", 2); assert gone(tx)
    temp._execute_command(0x1f, b""); temp._read_ok_packet(); until(lambda: here() == 1, "nothing to lose any more", 3); assert gone(temp)
    # Off again, without a restart.
    conf = open(P.conf).read(); open(P.conf, "w").write(conf.replace('"3s"', '"0s"')); P.ctl("reload"); c = P.connect(); time.sleep(3.8); eq(one(c, "select 1"), 1)


@test()
def foundationdb_with_tls():
    if not (FDB and shutil.which("fdbserver")): return "no fdbserver here"
    ca, other = certificate("fdb-ca"), certificate("fdb-ca2"); a = certificate("fdb-one", ca); x = certificate("fdb-x", other); d = f"{TMP}/fdbtls"; os.makedirs(d + "/data"); p = free_port(); f = d + "/fdb.cluster"
    open(f, "w").write(f"tls:tls@127.0.0.1:{p}:tls\n"); tls = lambda c, by: {"FDB_TLS_CERTIFICATE_FILE": c + ".crt", "FDB_TLS_KEY_FILE": c + ".key", "FDB_TLS_CA_FILE": by + ".crt"}
    server = subprocess.Popen(["fdbserver", "-p", f"127.0.0.1:{p}:tls", "-C", f, "-d", d + "/data", "-L", d, "-m", "2GiB", "--cache-memory", "128MiB"], env={**os.environ, **tls(a, ca)}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        r = subprocess.run(["fdbcli", "-C", f, "--timeout", "30", "--exec", "configure new single memory"], env={**os.environ, **tls(a, ca)}, capture_output=True, text=True); assert "created" in r.stdout, r
        conf = f'[fdb]\ncluster_file = "{f}"\nprefix = "tls"\n'; status = lambda P: json.loads(P.ctl("state"))["foundationdb"]["available"]
        N = Proxy("fdbtls", conf + f'[node]\nlisten = "127.0.0.1:{free_port()}"\nsize = "32MB"\n', env={**tls(a, ca), "FDB_TLS_VERIFY_PEERS": "I.CN=fdb-ca"}); until(lambda: status(N), "FoundationDB", 15)
        N.ctl("set", "user", "app", "--ttl", "7s"); assert '"app"' in N.ctl("rules"); assert 'certificate_expires_seconds{file="%s.crt"}' % a in urllib.request.urlopen(f"http://127.0.0.1:{N.admin}/metrics").read().decode()
        # Somebody else's certificate, and none.
        bad = [Proxy("fdbtls1", conf, env=tls(x, other)), Proxy("fdbtls2", conf, env={**tls(a, ca), "FDB_TLS_VERIFY_PEERS": "I.CN=another"})]; time.sleep(4); eq([status(b) for b in bad], [False, False]); eq(status(N), True)
    finally: server.kill(); server.wait()


@test("fdb1")
def what_is_left_of_a_server_group(_):
    """A new tenant with the name of a former one gets neither its rules nor its results."""
    F = f'[fdb]\ncluster_file = "{FDB}"\nprefix = "purge-{RUN}"\n'; n = Node("purge", "purge-node"); table("remains"); cli = lambda *a: subprocess.run([BIN, *a], capture_output=True, text=True)
    start = lambda name, group: Proxy(name, f'cluster = "{group}"\n' + F + '[shared]\nshare = "always"\n'); sql = "select a from remains where id = 1"
    old, other = start("purge-old", "shop"), start("purge-other", "shop-2"); [until(lambda: json.loads(P.ctl("status"))["shared_cache"]["available"], "node", 10) for P in (old, other)]
    old.ctl("set", "table", f"{DB}.remains", "--ttl", "10m"); owned_rules(old, "git", {"users": {"app": {"group": "all"}}}); other.ctl("set", "user", "app", "--ttl", "7s"); c = old.connect(); v = one(c, sql); q(direct(db=DB), "update remains set a = 'new' where id = 1"); eq(one(c, sql), v)
    until(lambda: sum(x["bytes"] for x in json.loads(old.ctl("status"))["shared_cache"]["nodes"]) > 0, "stored at the node", 5); saved = old.ctl("export"); eq(list(json.loads(saved)["server_groups"]), ["shop"])
    purge = lambda P, g: P.ctl("-g", g, "purge", ok=False)
    for P, g in ((old, "shop"), (other, "shop")): code, err = purge(P, g); assert code and "in use" in err, err
    r = cli("-g", "shop", "purge", "--cluster-file", FDB, "--prefix", f"purge-{RUN}"); assert r.returncode and "in use" in r.stderr, r
    old.p.terminate(); old.p.wait(); eq(other.ctl("-g", "shop", "purge").strip(), "removed")
    new = start("purge-new", "shop"); eq(json.loads(new.ctl("rules"))["rules"], {"users": {}, "tables": {}, "queries": {}}); until(lambda: json.loads(new.ctl("status"))["shared_cache"]["available"], "node", 10)
    eq(other.ctl("rules").count("7s"), 1, "its neighbour keeps everything"); new.ctl("set", "table", f"{DB}.remains", "--ttl", "10m"); new.ctl("set", "user", "app", "--group", "all"); eq(one(new.connect(), sql), "new", "not the result of the former one")
    # Take the rules back from the file; also to a group with another name, and without a proxy.
    f = f"{TMP}/rules.json"; open(f, "w").write(saved); r = json.loads(new.ctl("import", f)); eq([x["rule"] for x in r["changed"]["shop"]], []); eq(json.loads(new.ctl("export")), json.loads(saved)); eq(json.loads(new.ctl("import", f))["changed"]["shop"], [])
    other.ctl("import", f); eq(json.loads(other.ctl("rules"))["rules"], json.loads(saved)["server_groups"]["shop"]["rules"]); r = cli("export", "--cluster-file", FDB, "--prefix", f"purge-{RUN}"); eq(set(json.loads(r.stdout)["server_groups"]), {"shop", "shop-2"}, r.stderr)
    everything = lambda: cli("purge", "--everything", "--cluster-file", FDB, "--prefix", f"purge-{RUN}"); assert "in use" in everything().stderr
    for p in (new.p, other.p): p.terminate(); p.wait()
    assert "a cache node runs" in everything().stderr; n.p.terminate(); n.p.wait(); eq((everything().stdout, everything().stdout), ("removed\n", "there was nothing\n"))


def main():
    pat = sys.argv[1] if len(sys.argv) > 1 else ""
    todo = [t for t in tests if re.search(pat, t[0].__name__) and (FDB or not any(n.startswith(("fdb", "victim", "tiny", "stall", "users", "rates", "load", "inv1", "inv3", "byw1", "auto", "one", "many", "roll")) for n in t[1]))]
    r = direct()
    q(r, "set global max_connections=1000"); q(r, "set global max_allowed_packet=64*1024*1024")
    for (d,) in q(r, f"show databases like '{DB}%'"):
        q(r, f"drop database {d}")
    q(r, f"create database {DB}")
    for (u,) in q(r, "select distinct user from mysql.user where host='%' and user not in ('root', '', 'PUBLIC')"):
        q(r, f"drop user '{u}'@'%'")
    # Not during the tests: a new function may change what any view returns, so all results end.
    for f, t in (("mir_f", "mir_log values (1)"), ("mirt_f", "mirt values (77, 'f')")):
        q(r, f"create function {DB}.{f}() returns int deterministic modifies sql data begin insert into {DB}.{t}; return 7; end")
    user("app"); user("prefetcher"); user("binlog"); user("nobinlog")
    q(r, f"grant select, show view, replication slave, {'binlog monitor' if MARIADB else 'replication client'} on *.* to binlog@'%'")
    q(r, "revoke all privileges, grant option from nobinlog@'%'")
    need = {n for _, ns in todo for n in ns}
    if any("cluster_file" in CONFIGS.get(n, "") for n in need): Node("fctest", "node-a"); Node("fctest", "node-b", size="32MB")
    list(cf.ThreadPoolExecutor(4).map(lambda n: Proxy(n, CONFIGS[n]), need))
    bad = []

    def go(t):
        f, ns = t
        t0 = time.time()
        try:
            note = f(*(procs[n] for n in ns))
            print(f"ok    {f.__name__} {time.time() - t0:.1f}s {note or ''}", flush=True)
        except BaseException:
            bad.append(f.__name__)
            at = [x.lineno for x in traceback.extract_tb(sys.exc_info()[2]) if x.filename.endswith("run.py")]
            print(f"FAIL  {f.__name__}, lines {at}\n" + "".join(traceback.format_exc().splitlines(True)[-7:]), flush=True)

    # Tests that measure time run by themselves; the rest use separate tables and users, so they can overlap.
    timed = [t for t in todo if re.search("prefetch|coalesc|crash|stalled|not_cacheable|draining|replaced", t[0].__name__)]
    # These need tables whose definitions stay as they are.
    still = [t for t in todo if "by_key" in t[0].__name__]
    list(map(go, still))
    with cf.ThreadPoolExecutor(6) as ex:
        list(ex.map(go, [t for t in todo if t not in timed + still]))
    with cf.ThreadPoolExecutor(2) as ex:
        list(ex.map(go, timed))
    for p in procs.values():
        p.p.terminate()
        p.p.wait()
        if "panicked" in open(p.log).read():
            bad.append(f"panic in {p.name}")
    bad += [f"panic in {n.name}" for n in Node.all if "panicked" in open(n.log).read()]
    print(f"{len(todo) - len(bad)} of {len(todo)} passed" + (f"; failed: {bad}; logs in {TMP}" if bad else ""))
    if not bad:
        shutil.rmtree(TMP)
    sys.exit(bool(bad))


if __name__ == "__main__":
    try:
        main()
    finally:
        # Also after an error, such as a proxy that does not start.
        for p in procs.values():
            if p.p.poll() is None:
                p.p.kill()
        for n in Node.all:
            n.p.kill()
        for p in extra_procs:
            p.kill()
