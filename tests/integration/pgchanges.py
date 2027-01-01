#!/usr/bin/env python3
"""Following changes of PostgreSQL: a result must end when its data or a definition changes, and must not end otherwise.

  pgchanges.py [IMAGE] [TEST...]    needs Docker, psycopg and target/debug/funcache (or FUNCACHE=...)

The server listens on 127.0.0.1 only and has random passwords."""
import atexit, json, os, re, secrets, socket, subprocess, sys, tempfile, threading, time, traceback, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor
import psycopg

args = sys.argv[1:]
IMAGE = args.pop(0) if args and ":" in args[0] else "postgres:18"
VERSION = int(re.search(r":(\d+)", IMAGE).group(1))
PW, TMP = "pw" + secrets.token_hex(8), tempfile.mkdtemp()
NAME = f"fcpgchanges{VERSION}-{os.getpid()}"
FDB, procs = os.environ.get("FDB_CLUSTER_FILE"), []


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


@atexit.register
def stop():
    [p.kill() for p in procs]
    subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)


DB = port()
with open(os.open(f"{TMP}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: f.write(f"POSTGRES_PASSWORD={PW}\nPOSTGRES_HOST_AUTH_METHOD=password\n")
subprocess.run(["docker", "run", "-d", "--name", NAME, "--network", "host", "--env-file", f"{TMP}/env", IMAGE, "-c", "listen_addresses=127.0.0.1", "-c", f"port={DB}",
                "-c", "wal_level=logical", "-c", "max_prepared_transactions=5", "-c", "fsync=off"], check=True, capture_output=True)


def connect(p=DB, user="app", dbname="shop", **o):
    return psycopg.connect(host="127.0.0.1", port=p, user=user, password=PW, dbname=dbname, sslmode="disable", connect_timeout=10, autocommit=True, **o)
def admin(dbname="shop"): return connect(user="postgres", dbname=dbname)
def wait(f, seconds, what, pause=0.02):
    end = time.time() + seconds
    while time.time() < end:
        if x := f(): return x
        time.sleep(pause)
    raise AssertionError(what() if callable(what) else what)


for i in range(120):
    try: A = admin("postgres"); break
    except psycopg.OperationalError as e: err = e; time.sleep(0.25)
else: sys.exit(f"the server does not start: {err}")
A.execute("create database shop"); A.execute("create database other")
A.execute(f"create role app login password '{PW}'; create role follower login replication password '{PW}'")
for d in ("shop", "other"):
    with admin(d) as c: c.execute("grant all on schema public to public; alter default privileges grant all on tables to public; alter default privileges grant all on schemas to public")


class Proxy:
    def __init__(self, name, extra="", more="", ready=True):
        self.name, self.port, self.admin = name, port(), port()
        f = f"{TMP}/{name}"
        open(f + ".toml", "w").write(f'protocol = "postgresql"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = "127.0.0.1:{DB}"\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\n'
                                     f'[invalidation]\nenabled = true\nuser = "follower"\npassword = "{PW}"\n{extra}\n{more}')
        self.log = f + ".log"
        self.p = subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT)
        procs.append(self.p)
        def up():
            try: socket.create_connection(("127.0.0.1", self.admin), 1).close(); return True
            except OSError: pass
        wait(up, 10, lambda: "FunCache does not start: " + open(self.log).read())
        if ready: self.ready(); time.sleep(1.3)  # What was announced again at the start is over.
    def ready(self, n=None):
        def ok():
            s = self.state(); return s["working"] and not s["databases_not_followed"] and (n is None or len(s["databases_followed"]) == n)
        wait(ok, 15, lambda: f"not followed: {self.state()} {open(self.log).read()[-2000:]}")
    def http(self, path): return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.admin}{path}", timeout=10).read())
    def state(self): return self.http("/v1/changes")[0]
    def connect(self, user="app", **o): return connect(self.port, user, **o)


def one(c, q): return c.execute(q).fetchone()[0]


class Watch:
    """A result that says when it was made."""
    def __init__(self, X, what, how="ttl=1h", dbname="shop", expr="", setup=""):
        self.c = X.connect(dbname=dbname, prepare_threshold=None); self.what = what
        if setup: self.c.execute(setup)
        self.q = f"/* sqlcache: {how}, prefetch=off */ select gen_random_uuid()::text{expr} from {what} limit 1"
        # Everything it is about is known, and announced.
        def same():
            a = self.now(); time.sleep(0.15); return a == self.now() and a
        self.last = wait(same, 8, f"{what}: not cached")
    def now(self): return (self.c.execute(self.q).fetchone() or ["no rows"])[0]
    def ends(self, seconds, why, pause=0.02):
        t = time.time()
        def new(): x = self.now(); return x != self.last and x
        self.last = wait(new, seconds, pause=pause, what= f"{self.what}: still the old result {seconds} s after: {why}"); return time.time() - t
    def stays(self, seconds, why):
        end = time.time() + seconds
        while time.time() < end:
            if self.now() != self.last: raise AssertionError(f"{self.what}: ended by: {why}")
            time.sleep(0.05)


ROWS, DDL = 2, 4  # seconds
tests, alone = [], []
def test(f): tests.append(f); return f
def quiet(f): alone.append(f); return f


@quiet
def nothing_else_ends(X):
    with admin() as a, admin("other") as o:
        a.execute("create table st(id int primary key, a int); insert into st select i, i from generate_series(1, 100) i; create table st2(id int primary key, a int); create view st_v as select * from st2")
        o.execute("create table st(id int primary key, a int); insert into st values (1, 1)")
        time.sleep(1.5); w = Watch(X, "st"); f = Watch(X, "st, st_v right join (values (1)) x(i) on true")
        for q in ("insert into st2 values (1, 1)", "analyze st", "vacuum st", "begin; insert into st values (1000, 1); rollback", "create temp table tt(a int); insert into tt values (1)", "create table st3(a int); drop table st3",
                  "select count(*) from st", "delete from st where false", "create index on st2(a)"):
            for s in q.split("; "): a.execute(s)
            w.stays(0.1, q)
        o.execute("update st set a = 2"); w.stays(1.2, "another database"); f.ends(0.1, "its other table")
        # The other way round, and names in capitals.
        w.stays(0, "")
        a.execute("insert into st values (1001, 1)"); took = w.ends(ROWS, "insert"); assert took < 1, took


@quiet
def own_writes_and_delay(X):
    with admin() as a, X.connect() as c:
        a.execute("create table dl(id int primary key, a int); insert into dl values (1, 0)"); time.sleep(1.5)
        r, q = [], "/* sqlcache: ttl=1h */ select a from dl"
        for i in range(1, 101):
            one(c, q); a.execute("update dl set a = %s", [i]); t = time.time()
            wait(lambda: one(c, q) == i, ROWS, "update not seen", 0.001); r.append(time.time() - t)
        r.sort(); print(f"    delay after a commit: median {r[50] * 1000:.0f} ms, 95%: {r[95] * 1000:.0f} ms, worst {r[-1] * 1000:.0f} ms"); assert r[50] < 0.2, r


@quiet
def rows_by_key(X):
    """A change of one row ends only results about this row."""
    with admin() as a, X.connect(prepare_threshold=None) as c, X.connect() as p:
        kept = [0]; n = iter(range(10000)); wide = "j jsonb, d numeric(20,7), \"o]d: 'd\" text, ar int[], by bytea, ts timestamptz, b bit(5), bo bool, nu int, "
        vals = "'{\"a\": \"x'' new-tuple: id[integer]:9\"}', -1.5, 'it''s id[integer]:9 \"x\"', '{1,2}', '\\xff', now(), b'10101', true, null, "
        def ask(t, cond): return f"/* sqlcache: ttl=1h, prefetch=off */ select count(*), max(v), gen_random_uuid()::text from {t} where {cond}"
        def last(s): return (c.execute(s) if isinstance(s, str) else p.execute(s[0], s[1:], prepare=True, binary=True)).fetchone()[2]
        def go(what, change, ends, stays):
            for s in ends + stays: wait(lambda: last(s) == last(s), 8, f"{what}: not cached: {s}")
            old = {str(s): last(s) for s in ends + stays}
            for q in (change if isinstance(change, list) else [change]): a.execute(q.replace("?", str(next(n))))
            for s in ends: wait(lambda: last(s) != old[str(s)], ROWS, f"{what}: still the old result: {s}")
            time.sleep(0.1); lost = [s for s in stays if last(s) != old[str(s)]]; assert not lost, f"{what}: ended too: {lost}"; kept[0] += len(stays)
        u, w = "0ab11a22-0000-4000-8000-0000000000ff", "0ab11a22-0000-4000-8000-0000000000fe"; tables = []
        for name, cols, pre, x, y, forms in (
            ("int", "id int primary key", "", "5", "-6", ["id = '5'::int", "(id=5) and v>=0", "id = any('{5,99}')", "id in (5,99)", 'public.rk_int."id" = 5', ("id = %s", 5), ("id = any(%s)", [5, 99]), ("v >= %s and id = %s", 0, 5)]),
            ("big", "id bigint primary key", "", "9223372036854775807", "-1", [("id = %s", 9223372036854775807)]),
            ("text", "id text primary key", "", "'it''s'", "'other'", [("id = %s", "it's")]),
            ("uuid", "id uuid primary key", "", f"'{u}'", f"'{w}'", [f"id = '{u.upper()}'", ("id = %s", uuid.UUID(u))]),
            ("two", "x int, id varchar(9), primary key (id, x)", "3, ", "'a'", "'b'", ["id='a' and x=3"]),
            ("wide", wide + "id smallint primary key", vals, "5", "-7", []),
        ):
            t = f"rk_{name}"; a.execute(f"create table {t} ({cols}, v int)"); a.execute(f"insert into {t} values ({pre}{x}, 0), ({pre}{y}, 0)"); tables.append((t, pre, x, y, forms))
        a.execute("create table rk_part (id int, v int, primary key (id)) partition by range (id); create table rk_p1 partition of rk_part for values from (0) to (100); create table rk_p2 partition of rk_part for values from (100) to (200); insert into rk_part values (1, 0), (2, 0), (150, 0)")
        a.execute("create table rk_full (id int primary key, t text, v int); alter table rk_full replica identity full; insert into rk_full values (1, 'x new-tuple: id[integer]:7', 0), (2, 'b', 0)")
        a.execute("create table rk_none (id int primary key, v int); alter table rk_none replica identity nothing; insert into rk_none values (1, 0), (2, 0)")
        time.sleep(1.5)
        for t, pre, x, y, forms in tables:
            f = [ask(t, f"id={x}")] + [ask(t, s) if isinstance(s, str) else (ask(t, s[0]), *s[1:]) for s in forms]; g, whole = ask(t, f"id={y}"), ask(t, "v>=0")
            go(f"{t} update", f"update {t} set v=? where id={x}", f + [whole], [g]); go(f"{t} update", f"update {t} set v=? where id={y}", [g, whole], f)
            go(f"{t} delete", f"delete from {t} where id={y}", [g], f); go(f"{t} insert", f"insert into {t} values ({pre}{y}, 0)", [g], f)
        t = "rk_int"; f, g, h = (ask(t, f"id={i}") for i in (5, 77, -6))
        go("another key", f"update {t} set id=77 where id=5", [f, g], [h]); go("and back", f"update {t} set id=5 where id=77", [f, g], [h])
        go("transaction", ["begin", f"update {t} set v=? where id=5", f"insert into {t} values (1000, 1)", "savepoint x", f"update {t} set v=? where id=-6", "rollback to x", "commit"], [f], [g, h])
        go("many", f"insert into {t} select i, 0 from generate_series(2000, 15000) i", [f, ask(t, "id=3000")], [])
        go("truncate", f"truncate {t}", [f, h], [])
        f, g, h = (ask("rk_part", f"id={i}") for i in (1, 2, 150)); q = ask("rk_p1", "id=1")
        go("partition", "update rk_part set v=? where id=1", [f, q], [g, h]); go("to another partition", "update rk_part set id=151 where id=150", [h, ask("rk_part", "id=151")], [f, g, q])
        f, g, h = (ask("rk_full", f"id={i}") for i in (1, 2, 7)); go("full", "update rk_full set v=? where id=1", [f], [g, h]); go("full, another key", "update rk_full set id=7 where id=1", [f, h], [g])
        # The WAL does not have the old key: all may have changed.
        f, g = (ask("rk_none", f"id={i}") for i in (1, 2)); go("nothing", "update rk_none set id=3 where id=1", [f, g], [])
        a.execute("alter table rk_none replica identity default"); time.sleep(1.5); go("default again", "update rk_none set v=? where id=3", [ask("rk_none", "id=3")], [g])
        # Without the primary key, too.
        a.execute("alter table rk_none drop constraint rk_none_pkey"); time.sleep(1.5); go("no key", "update rk_none set id=4 where id=3", [ask("rk_none", "id=3"), g], [])
        print(f"    {kept[0]} results kept")


@quiet
def never_older_than_the_change(X):
    """Clients read all the time while others write. What starts 500 ms after a commit must see it."""
    with admin() as a:
        a.execute("create table race(id int primary key, a int); insert into race select i, 0 from generate_series(1, 4) i"); time.sleep(1.5)
        end, done, bad, reads = time.time() + 6, [(0, 0)], [], [0]
        def read(_):
            with X.connect() as c:
                while time.time() < end:
                    t = time.time() - 0.5; want = max(v for w, v in list(done)[-400:] if w < t) if done[0][0] < t else 0
                    got = one(c, "/* sqlcache: ttl=1h */ select min(a) from race"); reads[0] += 1
                    if got < want: bad.append((got, want))
        def write():
            i = 0
            while time.time() < end: i += 1; a.execute("update race set a = %s", [i]); done.append((time.time(), i)); time.sleep(0.004)
        t = threading.Thread(target=write); t.start()
        with ThreadPoolExecutor(6) as x: list(x.map(read, range(6)))
        t.join(); print(f"    {reads[0]} reads, {len(done)} writes"); assert not bad, bad[:5]


@test
def kinds_of_writes(X):
    with admin() as a:
        a.execute("create table w1(id int primary key, a int, t text); insert into w1 select i, i, repeat('x', 100) from generate_series(1, 10) i; create table w2(like w1); create table nokey(a int); insert into nokey values (1)")
        w = Watch(X, "w1")
        for q in ("update w1 set a = 5 where id = 1", "delete from w1 where id = 2", "insert into w1 values (20, 1)", "with x as (insert into w1 values (21, 1) returning *) select * from x",
                  "do $$ begin insert into w1 values (22, 1); end $$", "insert into w1 select i, i, md5(i::text) from generate_series(100, 5000) i"):
            a.execute(q); w.ends(ROWS, q)
        a.execute("insert into w1 values (30, 1, (select string_agg(md5(i::text), '') from generate_series(1, 30000) i))"); w.ends(ROWS, "a long row")
        with a.cursor().copy("copy w1 from stdin") as c: c.write("40\t1\tx\n")
        w.ends(ROWS, "copy")
        with a.transaction():
            a.execute("insert into w1 values (50, 1)")
            with a.transaction(): a.execute("insert into w2 values (50, 1)")
        w.ends(ROWS, "transaction with savepoint")
        a.execute("begin"); a.execute("insert into w1 values (51, 1)"); a.execute("prepare transaction 'p'"); a.execute("commit prepared 'p'"); w.ends(ROWS, "commit prepared")
        a.execute("truncate w2, w1"); time.sleep(0.5); a.execute("insert into w1 values (1, 1)"); w.ends(ROWS, "truncate")
        # Without a key, and nothing about the table was changed for us.
        n = Watch(X, "nokey"); a.execute("update nokey set a = 2"); n.ends(ROWS, "no key"); a.execute("delete from nokey where a = 3"); a.execute("insert into nokey values (1)"); n.ends(ROWS, "no key")


@test
def names(X):
    with admin() as a:
        a.execute('create schema "Big"; create table "Big"."Odd.Name"(a int); insert into "Big"."Odd.Name" values (1); create table "a""b, c: d"(a int); insert into "a""b, c: d" values (1); create table "Ünï"(a int); insert into "Ünï" values (1)')
        for t in ('"Big"."Odd.Name"', '"a""b, c: d"', '"Ünï"'):
            w = Watch(X, t); a.execute(f"update {t} set a = 2"); w.ends(ROWS, "update")
        a.execute("create schema later; create table shadow(a int); insert into shadow values (1); grant usage on schema later to public")
        w = Watch(X, "shadow", setup="set search_path = later, public")
        a.execute("create table later.shadow(a int); insert into later.shadow values (1)"); w.ends(DDL, "a table earlier in the search path")
        a.execute("update later.shadow set a = 2"); w.ends(ROWS, "its change")


@test
def reach(X):
    """What changes with a table."""
    with admin() as a:
        a.execute("create table par(id int primary key); create table chi(id int primary key, p int references par on delete cascade on update cascade); insert into par select generate_series(1, 9); insert into chi select i, i from generate_series(1, 9) i")
        a.execute("create view v1 as select * from chi; create view v2 as select * from v1; create materialized view mv as select * from chi; create unique index on mv(id); create view v3 as select * from mv")
        a.execute("create table pt(a int, b int) partition by list (a); create table pt1 partition of pt for values in (1); create table pt2 partition of pt for values in (2) partition by list (b); create table pt21 partition of pt2 for values in (1); insert into pt values (1, 1), (2, 1)")
        a.execute("create table base(a int); create table kid() inherits (base); insert into base values (1); insert into kid values (2)")
        a.execute("create table log(a int); insert into log values (0); create function tr() returns trigger language plpgsql as $$ begin insert into log values (1); return null; end $$; create trigger tr after update on par for each statement execute function tr()")
        time.sleep(2.5)
        W = {n: Watch(X, n) for n in ("chi", "v2", "mv", "v3", "pt", "pt2", "pt1", "base", "kid", "log")}
        def go(q, end, s=ROWS):
            a.execute(q); [W[n].ends(s, q) for n in end]
        go("delete from par where id = 1", ("chi", "v2")); go("update par set id = 100 where id = 2", ("chi", "v2", "log"))
        go("refresh materialized view mv", ("mv", "v3"), s=DDL); a.execute("insert into chi values (50, null)"); go("refresh materialized view concurrently mv", ("mv", "v3"), s=DDL)
        go("insert into pt values (2, 1)", ("pt", "pt2")); go("insert into pt1 values (1, 1)", ("pt", "pt1")); go("insert into kid values (1)", ("base", "kid"))
        go("create table pt3 partition of pt for values in (3)", ("pt",), s=DDL); go("insert into pt3 values (3, 1)", ("pt",)); go("alter table pt detach partition pt3", ("pt",), s=DDL)
        # Parts that come and go before FunCache looks at the catalog.
        a.execute("create table ab(a int) partition by list (a); create table ab1 partition of ab for values in (1); create view abv as select * from ab; insert into ab values (1); create table ab2 (a int); insert into ab2 values (2), (2)")
        for i, q in enumerate(("create table ab3 partition of ab for values in (3)|insert into ab3 values (3)|alter table ab detach partition ab3", "create table ab4 partition of ab for values in (4)|insert into ab4 values (4)|drop table ab4", "alter table ab attach partition ab2 for values in (2)||alter table ab detach partition ab2")):
            time.sleep(1.2); n = "select /* sqlcache: ttl=1h, prefetch=off */ count(*)::text from "; on = X.connect(prepare_threshold=None); steps = q.split("|")
            wait(lambda: one(on, n + "ab") == "1", DDL, "the start"); a.execute(steps[0]); steps[1] and a.execute(steps[1])
            seen = X.connect(); [seen.execute(f"select /* sqlcache: ttl=1h, refresh */ count(*)::text from {t}") for t in ("ab", "abv")]; a.execute(steps[2])
            for t in ("ab", "abv"): wait(lambda: one(on, n + t) == "1", DDL, lambda: f"{t}: still has the rows of a part that is gone: {steps}")
        go("truncate par cascade; insert into par values (1); insert into chi values (1, 1)", ("chi", "v2"))


@test
def definitions(X):
    with admin() as a:
        a.execute("create table d1(id int primary key, a varchar(10)); insert into d1 values (1, 'x'); create table d0(a int); insert into d0 values (1); create view dv as select a from d1; create type mood as enum ('sad', 'ok'); create table dm(a mood); insert into dm values ('ok')")
        a.execute("create function df() returns bigint language sql stable as 'select count(*) from d1'; create view dfv as select df() a")
        time.sleep(2.5); w, v, e = Watch(X, "d1"), Watch(X, "dv"), Watch(X, "dm"); f, s = Watch(X, "d0", expr=", df()"), Watch(X, "dfv")
        a.execute("insert into d1 values (2)"); f.ends(ROWS, "a table read by a function"); s.ends(ROWS, "a table read by a function in a view"); w.ends(ROWS, "")
        for q in ("alter table d1 add b int default 7", "alter table d1 rename b to c", "alter table d1 alter c type bigint", "alter table d1 drop c"):
            a.execute(q); w.ends(DDL, q)
        with a.transaction(): a.execute("alter table d1 rename a to z"); a.execute("insert into d1 values (3)")
        w.ends(DDL, "rows and a definition")
        a.execute("create or replace view dv as select 'new'::varchar(10) a from d1"); v.ends(DDL, "create or replace view"); a.execute("insert into d1 values (4)"); v.ends(ROWS, "its table")
        a.execute("alter type mood rename value 'ok' to 'fine'"); e.ends(DDL, "enum")
        a.execute("create or replace function df() returns bigint language sql stable as 'select 5::bigint'"); f.ends(DDL, "function")
        a.execute("revoke all on d1 from public")
        def refused():
            try: w.now()
            except psycopg.errors.InsufficientPrivilege: return True
        wait(refused, DDL, "revoke")


@test
def row_security(X):
    with admin() as a:
        a.execute("create table acl(who text); create table sec(id int); insert into sec values (1), (2); alter table sec enable row level security; create policy p on sec using (exists (select 1 from acl where who = current_user)); insert into acl values ('app'), ('x')")
        time.sleep(2.5); w = Watch(X, "sec")
        a.execute("delete from acl where who = 'x'"); w.ends(ROWS, "a table read by a policy"); a.execute("drop policy p on sec"); w.ends(DDL, "drop policy")


@quiet
def lost_membership(X):
    """Results end for members who lose a role, and for nobody else."""
    with admin() as a:
        a.execute(f"create table rt(a int); insert into rt values (1); revoke all on rt from public; create role grp; create role sub in role grp; grant select on rt to grp, app")
        for n, r in (("pa", "grp"), ("pb", "sub"), ("pc", "grp")): a.execute(f"create role {n} login password '{PW}' in role {r}")
        time.sleep(2.5); q = "/* sqlcache: ttl=1h, prefetch=off */ select gen_random_uuid()::text from rt"
        C = {n: X.connect(n, prepare_threshold=None) for n in ("pa", "pb", "pc", "app")}  # A prepared statement has a result of its own.
        def settled():
            # Roles are the same in all databases, and each tells about them when it has looked.
            v = {n: one(c, q) for n, c in C.items()}; time.sleep(1.5); return v == {n: one(c, q) for n, c in C.items()} and v
        old = wait(settled, 15, "not cached")
        def lose(sql, who, on=a):
            on.execute(sql)
            def refused():
                try: one(C[who], q)
                except psycopg.errors.InsufficientPrivilege: return True
            wait(refused, DDL, sql); del C[who]; eq = {n: one(c, q) for n, c in C.items()}; assert eq == {n: old[n] for n in C}, (sql, eq, old)
        lose("revoke grp from pa", "pa"); lose("revoke grp from sub", "pb")
        for i in range(3): a.execute(f"create role tmp{i} login in role grp"); a.execute(f"drop role tmp{i}")
        time.sleep(2); assert {n: one(c, q) for n, c in C.items()} == {n: old[n] for n in C}, "roles that come and go end nothing"


@test
def not_in_the_wal(X):
    """Tables whose changes nobody hears of: results live for fallback_ttl."""
    with admin() as a:
        a.execute("create unlogged table ul(a int); insert into ul values (1); create view ulv as select * from ul"); time.sleep(2.5); w, v = Watch(X, "ul"), Watch(X, "ulv")
        a.execute("insert into ul values (2)"); w.ends(5, "fallback_ttl"); v.ends(5, "fallback_ttl")


@test
def min_ttl(X):
    with admin() as a:
        a.execute("create table mt(a int); insert into mt values (1)"); time.sleep(2.5)
        w = Watch(X, "mt", "ttl=1h, min_ttl=3s"); t = time.time(); a.execute("insert into mt values (2)"); w.stays(1, "within min_ttl"); w.ends(4, "after min_ttl")


@test
def databases(X):
    with admin("other") as o:
        o.execute("create table od(a int); insert into od values (1)"); w = Watch(X, "od", dbname="other"); o.execute("insert into od values (2)"); w.ends(ROWS, "insert")
    # A new database is found by itself.
    A.execute("create database fresh")
    with admin("fresh") as f:
        f.execute("create table n(a int); insert into n values (1); grant all on n to public")
        X.ready(4); w = Watch(X, "n", dbname="fresh"); f.execute("insert into n values (2)"); w.ends(ROWS, "insert")


@quiet
def only_some_databases(_):
    X = Proxy("some", 'databases = ["shop"]\nfallback_ttl = "2s"')
    with admin("other") as o, admin() as a:
        o.execute("create table os(a int); insert into os values (1)"); a.execute("create table os(a int); insert into os values (1)"); time.sleep(1.5)
        w, v = Watch(X, "os", dbname="other"), Watch(X, "os"); w.ends(4, "not followed"); v.stays(2.5, "nothing")


@quiet
def lost_connection(X):
    with admin() as a:
        a.execute("create table lc(a int); insert into lc values (1)"); time.sleep(1.5); w = Watch(X, "lc")
        a.execute("select pg_terminate_backend(pid) from pg_stat_replication where application_name = 'FunCache'"); a.execute("insert into lc values (2)"); w.ends(5, "a change that nobody has read")
        X.ready(); a.execute("insert into lc values (3)"); w = Watch(X, "lc"); a.execute("insert into lc values (4)"); w.ends(ROWS, "insert")
        # The slots go with their connections.
        wait(lambda: one(a, "select count(*) from pg_replication_slots where not active") == 0, 5, "slots are left")
    subprocess.run(["docker", "restart", "-t", "5", NAME], check=True, capture_output=True)
    def there():
        try: admin().close(); return True
        except psycopg.OperationalError: pass
    wait(there, 20, "the server does not come back"); time.sleep(3); X.ready()
    global A; A = admin("postgres")
    with admin() as a:
        w = Watch(X, "lc"); a.execute("insert into lc values (5)"); w.ends(ROWS, "insert after a restart of the server")


@quiet
def problems(_):
    """What is missing is said, and results are then used for fallback_ttl only."""
    with admin() as a:
        a.execute("create table pr(a int); insert into pr values (1)"); a.execute("alter role follower noreplication")
        X = Proxy("problem", 'fallback_ttl = "2s"', ready=False)
        said = lambda text: wait(lambda: text in (X.state()["problem"] or ""), 20, lambda: f"{text}: {X.state()}")
        said("ermission denied" if VERSION > 15 else "must be"); w = Watch(X, "pr"); w.ends(4, "fallback_ttl")
        a.execute("alter role follower replication"); X.ready(); w = Watch(X, "pr"); w.stays(3, "nothing")
        a.execute("alter system set synchronous_standby_names = '*'"); a.execute("select pg_reload_conf()"); said("synchronous_standby_names")
        A.execute("set synchronous_commit = local"); A.execute("alter system reset synchronous_standby_names"); A.execute("select pg_reload_conf()"); X.ready(); w = Watch(X, "pr"); a.execute("insert into pr values (2)"); w.ends(ROWS, "insert")


@quiet
def several_proxies(_):
    if not FDB: return print("not run without FDB_CLUSTER_FILE: several_proxies")
    c = f'[shared]\nshare = "always"\n[fdb]\ncluster_file = "{FDB}"\nprefix = "{NAME}"\n'
    c += '[node]\nlisten = "127.0.0.1:0"\nsize = "32MB"\n'; P, Q = Proxy("a", more=c), Proxy("b", more=c)
    with admin() as a:
        a.execute("create table sp(a int); insert into sp values (1)"); time.sleep(1.5); w, v = Watch(P, "sp"), Watch(Q, "sp"); assert w.last == v.last
        a.execute("insert into sp values (2)"); w.ends(ROWS, "insert"); v.ends(ROWS, "insert")
        nodes = {x.state()["read_by_proxy"] for x in (P, Q)}; assert len(nodes) == 1, nodes
        # The one that reads is gone: another takes over.
        old = nodes.pop(); me = lambda x: "changes_transactions_total" in urllib.request.urlopen(f"http://127.0.0.1:{x.admin}/metrics").read().decode()
        first, second = (P, Q) if me(P) else (Q, P); first.p.kill(); procs.remove(first.p); a.execute("insert into sp values (3)")
        wait(lambda: second.state()["read_by_proxy"] != old and second.state()["working"], 25, lambda: str(second.state())); w = Watch(second, "sp"); a.execute("insert into sp values (4)"); w.ends(ROWS, "insert")


def main():
    X = Proxy("main", 'fallback_ttl = "3s"')
    def run(t):
        t0 = time.time()
        try: t(X); e = None
        except Exception: e = traceback.format_exc()
        print(f"{'ok    ' if not e else 'FAILED'} {t.__name__} {time.time() - t0:.1f} s" + (f"\n{e}" if e else ""), flush=True)
        return e
    want = lambda v: [t for t in v if not args or t.__name__ in args]
    first = {"nothing_else_ends", "rows_by_key", "own_writes_and_delay", "never_older_than_the_change"}
    r = [run(t) for t in want(alone) if t.__name__ in first]
    with ThreadPoolExecutor(9) as x: r += list(x.map(run, want(tests)))
    r += [run(t) for t in want(alone) if t.__name__ not in first]
    for p in procs:
        if p.poll() is not None: r.append("FunCache has stopped"); print(r[-1])
    if os.environ.get("LOG") or any(r): print("\n".join(l for l in open(X.log).read().splitlines() if "panicked" in l or "WARN" in l)[-3000:])
    print(f"{IMAGE}: {len(r) - sum(map(bool, r))} of {len(r)} ok"); sys.exit(any(r))


main()
