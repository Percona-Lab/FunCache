#!/usr/bin/env python3
"""MongoDB: what comes through the proxy, or from its cache, must be what the server says.

  mongo.py [one|rs|sharded] [IMAGE] [TEST...]    needs Docker, pymongo and target/debug/funcache (or FUNCACHE=...)

Servers that run already: MONGO=127.0.0.1:27017 MONGO_ROOT=user:password. The servers of the test listen on 127.0.0.1 only
and have random passwords. Tests run at the same time where they can, each with collections of its own."""
import atexit, base64, json, os, secrets, socket, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.request
from concurrent.futures import ThreadPoolExecutor
import bson, pymongo
from pymongo import errors, monitoring
from pymongo.write_concern import WriteConcern
from ports import free_port as port
from balancer import Balancer, replaced

args = sys.argv[1:]
KIND = args.pop(0) if args and args[0] in ("one", "rs", "sharded") else "rs"
FDB = os.environ.get("FDB_CLUSTER_FILE")
IMAGE = args.pop(0) if args and ":" in args[0] else "mongo:8"
TMP, PW, NAME = tempfile.mkdtemp(), "pw" + secrets.token_hex(8), f"fcmongo{os.getpid()}"
procs, names = [], []




@atexit.register
def stop():
    [p.kill() for p in procs]
    if names: subprocess.run(["docker", "rm", "-fv", *names], capture_output=True)


def retry(f, seconds=60):
    end = time.time() + seconds
    while True:
        try: return f()
        except (errors.PyMongoError, OSError):
            if time.time() > end: raise
            time.sleep(0.2)


def start(KIND=KIND):
    """The servers, as `KIND` says: where to connect."""
    key = f"{TMP}/key{len(names)}"  # Cannot be written again.
    open(key, "w").write(base64.b64encode(secrets.token_bytes(48)).decode()); os.chmod(key, 0o444); os.chmod(TMP, 0o755)
    def run(*a):
        p = port(); n = f"{NAME}-{p}"; names.append(n)
        # Root in the container may read the key, and the server wants nobody else to.
        cmd = f"cp /key /tmp/key && chmod 400 /tmp/key && mkdir -p /tmp/db && exec {' '.join(a)}{' --dbpath /tmp/db' if a[0] == 'mongod' else ''} --port {p} --bind_ip 127.0.0.1 --keyFile /tmp/key"
        subprocess.run(["docker", "run", "-d", "--name", n, "--network", "host", "--user", "999:999", "-v", f"{key}:/key:ro", "--entrypoint", "sh", IMAGE, "-c", cmd], check=True, capture_output=True)
        return p
    def first(p, name=None, **more):
        c = pymongo.MongoClient("127.0.0.1", p, directConnection=True, serverSelectionTimeoutMS=30000)
        retry(lambda: c.admin.command("ping"))
        if name:
            c.admin.command("replSetInitiate", {"_id": name, "members": [{"_id": 0, "host": f"127.0.0.1:{p}"}], **more})
            while not c.admin.command("hello")["isWritablePrimary"]: time.sleep(0.1)
        retry(lambda: c.admin.command("createUser", "root", pwd=PW, roles=["root"])); c.close()
    if KIND == "one":
        p = run("mongod"); first(p); return p
    if KIND == "rs":
        p = run("mongod", "--replSet", "rs", "--oplogSize", "100"); first(p, "rs"); return p
    a, b, c = (run("mongod", "--replSet", n, "--oplogSize", "100", r) for n, r in (("a", "--shardsvr"), ("b", "--shardsvr"), ("c", "--configsvr")))
    many(3, lambda i: first([a, b, c][i], "abc"[i], **({"configsvr": True} if i == 2 else {})))
    s = run("mongos", "--configdb", f"c/127.0.0.1:{c}")
    r = pymongo.MongoClient("127.0.0.1", s, username="root", password=PW, serverSelectionTimeoutMS=30000)
    for n, p in (("a", a), ("b", b)): retry(lambda: r.admin.command("addShard", f"{n}/127.0.0.1:{p}"))
    return s


def many(n, f):
    with ThreadPoolExecutor(n) as x: return list(x.map(f, range(n)))


if os.environ.get("MONGO"):
    DB = int(os.environ["MONGO"].rsplit(":", 1)[1]); ROOT = os.environ["MONGO_ROOT"].split(":", 1)
    if KIND == "rs":  # Any member will do.
        with pymongo.MongoClient("127.0.0.1", DB, directConnection=True) as c: DB = int(c.admin.command("hello")["primary"].rsplit(":", 1)[1])
else: ROOT = ["root", PW]; DB = start()


class Seen(monitoring.CommandListener):
    """The commands that a client sends, and the answers."""
    def __init__(self): self.sent, self.got = [], []
    def started(self, e): self.sent.append((e.command_name, e.command))
    def succeeded(self, e): self.got.append((e.command_name, e.reply))
    def failed(self, e): pass


def connect(p=None, user="app", **o):
    login = dict(username=user, password=PW) if user else {}
    if user == "root": login = dict(username=ROOT[0], password=ROOT[1])
    return pymongo.MongoClient("127.0.0.1", p or DB, serverSelectionTimeoutMS=8000, connectTimeoutMS=8000, **{**login, **({"directConnection": True} if not p else {}), **o})


BASE = f"t{os.getpid()}"
root = connect(user="root")
for u in ("app", "other", "team1", "team2"):
    root.admin.command("createUser", u, pwd=PW, roles=["readWriteAnyDatabase"])
root[BASE].command("createUser", "local", pwd=PW, roles=["readWrite"])
root.admin.command("createUser", "reader", pwd=PW, roles=[{"role": "read", "db": BASE + "_secret"}])
root.admin.command("createRole", "follow", privileges=[{"resource": {"cluster": True}, "actions": ["viewUser"]}, {"resource": {"db": "", "collection": ""}, "actions": ["viewRole"]}], roles=["readAnyDatabase", "clusterMonitor"])
for u in ("follower", "follower2"): root.admin.command("createUser", u, pwd=PW, roles=["follow"])
app = connect()
if KIND == "sharded": root.admin.command("enableSharding", BASE)


class Proxy:
    def __init__(self, name, extra="", rules="", to=None):
        self.name, self.port, self.admin = name, port(), port()
        f = f"{TMP}/{name}"
        open(f + ".rules", "w").write(rules)
        open(f + ".toml", "w").write(f'protocol = "mongodb"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = "127.0.0.1:{to or DB}"\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\n{extra}')
        self.log = f + ".log"
        self.p = subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT, env=os.environ | {"FUNCACHE_LOG": "funcache=debug"})
        procs.append(self.p)
        for _ in range(200):
            try: [socket.create_connection(("127.0.0.1", p), 1).close() for p in (self.admin, self.port)]; return
            except OSError: time.sleep(0.05)
        sys.exit("FunCache does not start: " + open(self.log).read())

    def connect(self, user="app", **o): return connect(self.port, user, **o)

    def http(self, method, path, body=None):
        r = urllib.request.Request(f"http://127.0.0.1:{self.admin}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"}, method=method)
        b = urllib.request.urlopen(r, timeout=10).read(); return json.loads(b) if b else None

    def changes(self): return self.http("GET", "/v1/changes")[0]

    def patterns(self): return {q["text"]: q for q in self.http("GET", "/v1/queries?limit=1000")}


def eq(a, b, msg=""):
    if a != b: raise AssertionError(f"{msg}: {str(a)[:400]} != {str(b)[:400]}")
def ne(a, b, msg=""):
    if a == b: raise AssertionError(f"{msg}: both {str(a)[:400]}")
def raises(f, code=None):
    try: f()
    except errors.PyMongoError as e:
        if code is not None: eq(getattr(e, "code", None), code, str(e))
        return e
    raise AssertionError("no error")


T = "sqlcache: ttl=60s"
made = iter(range(10**6))


def items(n=5, **o):
    """A collection of its own, in a database of its own if wanted."""
    name = f"c{next(made)}"
    c = app[BASE][name]
    if KIND == "sharded" and o.get("spread", True): root.admin.command("shardCollection", f"{BASE}.{name}", key={"_id": "hashed"})
    c.insert_many([{"_id": i, "g": i % 3, "t": f"row {i}", "n": i * 1.5} for i in range(n)])
    return c


def through(c, client): return client[c.database.name][c.name]


TESTS = []
def test(f): TESTS.append(f); return f


@test
def same_as_direct(p):
    """A program that uses much of what there is, once directly and once through the proxy."""
    def program(cl, name):
        out = []; d = cl[BASE]; c = d[name]
        if KIND == "sharded": root.admin.command("shardCollection", f"{BASE}.{name}", key={"_id": "hashed"})
        say = out.append
        say(c.insert_many([{"_id": i, "g": i % 7, "s": "x" * (i % 50)} for i in range(1000)]).inserted_ids[-1])
        say(c.find_one({"_id": 5})); say(list(c.find({"g": 3}).sort("_id"))); say(list(c.find({}, {"s": 0}).sort("_id", -1).batch_size(7).limit(50)))
        say(c.count_documents({"g": 1})); say(c.estimated_document_count()); say(sorted(c.distinct("g")))
        say(sorted(list(c.aggregate([{"$group": {"_id": "$g", "n": {"$sum": 1}}}])), key=lambda x: x["_id"]))
        say(c.update_many({"g": 2}, {"$inc": {"k": 1}}).modified_count); say(c.update_one({"_id": -1}, {"$set": {"a": 1}}, upsert=True).upserted_id)
        say(c.find_one_and_update({"_id": 1}, {"$set": {"z": [1, {"a": None}]}}, return_document=True)); say(c.replace_one({"_id": 2}, {"q": bson.Decimal128("1.5")}).matched_count)
        say(c.delete_many({"g": 6}).deleted_count); say(c.find_one_and_delete({"_id": 3}))
        say(c.bulk_write([pymongo.InsertOne({"_id": 5000}), pymongo.DeleteOne({"_id": 5000}), pymongo.UpdateOne({"_id": 4}, {"$set": {"b": 1}})]).bulk_api_result["nRemoved"])
        say(raises(lambda: c.insert_one({"_id": 1}), 11000).details["keyValue"]); say(raises(lambda: c.find_one({"$bad": 1})).code); say(raises(lambda: d.command("nonsense"), 59).code)
        say(c.create_index([("g", 1), ("s", -1)])); say(sorted(c.index_information())); say(c.find_one({"g": 1}, hint="g_1_s_-1", sort=[("_id", 1)]))
        d.command("create", name + "v", viewOn=name, pipeline=[{"$match": {"g": 1}}]); say(d[name + "v"].count_documents({})); d.drop_collection(name + "v")
        list(c.aggregate([{"$match": {"g": 1}}, {"$merge": {"into": name + "out"}}])); say(d[name + "out"].count_documents({})); say(name + "out" in d.list_collection_names())
        big = {"_id": "big", "b": b"\1" * (10 << 20)}; c.insert_one(big); say(c.find_one({"_id": "big"}) == big); say(len(list(c.find_raw_batches({}).sort("_id"))) > 1)
        c.with_options(write_concern=WriteConcern(w=0)).insert_one({"_id": "w0"}); end = time.time() + 5
        while not c.find_one({"_id": "w0"}) and time.time() < end: time.sleep(0.02)
        say(c.find_one({"_id": "w0"}))
        if KIND != "one":
            with cl.start_session() as s:
                with s.start_transaction(): c.insert_one({"_id": "t1"}, session=s); say(c.find_one({"_id": "t1"}, session=s)); say(c.find_one({"_id": "t1"}))
                say(c.find_one({"_id": "t1"}))
                with s.start_transaction(): c.insert_one({"_id": "t2"}, session=s); s.abort_transaction()
                say(c.find_one({"_id": "t2"})); say(c.find_one({"_id": "t1"}, session=s))
                s.with_transaction(lambda s: c.update_one({"_id": "t1"}, {"$set": {"v": 2}}, session=s)); say(c.find_one({"_id": "t1"}))
            with c.watch(max_await_time_ms=200) as w: c.insert_one({"_id": "ch"}); say(next(w)["documentKey"])
        cur = c.find({}).batch_size(10); next(cur); cur.close(); c.drop(); say(c.count_documents({})); return out
    n = f"same{next(made)}"
    with ThreadPoolExecutor(2) as x:
        a, b = x.submit(program, app, n + "a"), x.submit(program, p.connect(), n + "b")
        for i, (u, v) in enumerate(zip(a.result(), b.result(), strict=True)): eq(v, u, f"step {i}")


@test
def cached(p):
    c = items(20); q = through(c, p.connect())
    for name, f in {
        "find": lambda c: list(c.find({"g": 1}, comment=T).sort("_id")), "find_one": lambda c: c.find_one({"_id": 2}, comment=T),
        "aggregate": lambda c: list(c.aggregate([{"$match": {"g": 1}}, {"$sort": {"_id": 1}}], comment=T)), "count": lambda c: c.count_documents({"g": 1}, comment=T),
        "distinct": lambda c: sorted(c.distinct("t", {"g": 1}, comment=T)), "nothing": lambda c: list(c.find({"_id": 77}, comment=T)),
    }.items():
        before = f(app[BASE][c.name]); eq(f(q), before, name); eq(f(q), before, name)
        app[BASE][c.name].update_many({}, {"$set": {"t": name, "new": 1}}); app[BASE][c.name].insert_one({"g": 1})
        ne(f(app[BASE][c.name]), before, name) if name not in ("find_one", "nothing") else None
        eq(f(q), before, name + " from the cache")
    eq(q.find_one({"_id": 2})["new"], 1, "without a comment")


@test
def many_parts(p):
    c = items(1000); cl, other = p.connect(), p.connect(); q = through(c, cl); want = sorted(x["_id"] for x in app[BASE][c.name].find())
    f = lambda c, **o: [x["_id"] for x in c.find({}, comment=T, **o).sort("_id", 1)]
    for o in ({}, {"batch_size": 100}, {"batch_size": 333}, {"limit": 500}, {"batch_size": 100, "limit": 250}):
        eq(f(q, **o), want[:o.get("limit", 1000)], f"first {o}")
    c.delete_many({"_id": {"$gt": 10}})
    for o in ({}, {"batch_size": 100}, {"batch_size": 333}, {"limit": 500}, {"batch_size": 100, "limit": 250}):
        eq(f(through(c, other), **o), want[:o.get("limit", 1000)], f"cached {o}")
    # At the same time, and by others.
    eq(set(map(len, many(16, lambda i: f(through(c, cl))))), {1000})
    # Who stops early stores nothing, and does no harm to others.
    c2 = items(1000); q2 = through(c2, cl); cur = q2.find({}, comment=T); next(cur); cur.close(); c2.delete_many({}); eq(list(q2.find({}, comment=T)), [], "stopped")
    # A cursor of the cache belongs to its user.
    seen = Seen(); w = through(c, p.connect(event_listeners=[seen])); cur = w.find({}, comment=T).sort("_id", 1); next(cur); n = cur.cursor_id; ne(n, 0)
    raises(lambda: p.connect("other")[BASE].command("getMore", bson.Int64(n), collection=c.name), 43); eq(len(list(cur)), 999)
    raises(lambda: cl[BASE].command("getMore", bson.Int64(n), collection=c.name), 43)
    cur = w.find({}, comment=T).sort("_id", 1); next(cur); n = cur.cursor_id; cur.close(); raises(lambda: cl[BASE].command("getMore", bson.Int64(n), collection=c.name), 43)
    # Aggregations, too.
    c = items(600); g = lambda: [x["_id"] for x in through(c, cl).aggregate([{"$sort": {"_id": 1}}], comment=T)]; a = g(); c.delete_many({}); eq(g(), a); eq(len(a), 600)


@test
def parts_from_several_connections(p):
    """The driver may ask for each part on another connection."""
    c = items(1000); cl = p.connect(); d = cl[BASE]; q = {"find": c.name, "filter": {}, "sort": {"_id": 1}, "batchSize": 100, "comment": T}
    def fetch():
        # Two threads that hold connections, so that the next command gets another one.
        s = cl.start_session(); r = d.command(q, session=s); out = r["cursor"]["firstBatch"]; i = 0
        while (n := r["cursor"]["id"]):
            busy = [threading.Thread(target=lambda: cl.admin.command("ping")) for _ in range(3)]; [t.start() for t in busy]
            r = d.command("getMore", bson.Int64(n), collection=c.name, batchSize=100, session=s); out += r["cursor"]["nextBatch"]; [t.join() for t in busy]; i += 1
        return [x["_id"] for x in out], i
    a = fetch(); eq(a[0], list(range(1000))); assert a[1] >= 9, a[1]; c.delete_many({}); eq(fetch(), a, "cached")


@test
def behind_a_balancer(_):
    """Several proxies under one address: with loadBalanced=true, cursors and transactions stay with their proxy."""
    def make(i):
        h = port(); q = Proxy(f"lb{i}", f'[health]\nlisten = "127.0.0.1:{h}"\n'); q.health = h; return q
    ps = [make(i) for i in range(3)]; b = Balancer(); [b.add(q.port, q.health) for q in ps]; c = items(1000)
    def go(o, k, cl):
        d = through(c, cl); ids = [x["_id"] for x in d.find({}, batch_size=100, comment=T if k % 2 else None).sort("_id", 1)]; eq(ids, list(range(1000)), str(o))
        if KIND != "one" and o.get("loadBalanced"):
            with cl.start_session() as s, s.start_transaction(): [d.update_one({"_id": k * 10 + j}, {"$inc": {"x": 1}}, session=s) for j in range(4)]; eq(d.count_documents({"x": 1, "_id": {"$gte": k * 10, "$lt": k * 10 + 10}}, session=s), 4)
    def fails(o):
        cl = connect(b.port, **o); bad = []; gate = threading.Barrier(12)
        # Started on some connections and continued on any.
        open_ = [through(c, cl).find({}, batch_size=100, comment=T).sort("_id", 1) for _ in range(12)]; many(12, lambda k: (gate.wait(), next(open_[k])))
        def rest(k):
            gate.wait()
            try: eq(len(list(open_[11 - k])), 999)
            except errors.PyMongoError as e: bad.append(str(e)[:200])
        many(12, rest)
        def one_(k):
            gate.wait()
            try: go(o, k, cl)
            except errors.PyMongoError as e: bad.append(str(e)[:200])
        many(12, one_); cl.close(); return bad
    eq(fails({"loadBalanced": True}), [])
    bad = fails({}); assert all("not found" in x for x in bad), bad
    if bad: assert any("loadBalanced=true" in open(q.log).read() for q in ps)
    print("     without the option:", len(bad), "of 24 fail", flush=True); [q.p.terminate() for q in ps]


@test
def rules(p):
    c = items(10); cl = p.connect(); q = through(c, cl)
    f = lambda: q.find_one({"g": 1}, sort=[("_id", 1)])
    f(); d = [x for x in p.patterns().values() if c.name in x["text"] and ".find(" in x["text"]]; eq(len(d), 1)
    eq(d[0]["text"], f"{BASE}.{c.name}.find({{g: ?}}).sort({{_id: 1}}).limit(?)")
    qid = d[0]["id"]; p.http("PUT", f"/v1/rules/queries/{qid}", {"ttl": "60s"}); time.sleep(0.1); a = f(); c.update_many({}, {"$set": {"t": "new"}}); eq(f(), a, "rule for the pattern")
    p.http("PUT", f"/v1/rules/queries/{qid}", {"blocked": True, "message": "ask for less"}); time.sleep(0.1)
    e = raises(f, 13); assert "ask for less" in str(e), e; eq(q.count_documents({}), 10, "others work")
    p.http("DELETE", f"/v1/rules/queries/{qid}"); time.sleep(0.1); eq(f()["t"], "new", "without the rule")
    c = items(10); q = through(c, cl); p.http("PUT", f"/v1/rules/tables/{BASE}.{c.name}", {"ttl": "60s"}); time.sleep(0.1)
    n = q.count_documents({}); c.delete_many({}); eq(q.count_documents({}), n, "rule for the collection")


@test
def time_limit(p):
    c = items(3); q = through(c, p.connect()); slow = {"$where": "sleep(300) || true"}
    list(q.find(slow)); d = [x for x in p.patterns().values() if c.name in x["text"]][0]
    p.http("PUT", f"/v1/rules/queries/{d['id']}", {"database_timeout": "200ms"}); time.sleep(0.1)
    raises(lambda: list(q.find(slow)), 50)
    p.http("DELETE", f"/v1/rules/queries/{d['id']}"); time.sleep(0.1); eq(len(list(q.find(slow))), 3)


@test
def own_writes(p):
    """What a client has written it sees, whichever connections the driver takes."""
    c = items(5); cl = p.connect(); q = through(c, cl); f = lambda: q.find_one({"_id": 1}, comment=T)
    f()
    for i in range(20):
        many(3, lambda _: cl.admin.command("ping"))
        q.update_one({"_id": 1}, {"$set": {"v": i}}); eq(set(many(4, lambda _: f()["v"])), {i})
    a = f(); c.update_one({"_id": 1}, {"$set": {"v": "elsewhere"}}); eq(f(), a, "writes that nobody has seen")
    if KIND != "one":
        with cl.start_session() as s:
            with s.start_transaction(): q.update_one({"_id": 1}, {"$set": {"v": "trx"}}, session=s); eq(q.find_one({"_id": 1}, comment=T, session=s)["v"], "trx", "inside")
            eq(f()["v"], "trx", "after the transaction")
    q.bulk_write([pymongo.UpdateOne({"_id": 1}, {"$set": {"v": "bulk"}})]); eq(f()["v"], "bulk")
    list(app[BASE][c.name].aggregate([{"$match": {"_id": -1}}])); list(q.aggregate([{"$set": {"v": "merged"}}, {"$merge": c.name}])); eq(f()["v"], "merged")
    q.drop(); eq(f(), None, "dropped")


@test
def writes_through(_):
    """With invalidation.writes: what anybody writes through the proxy ends the results of all."""
    p = Proxy("writes", "invalidation.writes = true\n"); c = items(5); a, b = p.connect(), p.connect("other"); q, r = through(c, a), through(c, b)
    f = lambda q: q.find_one({"_id": 1}, comment=T)
    for i in range(10):
        f(r); q.update_one({"_id": 1}, {"$set": {"v": i}}); eq(f(r)["v"], i)
    time.sleep(0.05)  # what was read in the same moment as a write is asked again
    x = f(r); through(items(1), a).insert_one({"_id": 9}); c.update_one({"_id": 1}, {"$set": {"v": "x"}}); eq(f(r), x, "another collection")
    if KIND != "one":
        with a.start_session() as s:
            with s.start_transaction():
                q.update_one({"_id": 1}, {"$set": {"v": "trx"}}, session=s); ne(f(r)["v"], "trx")
            eq(f(r)["v"], "trx")


@test
def users(_):
    """Results are for the user who asked, unless a rule says that several share them."""
    p = Proxy("users", rules='[users.team1]\ngroup = "team"\n[users.team2]\ngroup = "team"\n'); c = items(5)
    f = lambda u, **o: through(c, p.connect(u, **o)).find_one({"_id": 1}, comment=T)["t"]
    eq(f("app"), "row 1"); eq(f("team1"), "row 1"); c.update_one({"_id": 1}, {"$set": {"t": "new"}})
    eq([f(u) for u in ("app", "other", "team1", "team2")], ["row 1", "new", "row 1", "row 1"])
    eq(f("local", authSource=BASE), "new")
    root[BASE + "_secret"].x.insert_one({"_id": 1, "t": "secret"}); g = lambda u: p.connect(u)[BASE + "_secret"].x.find_one({"_id": 1}, comment=T)
    eq(g("reader")["t"], "secret"); eq(g("reader")["t"], "secret"); raises(lambda: through(c, p.connect("reader")).find_one({}, comment=T), 13)
    raises(lambda: p.connect("app", password="wrong").admin.command("ping"), 18)
    raises(lambda: p.connect(None)[BASE][c.name].find_one({"_id": 1}, comment=T), 13)
    eq(f("app", authMechanism="SCRAM-SHA-1"), "row 1")


@test
def one_runs(p):
    """Many want the same at the same time: the server runs it once."""
    c = items(3); cl = p.connect(maxPoolSize=50); q = through(c, cl)
    f = lambda _: [x["_id"] for x in q.find({"$where": "sleep(200) || true"}, comment=T).sort("_id", 1)]
    t = time.time(); eq(set(map(tuple, many(20, f))), {(0, 1, 2)}); d = [x for x in p.patterns().values() if c.name in x["text"]][0]
    eq(d["backend_calls"], 1); eq(d["calls"], 20)


@test
def not_cached(p):
    c = items(5); cl = p.connect(); q = through(c, cl)
    f = {"linearizable": lambda: q.with_options(read_concern=pymongo.read_concern.ReadConcern("linearizable")).find_one({"_id": 1}, comment=T, max_time_ms=5000)["t"],
         "$rand needs a comment": lambda: list(q.aggregate([{"$match": {"_id": 1}}, {"$set": {"r": {"$rand": {}}}}]))[0]["r"]}
    if KIND == "one": f.pop("linearizable")
    for name, g in f.items():
        a = g(); c.update_one({"_id": 1}, {"$set": {"t": secrets.token_hex(4)}}); ne(g(), a, name)
    g = lambda: list(q.aggregate([{"$match": {"_id": 1}}, {"$set": {"r": {"$rand": {}}}}], comment=T))[0]["r"]; eq(g(), g(), "asked for")


@test
def what_drivers_see(p):
    seen = Seen(); cl = p.connect(event_listeners=[seen]); h = cl.admin.command("hello")
    if KIND == "one": assert "msg" not in h and "setName" not in h, h
    else: eq(h["msg"], "isdbgrid"); assert not {"hosts", "setName", "me", "primary", "topologyVersion"} & set(h), h
    eq(cl.topology_description.topology_type_name, "Single" if KIND == "one" else "Sharded") if KIND != "one" else None
    eq(list(cl.nodes), [("127.0.0.1", p.port)]); c = items(1)
    for o in ({"compressors": "zlib"}, {"readPreference": "secondaryPreferred"}, {"appname": "x"}, {"retryWrites": False}): eq(p.connect(**o)[BASE][c.name].count_documents({}), 1, str(o))
    if KIND != "one":
        two = pymongo.MongoClient([f"127.0.0.1:{p.port}", f"127.0.0.1:{Proxy('second').port}"], username="app", password=PW); eq(set(many(20, lambda _: two[BASE][c.name].count_documents({}))), {1}); eq(len(two.nodes), 2)


@test
def refreshed(p):
    """What is asked for often is fetched again before it ends, also when it has several parts."""
    c = items(300); q = through(c, p.connect()); f = lambda: list(q.find({}, comment="sqlcache: ttl=1s, prefetch").sort("_id", 1)); f()
    d = lambda: [x for x in p.patterns().values() if c.name in x["text"] and "find" in x["text"]][0]; end = time.time() + 6
    while d()["refresh"] < 2 and time.time() < end: eq(len(f()), 300); time.sleep(0.05)
    assert d()["refresh"] >= 2, d()
    c.update_many({}, {"$set": {"t": "new"}}); time.sleep(1.3); eq({x["t"] for x in f()}, {"new"}); eq(len(f()), 300)


@test
def refreshed_by_an_account(_):
    """Refreshes do not need a connection of a client, nor its account."""
    root.admin.command("createUser", "refresher", pwd=PW, roles=["readAnyDatabase"])
    try:
        p = Proxy("account", f'[prefetch]\nuser = "refresher"\npassword = "{PW}"\nborrow_max = "0s"\n'); c = items(300); q = through(c, p.connect())
        f = lambda: list(q.find({}, comment="sqlcache: ttl=1s, prefetch").sort("_id", 1)); f()
        d = lambda: [x for x in p.patterns().values() if c.name in x["text"]][0]; end = time.time() + 6
        while d()["refresh"] < 2 and time.time() < end: eq(len(f()), 300); time.sleep(0.05)
        assert d()["refresh"] >= 2, d()
        c.update_many({}, {"$set": {"t": "new"}}); time.sleep(1.3); eq({x["t"] for x in f()}, {"new"})
    finally: root.admin.command("dropUser", "refresher")


@test
def mirrored(_):
    """Another server gets copies of the queries, and nobody waits for it."""
    m = start("one"); box = names[-1]; r = connect(m, "root", directConnection=True, username="root", password=PW); db = r[BASE]
    r.admin.command("createUser", "mir", pwd=PW, roles=["readAnyDatabase", "clusterMonitor"]); c = items(300); db[c.name].insert_many(list(c.find({}))); db.command("profile", 2)
    conf = lambda to, more="": f'[mirror]\naddress = "{to}"\nuser = "mir"\npassword = "{PW}"\ntls = "disabled"\n{more}'; p = Proxy("mirrors", conf(f"127.0.0.1:{m}")); cl = p.connect(); q = through(c, cl)
    look = lambda: p.http("GET", "/v1/mirror")
    look = (lambda g: lambda: (lambda x: x[0] if isinstance(x, list) else x)(g()))(look)
    log = lambda **o: list(db["system.profile"].find({"ns": f"{BASE}.{c.name}", "user": "mir@admin", **{k.replace("__", "."): v for k, v in o.items()}})); asked = lambda i: log(command__filter___id=i)
    def sent(n): wait(lambda: look()["finished"] >= n and not look()["running"], look); time.sleep(0.1); eq(look()["finished"], n, str(look()))
    one = lambda: q.find_one({"_id": 1}, comment=T); [one() for _ in range(5)]; sent(5); eq(len(asked(1)), 5, "also those from the cache")
    eq(len(list(q.find({}, comment="parts", batch_size=50).sort("_id", 1))), 300); sent(6); wait(lambda: len(log(op="getmore")) >= 5, lambda: log(op="getmore"))
    q.insert_one({"_id": 1000}); q.update_one({"_id": 1}, {"$set": {"x": 1}}); list(q.aggregate([{"$match": {"_id": 1}}, {"$out": c.name + "out"}])); q.delete_one({"_id": 1000}); q.find_one_and_update({"_id": 1}, {"$set": {"x": 2}}); cl.admin.command("ping"); time.sleep(0.3)
    eq((db[c.name].count_documents({}), db[c.name].count_documents({"x": {"$exists": True}}), c.name + "out" in db.list_collection_names()), (300, 0, False), "a write")
    n = look()["finished"]
    if KIND != "one":
        with cl.start_session() as s, s.start_transaction(): q.find_one({"_id": 2}, session=s); q.insert_one({"_id": 2000}, session=s); q.find_one({"_id": 3}, session=s)
        n += 2; sent(n); got = asked(2) + asked(3); eq(len(got), 2); assert not any("txnNumber" in x["command"] for x in got), got
    through(c, p.connect(readPreference="secondaryPreferred")).find_one({"_id": 4}); n += 1; sent(n); eq(len(asked(4)), 1)
    raises(lambda: q.find_one({"$bad": "why"})); n += 1; sent(n); bad = [x for x in look()["patterns"] if x["failed"]]; eq((len(bad), look()["failed"]), (1, 1)); assert "$bad" in json.dumps(bad) and "why" in json.dumps(bad), bad
    try: p.http("PATCH", "/v1/mirror", {"transactions": True}); raise AssertionError("no error")
    except urllib.error.HTTPError as e: assert b"MongoDB" in e.read()
    # It goes away: clients do not notice.
    subprocess.run(["docker", "pause", box], check=True, capture_output=True); t = time.time(); [q.find_one({"_id": i}) for i in range(100)]; assert time.time() - t < 2, time.time() - t
    subprocess.run(["docker", "unpause", box], check=True, capture_output=True)
    subprocess.run(["docker", "kill", box], check=True, capture_output=True); [q.find_one({"_id": i}) for i in range(100)]; assert p.p.poll() is None and "panicked" not in open(p.log).read()
    # The database itself, by another name.
    p2 = Proxy("itself", conf(f"localhost:{DB}").replace('"mir"', '"app"')); through(c, p2.connect()).find_one({"_id": 1}); wait(lambda: "the database itself" in json.dumps(p2.http("GET", "/v1/mirror")), lambda: p2.http("GET", "/v1/mirror"))


@test
def rough_clients(p):
    """Nothing that a client sends may do harm to others."""
    ok = p.connect(); ok.admin.command("ping")
    body = bson.encode({"ping": 1, "$db": "admin"}); msg = lambda b, op=2013, flags=0: struct.pack("<iiiiI", 20 + len(b), 1, 0, op, flags) + b
    for b in (b"GET / HTTP/1.1\r\n\r\n", b"\xff" * 64, struct.pack("<iiii", 2**31 - 1, 1, 0, 2013), msg(b"\0" + body[:-3]), msg(b"\2" + body), msg(b"", 2012), msg(b"\0" + body, 2004), msg(b"\0" + struct.pack("<i", 2**30)), b"\x16\3\1", b""):
        s = socket.create_connection(("127.0.0.1", p.port)); s.sendall(b); s.shutdown(socket.SHUT_WR); s.settimeout(5); s.recv(100); s.close()
    s = socket.create_connection(("127.0.0.1", p.port))
    for x in msg(b"\0" + body): s.sendall(bytes([x]))
    r = s.recv(4096); assert "ok" in bson.decode(r[21:]); s.close()
    ok.admin.command("ping"); assert p.p.poll() is None
    assert "panicked" not in open(p.log).read()


def wait(f, what, seconds=10):
    end = time.time() + seconds
    while not (r := f()):
        if time.time() > end: raise AssertionError(f"not after {seconds} s: {what() if callable(what) else what}")
        time.sleep(0.01)
    return r


def follower(name, **o):
    p = Proxy(name, f'[invalidation]\nenabled = true\nuser = "{o.pop('user', 'follower')}"\npassword = "{PW}"\n' + o.pop("extra", ""), **o)
    if KIND != "one": wait(lambda: p.changes()["working"], p.changes, 30); time.sleep(1.3)  # Everything is announced twice at the start.
    return p


L = "sqlcache: ttl=1h"


def ends(f, change, name):
    """The stored result of f ends after the change; how long that took."""
    a = f(); eq(f(), a, name); change(); t = time.time(); wait(lambda: f() != a, f"{name}: still {str(a)[:200]}"); return time.time() - t


@test
def follows(_):
    """Whatever changes at the server, without the proxy, ends the results that have read it."""
    if KIND == "one":
        p = follower("follows"); wait(lambda: "single server without a log" in str(p.changes()), p.changes); return
    p = follower("follows"); cl = p.connect(); took = {}; d, q = app[BASE], cl[BASE]
    def go(name, f, *changes, show=None):
        for i, c in enumerate(changes): took[f"{name} {i}"] = ends(f, c, f"{name} {i}")
    rows = lambda c: (lambda: sorted((str(x) for x in through(c, cl).find({}, comment=L))))
    def crud():
        c = items(5); go("crud", rows(c), lambda: c.insert_one({"_id": 50}), lambda: c.update_one({"_id": 50}, {"$set": {"a": 1}}), lambda: c.replace_one({"_id": 50}, {"b": 1}), lambda: c.delete_one({"_id": 50}), lambda: c.delete_many({"g": 1}), lambda: c.insert_many([{"_id": 1000 + i} for i in range(1500)]), lambda: c.drop())
    def kinds():
        c = items(5); x = through(c, cl); w = lambda i: lambda: c.insert_one({"_id": i, "g": 1, "t": f"n{i}"})
        go("count", lambda: x.count_documents({}, comment=L), w(20)); go("distinct", lambda: sorted(x.distinct("t", comment=L)), w(21))
        go("aggregate", lambda: list(x.aggregate([{"$group": {"_id": None, "n": {"$sum": 1}}}], comment=L)), w(22))
    def views():
        c, o = items(5), items(5); d.command("create", c.name + "v", viewOn=c.name, pipeline=[{"$match": {"g": 1}}])
        d.command("create", c.name + "w", viewOn=c.name + "v", pipeline=[{"$lookup": {"from": o.name, "localField": "g", "foreignField": "_id", "as": "o"}}])
        f = lambda n: lambda: sorted(str(x) for x in q[n].find({}, comment=L))
        time.sleep(1); go("view", f(c.name + "v"), lambda: c.insert_one({"_id": 9, "g": 1})); go("view of a view", f(c.name + "w"), lambda: c.insert_one({"_id": 10, "g": 1}), lambda: o.update_one({"_id": 1}, {"$set": {"k": 1}}))
        go("redefined", f(c.name + "v"), lambda: root[BASE].command("collMod", c.name + "v", viewOn=c.name, pipeline=[{"$match": {"g": 0}}]))
        go("lookup", lambda: str(list(q[c.name].aggregate([{"$sort": {"_id": 1}}, {"$lookup": {"from": o.name, "pipeline": [{"$sort": {"_id": 1}}], "as": "o"}}], comment=L))), lambda: o.insert_one({"_id": 99}))
    def names():
        c = items(5, spread=False); n = c.name + "new"; go("renamed away", rows(c), lambda: c.rename(n)); o = d[n]
        go("renamed to", rows(c), lambda: o.rename(c.name))
        list(c.aggregate([{"$out": n}])); go("$out", lambda: sorted(str(x) for x in q[n].find({}, comment=L)), lambda: list(c.aggregate([{"$match": {"_id": 1}}, {"$out": n}])))
        e = BASE + "_drop"; app[e].x.insert_one({"_id": 1}); go("dropDatabase", lambda: cl[e].x.count_documents({}, comment=L), lambda: root.drop_database(e))
        u = items(1, spread=False); un = d["C" + u.name]; un.insert_one({"_id": 1}); go("capital letters", lambda: q[un.name].count_documents({}, comment=L), lambda: un.insert_one({"_id": 2}))
    def special():
        n = f"c{next(made)}"; d.create_collection(n, timeseries={"timeField": "at", "metaField": "m"}); s = d[n]; t = __import__("datetime").datetime(2027, 1, 1)
        add = lambda i: lambda: s.insert_one({"at": t, "m": 1, "v": i}); add(0)(); time.sleep(1)
        go("time series", lambda: q[n].count_documents({}, comment=L), add(1), add(2), lambda: s.delete_many({"m": 1}))
        n = f"c{next(made)}"; d.create_collection(n, capped=True, size=4096, max=3); s = d[n]; s.insert_many([{"_id": i} for i in range(3)]); time.sleep(1)
        go("capped", lambda: q[n].find_one({"_id": 0}, comment=L), lambda: s.insert_one({"_id": 3}))
        n = f"c{next(made)}"; d.create_collection(n, collation={"locale": "en", "strength": 2}); s = d[n]; s.insert_one({"_id": "a", "v": 1}); time.sleep(1)
        go("collation", lambda: q[n].find_one({"_id": "A"}, comment=L), lambda: s.update_one({"_id": "a"}, {"$set": {"v": 2}}))
    def transactions():
        c, o = items(5), items(5)
        def both():
            with app.start_session() as s:
                with s.start_transaction(): c.insert_one({"_id": 70}, session=s); o.insert_one({"_id": 70}, session=s)
        go("transaction", rows(c), both); eq(through(o, cl).count_documents({}, comment=L), 6)
    fs = [crud, kinds, views, names, special, transactions]; many(len(fs), lambda i: fs[i]())
    t = sorted(took.values()); print(f"     {len(t)} changes: median {t[len(t) // 2] * 1000:.0f} ms, longest {t[-1] * 1000:.0f} ms ({max(took, key=took.get)})", flush=True)
    assert p.changes()["working"]


@test
def single_documents(_):
    """A result for one document stays when others change."""
    if KIND == "one": return
    c = items(20); p = follower("documents"); q = through(c, p.connect()); calls = lambda: sum(x["backend_calls"] for x in p.patterns().values() if c.name in x["text"])
    fs = {"find": lambda: q.find_one({"_id": 1}, comment=L), "$in": lambda: list(q.find({"_id": {"$in": [1, 2]}}, comment=L).sort("_id", 1)), "count": lambda: q.count_documents({"_id": 1, "x": {"$exists": False}}, comment=L), "aggregate": lambda: list(q.aggregate([{"$match": {"_id": 1}}, {"$set": {"k": 1}}], comment=L))}
    a = {n: f() for n, f in fs.items()}; n = calls(); rest = lambda: q.count_documents({}, comment=L)
    for i in range(30): ends(rest, lambda: c.insert_one({"_id": 100 + i}), "all") if i % 10 == 0 else c.update_one({"_id": 5 + i % 10}, {"$inc": {"n": 1}})
    time.sleep(0.5); before = calls(); eq({n: f() for n, f in fs.items()}, a); eq(calls(), before, "asked the server again")
    for n, f in fs.items(): ends(f, lambda: c.update_one({"_id": 1}, {"$set": {"x": n}} if n != "aggregate" else {"$set": {"x": 1}}) if n != "count" else c.update_one({"_id": 1}, {"$unset": {"x": 1}}), n)
    ends(lambda: q.find_one({"_id": 7.0}, comment=L), lambda: c.update_one({"_id": 7}, {"$set": {"x": 1}}), "another type of number"); ends(lambda: q.find_one({"_id": 500}, comment=L), lambda: c.insert_one({"_id": bson.Int64(500)}), "not there yet")
    ends(lambda: q.find_one({"_id": 8}, comment=L), lambda: c.delete_one({"_id": 8}), "deleted"); ends(lambda: q.find_one({"_id": 600}, comment=L), lambda: c.insert_one({"_id": bson.Decimal128("600")}), "a decimal number")


@test
def lost_rights(_):
    if KIND == "one": return
    u, r = f"{BASE}u", f"{BASE}r"; c = items(3); root.admin.command("createRole", r, privileges=[], roles=[{"role": "read", "db": BASE}]); root.admin.command("createUser", u, pwd=PW, roles=[r])
    p = follower("rights"); cl = p.connect(u); f = lambda: through(c, cl).find_one({"_id": 1}, comment=L)["t"]; eq(f(), "row 1")
    root.admin.command("revokeRolesFromRole", r, roles=[{"role": "read", "db": BASE}])
    def gone():
        try: f(); return False
        except errors.OperationFailure as e: eq(e.code, 13); return True
    wait(gone, "still has the result", 15); root.admin.command("dropUser", u); root.admin.command("dropRole", r)


@test
def writes_all_the_time(_):
    """Under many changes, what is read is never older than the delay, and results are still confirmed."""
    if KIND == "one": return
    p = follower("busy"); c = items(50); q = through(c, p.connect()); end = time.time() + 6; last = {}; worst = [0.0]
    def write(k):
        n = 0
        while time.time() < end: n += 1; c.update_one({"_id": k}, {"$set": {"v": n, "at": time.time()}}); last.setdefault(k, {})[n] = time.time()
    def read(k):
        while time.time() < end:
            t = time.time(); r = q.find_one({"_id": k}, comment=L); v = r.get("v", 0); nxt = last.get(k, {}).get(v + 1)
            if nxt: worst[0] = max(worst[0], t - nxt)
            time.sleep(0.002)
    many(8, lambda i: (write if i < 4 else read)(i % 4)); print(f"     {sum(map(len, last.values())) / 6:.0f} changes/s, oldest result {worst[0] * 1000:.0f} ms behind", flush=True)
    assert worst[0] < 2, worst; s = p.changes(); assert s["working"], s


@test
def streams_break(_):
    """What was written while nobody followed is found, too."""
    if KIND == "one": return
    p = follower("breaks", user="follower2"); c = items(20); q = through(c, p.connect()); time.sleep(1)
    broken = lambda: open(p.log).read().count("following changes of")
    for i in range(3):
        fs = [lambda k=k: q.find_one({"_id": k}, comment=L)["n"] for k in range(20)]; [f() for f in fs]
        ops = lambda: list(root.admin.aggregate([{"$currentOp": {"allUsers": True, **({"localOps": True} if KIND == "sharded" else {})}}, {"$match": {"effectiveUsers.user": "follower2", "command.getMore": {"$exists": True}}}]))
        # Each waits for 0.3 s only, and may be over when we want to end it.
        n = broken(); wait(lambda: [root.admin.command("killOp", op=x["opid"]) for x in ops()] and broken() > n, "nothing was broken")
        c.update_many({}, {"$set": {"n": -i}})
        wait(lambda: {f() for f in fs} == {-i}, lambda: f"old results after a break: {p.changes()}", 15); wait(lambda: p.changes()["working"], p.changes, 15)


@test
def shared(_):
    """Two proxies with a cache node: what one has, the other finds, also in several parts; and both know what changes."""
    if not FDB: return print("     not run without FDB_CLUSTER_FILE: shared", flush=True)
    c = f'[shared]\nshare = "always"\n[fdb]\ncluster_file = "{FDB}"\nprefix = "{BASE}{KIND}"\n'; conf = f"{TMP}/node.toml"
    open(conf, "w").write(c[c.index("[fdb]"):] + f'[node]\nlisten = "127.0.0.1:{port()}"\nsize = "64MB"\nleave_time = "0s"\n')
    procs.append(subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "node", "-c", conf], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    follow = KIND != "one"; make = lambda i: follower(f"shared{i}", extra=c) if follow else Proxy(f"shared{i}", c)
    x = items(600); (a, b) = many(2, make); q, r = (through(x, k.connect()) for k in (a, b)); backend = lambda k: sum(d["backend_calls"] for d in k.patterns().values() if x.name + ".find(" in d["text"])
    wait(lambda: all(any(m["available"] for m in k.http("GET", "/v1/status")["shared_cache"]["nodes"]) for k in (a, b)), lambda: a.http("GET", "/v1/status"), 20)
    f = lambda q, **o: [(d["_id"], d["n"]) for d in q.find({}, comment=L, **o).sort("_id", 1)]; one = lambda q: q.find_one({"_id": 3}, comment=L)["n"]
    for name, g in {"one document": one, "parts": f, "small parts": lambda q: f(q, batch_size=150)}.items():
        v = g(q); time.sleep(0.5); n = backend(b); eq(g(r), v, name); eq(backend(b), n, f"{name}: asked the server")
    if follow:
        for k, (g, h) in enumerate(((q, r), (r, q))):
            x.update_one({"_id": 3}, {"$set": {"n": 100 + k}}); [wait(lambda: one(z) == 100 + k and f(z)[3][1] == 100 + k, "old result", 5) for z in (g, h)]
        eq(a.changes()["read_by_proxy"], b.changes()["read_by_proxy"], "one follows for both")


@test
def connections_of_some_age(_):
    """Busy ones, too: drivers repeat what they asked for on another connection, and nobody sees an error."""
    x = items(300); y = app[BASE][f"c{next(made)}"]; trx = KIND != "one"; y.insert_one({"_id": "first"}); P = Proxy("aged", 'connection_max_age = "2s"\n'); end = time.time() + 7; n = []; logins = lambda: P.http("GET", "/v1/status")["totals"]["sessions"]
    def busy(i):
        c = connect(P.port, maxPoolSize=2, retryWrites=trx); a, b = through(x, c), through(y, c); k = 0
        while time.time() < end:
            eq(a.find_one({"_id": 1})["t"], "row 1"); k += 1
            if trx: b.insert_one({"w": 1})
            if trx and k % 10 == 0:
                with c.start_session() as s, s.start_transaction(): b.insert_one({"w": 1}, session=s); time.sleep(0.02); b.insert_one({"w": 1}, session=s)
        n.append(k); c.close(); return k + 2 * (k // 10) if trx else 0
    with ThreadPoolExecutor(8) as z: done = list(z.map(busy, range(8)))
    if trx: eq(y.count_documents({"w": 1}), sum(done))
    # A result that is read slowly.
    c = connect(P.port, maxPoolSize=1); a = through(x, c); k = a.find({}, batch_size=100); [next(k) for _ in range(100)]; time.sleep(6); eq(len(list(k)), 200); c.close(); P.p.terminate(); print(f"      {sum(n)} rounds", flush=True)


@test
def replaced_under_load(_):
    """Another proxy takes over: writes are repeated by the driver, and no transaction fails."""
    x = items(5); y = app[BASE][f"c{next(made)}"]; trx = KIND != "one"; y.insert_one({"_id": "first"})
    def make(i):
        h = port(); q = Proxy(f"repl{i}", f'[health]\nlisten = "127.0.0.1:{h}"\n[shutdown]\ndelay = "1500ms"\ndrain = "6s"\n'); q.health = h; return q
    made_ = []
    def session(at):
        c = connect(at, maxPoolSize=1, retryWrites=trx); a, b = through(x, c), through(y, c); made_.append(c)
        def go():
            if trx:
                with c.start_session() as s, s.start_transaction(): eq(a.find_one({"_id": 1}, session=s)["t"], "row 1"); b.insert_one({"w": 1}, session=s)
                b.insert_one({"w": 1})
            eq(a.find_one({"_id": 1}, comment=T)["t"], "row 1")
        return go
    # The driver connects again by itself, so nobody has to.
    n = replaced(make, session, clients=20, again=False)
    if trx: eq(y.count_documents({"w": 1}), 2 * n["done"])
    print("    ", n, flush=True); [c.close() for c in made_]


p = Proxy("main")
picked = [t for t in TESTS if not args or t.__name__ in args]
bad = []


def run(t):
    s = time.time()
    try: t(p); print(f"ok   {t.__name__} ({time.time() - s:.1f} s)", flush=True)
    except BaseException: bad.append(t.__name__); print(f"FAIL {t.__name__}\n{traceback.format_exc()[-900:]}", flush=True)


many(6, lambda i: [run(t) for t in picked[i::6]])
if "panicked" in open(p.log).read(): bad.append("panic"); print([l for l in open(p.log) if "panicked" in l])
for d in root.list_database_names():
    if d.startswith(BASE): root.drop_database(d)
for u in ("app", "other", "team1", "team2", "reader", "follower", "follower2"): root.admin.command("dropUser", u)
root.admin.command("dropRole", "follow")
for x in root.admin.command("usersInfo")["users"]:
    if x["user"].startswith(BASE): root.admin.command("dropUser", x["user"])
for x in root.admin.command("rolesInfo")["roles"]:
    if x["role"].startswith(BASE): root.admin.command("dropRole", x["role"])
print(f"{KIND}: {len(picked) - len(bad)} of {len(picked)} ok" + (f", failed: {', '.join(bad)}" if bad else ""), flush=True)
os._exit((stop(), bool(bad))[1])
