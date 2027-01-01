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

args = sys.argv[1:]
KIND = args.pop(0) if args and args[0] in ("one", "rs", "sharded") else "rs"
IMAGE = args.pop(0) if args and ":" in args[0] else "mongo:8"
TMP, PW, NAME = tempfile.mkdtemp(), "pw" + secrets.token_hex(8), f"fcmongo{os.getpid()}"
procs, names = [], []


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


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


def start():
    """The servers, as `KIND` says: where to connect."""
    key = f"{TMP}/key"
    open(key, "w").write(base64.b64encode(secrets.token_bytes(48)).decode()); os.chmod(key, 0o444); os.chmod(TMP, 0o755)
    def run(*a):
        p = port(); n = f"{NAME}-{p}"; names.append(n)
        # Root in the container may read the key, and the server wants nobody else to.
        cmd = f"cp /key /tmp/key && chmod 400 /tmp/key && exec {' '.join(a)} --port {p} --bind_ip 127.0.0.1 --keyFile /tmp/key"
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
app = connect()
if KIND == "sharded": root.admin.command("enableSharding", BASE)


class Proxy:
    def __init__(self, name, extra="", rules="", to=None):
        self.name, self.port, self.admin = name, port(), port()
        f = f"{TMP}/{name}"
        open(f + ".rules", "w").write(rules)
        open(f + ".toml", "w").write(f'protocol = "mongodb"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = "127.0.0.1:{to or DB}"\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\n{extra}')
        self.log = f + ".log"
        self.p = subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT, env=os.environ | {"RUST_LOG": "funcache=debug"})
        procs.append(self.p)
        for _ in range(200):
            try: socket.create_connection(("127.0.0.1", self.admin), 1).close(); return
            except OSError: time.sleep(0.05)
        sys.exit("FunCache does not start: " + open(self.log).read())

    def connect(self, user="app", **o): return connect(self.port, user, **o)

    def http(self, method, path, body=None):
        r = urllib.request.Request(f"http://127.0.0.1:{self.admin}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"}, method=method)
        b = urllib.request.urlopen(r, timeout=10).read(); return json.loads(b) if b else None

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
for u in ("app", "other", "team1", "team2", "reader"): root.admin.command("dropUser", u)
print(f"{KIND}: {len(picked) - len(bad)} of {len(picked)} ok" + (f", failed: {', '.join(bad)}" if bad else ""), flush=True)
os._exit((stop(), bool(bad))[1])
