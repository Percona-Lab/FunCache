#!/usr/bin/env python3
"""MongoDB: primary and secondaries, failover, several mongos. Own servers, in Docker, on 127.0.0.1 with random passwords.

  mongotopology.py [IMAGE] [TEST...]    needs Docker, pymongo and target/debug/funcache (or FUNCACHE=...)"""
import atexit, base64, json, os, secrets, socket, subprocess, sys, tempfile, threading, time, traceback, urllib.request
from concurrent.futures import ThreadPoolExecutor
import pymongo
from pymongo import errors

args = sys.argv[1:]
IMAGE = args.pop(0) if args and ":" in args[0] else "mongo:8"
TMP, PW, NAME = tempfile.mkdtemp(), "pw" + secrets.token_hex(8), f"fcmtopo{os.getpid()}"
procs, names = [], []
L = "sqlcache: ttl=1h"


given, lock = set(), threading.Lock()


def port():
    while True:
        with socket.socket() as s, lock:
            s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]
            if p not in given: given.add(p); return p


@atexit.register
def stop():
    [p.kill() for p in procs]
    if names: subprocess.run(["docker", "rm", "-fv", *names], capture_output=True)


def wait(f, what, seconds=10, pause=0.02):
    end = time.time() + seconds
    while True:
        try:
            if r := f(): return r
            why = ""
        except (errors.PyMongoError, OSError) as e: why = str(e)[:300]
        if time.time() > end: raise AssertionError(f"not after {seconds} s: {what() if callable(what) else what} {why}")
        time.sleep(pause)


def many(n, f):
    with ThreadPoolExecutor(n) as x: return list(x.map(f, range(n)))


def eq(a, b, msg=""):
    if a != b: raise AssertionError(f"{msg}: {str(a)[:400]} != {str(b)[:400]}")


open(f"{TMP}/key", "w").write(base64.b64encode(secrets.token_bytes(48)).decode()); os.chmod(f"{TMP}/key", 0o444); os.chmod(TMP, 0o755)


def docker(*a): subprocess.run(["docker", *a], check=True, capture_output=True)
def run(*a):
    p = port(); n = f"{NAME}-{p}"; names.append(n)
    cmd = f"cp -f /key /tmp/key && chmod 400 /tmp/key && mkdir -p /tmp/db && exec {' '.join(a)}{' --dbpath /tmp/db' if a[0] == 'mongod' else ''} --port {p} --bind_ip 127.0.0.1 --keyFile /tmp/key"
    docker("run", "-d", "--name", n, "--network", "host", "--user", "999:999", "-v", f"{TMP}/key:/key:ro", "--entrypoint", "sh", IMAGE, "-c", cmd); return p


def direct(p, user="root", **o):
    return pymongo.MongoClient("127.0.0.1", p, directConnection=True, **{"serverSelectionTimeoutMS": 3000, "connectTimeoutMS": 2000, **(dict(username=user, password=PW) if user else {}), **o})


def start(name, n, *more, **conf):
    """A replica set with n members: their ports, the first is the primary."""
    ps = many(n, lambda _: run("mongod", "--replSet", name, "--oplogSize", "100", *more)); c = direct(ps[0], None)
    [wait(lambda: direct(p, None).admin.command("ping"), "start", 60) for p in ps]
    c.admin.command("replSetInitiate", {"_id": name, "members": [{"_id": i, "host": f"127.0.0.1:{p}", "priority": 2 if i == 0 else 1} for i, p in enumerate(ps)], "settings": {"electionTimeoutMillis": 2000, "heartbeatIntervalMillis": 500}, **conf})
    wait(lambda: c.admin.command("hello")["isWritablePrimary"], "a primary", 60); wait(lambda: c.admin.command("createUser", "root", pwd=PW, roles=["root"]), "root"); accounts(ps[0])
    wait(lambda: all(direct(p).admin.command("hello").get("secondary") for p in ps[1:]), "secondaries", 60); return ps


def accounts(p):
    a = direct(p).admin
    a.command("createUser", "app", pwd=PW, roles=["readWriteAnyDatabase"]); a.command("createUser", "follower", pwd=PW, roles=["readAnyDatabase", "clusterMonitor"])


class Proxy:
    def __init__(self, name, to, extra="", follow=True):
        self.port, self.admin, self.reads = port(), port(), port(); f = f"{TMP}/{name}"; self.log = f + ".log"
        follow = f'[invalidation]\nenabled = true\nuser = "follower"\npassword = "{PW}"\n' if follow else ""
        open(f + ".toml", "w").write(f'protocol = "mongodb"\nlisten = "127.0.0.1:{self.port}"\nbackend.address = {json.dumps([f"127.0.0.1:{p}" for p in to])}\nadmin.listen = "127.0.0.1:{self.admin}"\npolicy.file = "{f}.rules"\nreads.listen = "127.0.0.1:{self.reads}"\n{extra}\n{follow}')
        self.p = subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", f + ".toml"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT, env=os.environ | {"FUNCACHE_LOG": "funcache=debug"}); procs.append(self.p)
        wait(lambda: self.http("/v1/servers"), lambda: "FunCache does not start: " + open(self.log).read())
        if follow: wait(lambda: self.http("/v1/changes")[0]["working"], lambda: str(self.http("/v1/changes")) + open(self.log).read()[-1500:], 20); time.sleep(1.3)
    def http(self, path): return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{self.admin}{path}", timeout=10).read())
    def roles(self): return {int(s["address"].rsplit(":", 1)[1]): s["role"] for s in self.http("/v1/servers")}
    def connect(self, reads=False, **o): return pymongo.MongoClient("127.0.0.1", self.reads if reads else self.port, username="app", password=PW, serverSelectionTimeoutMS=20000, connectTimeoutMS=5000, **o)


def primary(ps):
    for p in ps:
        try:
            if direct(p, serverSelectionTimeoutMS=300).admin.command("hello")["isWritablePrimary"]: return p
        except errors.PyMongoError: pass


TESTS = []
def test(f): TESTS.append(f); return f


@test
def finds_servers():
    """One address is enough, also that of a secondary."""
    ps = start("f", 3); p = Proxy("f", [ps[2]]); wait(lambda: p.roles() == {ps[0]: "primary", ps[1]: "replica", ps[2]: "replica"}, p.roles)
    c = p.connect(); c.d.x.insert_one({"_id": 1, "v": 1}); eq(c.d.x.find_one({"_id": 1}, comment=L)["v"], 1)
    # The port for reads: results come from a secondary, and end with changes, too.
    r = p.connect(reads=True); wait(lambda: r.d.x.find_one({"_id": 1}), "on the secondary")
    before = direct(ps[1]).admin.command("serverStatus")["opcounters"]["query"] + direct(ps[2]).admin.command("serverStatus")["opcounters"]["query"]
    for _ in range(20): r.d.x.find_one({"_id": 1})
    after = direct(ps[1]).admin.command("serverStatus")["opcounters"]["query"] + direct(ps[2]).admin.command("serverStatus")["opcounters"]["query"]; assert after - before >= 20, (before, after)
    for i in range(20):
        c.d.x.update_one({"_id": 1}, {"$set": {"v": i + 10}}); [wait(lambda: q.d.x.find_one({"_id": 1}, comment=L)["v"] == i + 10, "old result", 3, 0.001) for q in (c, r)]
    try: r.d.x.insert_one({"_id": 2}); raise AssertionError("written to the port for reads")
    except errors.OperationFailure as e: assert "reading only" in str(e), e
    eq(list(r.d.x.aggregate([{"$count": "n"}]))[0]["n"], 1); eq(len(list(r.d.x.find({}, comment=L).batch_size(1))), 1)
    # A secondary that falls behind is not read any more.
    d = [direct(x) for x in ps[1:]]
    [x.admin.command("fsync", lock=True) for x in d[:1]]
    try:
        end = time.time() + 14
        while time.time() < end and ps[1] in {int(a.rsplit(":", 1)[1]) for a in reads(p)}: c.d.x.update_one({"_id": 1}, {"$inc": {"v": 1}}); time.sleep(0.1)
        assert ps[1] not in {int(a.rsplit(":", 1)[1]) for a in reads(p)}, p.http("/v1/servers"); v = c.d.x.find_one({"_id": 1})["v"]; wait(lambda: r.d.x.find_one({"_id": 1})["v"] == v, "the other secondary", 3)
    finally: d[0].admin.command("fsyncUnlock")
    wait(lambda: ps[1] in {int(a.rsplit(":", 1)[1]) for a in reads(p)}, "it comes back", 15)


def reads(p): return [s["address"] for s in p.http("/v1/servers") if s["role"] == "replica"]


@test
def failover():
    """The primary steps down, then dies, then is cut off; clients write and read all the time. Nothing that was confirmed
    may be missing, and no result may be older than what was confirmed before."""
    ps = start("o", 3); p = Proxy("o", ps); c = p.connect(w="majority", retryWrites=True); c.d.x.insert_one({"_id": 1, "v": 0}); stop_, done, gaps, wrong, failed = [False], [0], [], [], []
    def write():
        v = 0; last = time.time()
        while not stop_[0]:
            v += 1
            while not stop_[0]:
                try: c.d.x.update_one({"_id": 1}, {"$max": {"v": v}}); break
                except errors.PyMongoError as e: failed.append(f"{type(e).__name__} {str(e)[:150]}"); time.sleep(0.05)
            else: return
            now = time.time(); gaps.append((now - last, now)); last = now; done[0] = v; log.append((v, now)); time.sleep(0.005)
    log = []; dgaps = []; dc = pymongo.MongoClient([f"127.0.0.1:{x}" for x in ps], replicaSet="o", username="root", password=PW, w="majority", connectTimeoutMS=5000)
    def control():
        """The same without the proxy: how long the servers themselves take."""
        last = time.time()
        while not stop_[0]:
            try: dc.d.y.update_one({"_id": 1}, {"$inc": {"v": 1}}, upsert=True)
            except errors.PyMongoError: time.sleep(0.05); continue
            now = time.time(); dgaps.append((now - last, now)); last = now; time.sleep(0.005)
    def read(k):
        while not stop_[0]:
            t = time.time(); low = max([v for v, at in log[-400:] if at < t - 1.0], default=0)
            try: got = c.d.x.find_one({"_id": 1}, comment=L)["v"]
            except errors.PyMongoError: time.sleep(0.05); continue
            if got < low: wrong.append((got, low, t))
            time.sleep(0.003)
    ts = [threading.Thread(target=write), threading.Thread(target=control)] + [threading.Thread(target=read, args=(k,)) for k in range(4)]; [t.start() for t in ts]
    def step(name, f):
        time.sleep(1.5); old = primary(ps); before = done[0]; t = time.time(); f(old); new = wait(lambda: (x := primary([y for y in ps if y != old])) and x, f"{name}: a new primary", 30)
        wait(lambda: p.roles().get(new) == "primary", lambda: f"{name}: {p.roles()}", 15); wait(lambda: done[0] > before + 50, lambda: f"{name}: writes {failed[-3:]}, without the proxy: {dgaps[-1]}, now {time.time()}", 60)
        n = len(dgaps); wait(lambda: len(dgaps) > n + 50, f"{name}: writes without the proxy", 20); ours, theirs = (max(g for g, at in x if at > t) for x in (gaps, dgaps))
        print(f"     {name}: longest pause {ours:.1f} s, without the proxy {theirs:.1f} s", flush=True); return old
    def down(x):
        try: direct(x).admin.command("replSetStepDown", 20, secondaryCatchUpPeriodSecs=5)
        except errors.AutoReconnect: pass
    try:
        step("step down", down)
        time.sleep(4); x = step("killed", lambda x: docker("kill", f"{NAME}-{x}")); docker("start", f"{NAME}-{x}"); wait(lambda: direct(x).admin.command("hello")["secondary"] or direct(x).admin.command("hello")["isWritablePrimary"], "back", 30)
        time.sleep(3); x = step("not answering", lambda x: docker("pause", f"{NAME}-{x}")); docker("unpause", f"{NAME}-{x}"); time.sleep(3)
    finally: stop_[0] = True; [t.join() for t in ts]
    eq(wrong[:5], [], "old results"); v = wait(lambda: p.connect().d.x.find_one({"_id": 1})["v"], "reading"); assert v >= done[0], (v, done); print(f"     {done[0]} writes, {len(failed)} failed {failed[:2]}", flush=True)
    wait(lambda: p.http("/v1/changes")[0]["working"], lambda: str(p.http("/v1/changes")), 15); assert "panicked" not in open(p.log).read()


@test
def several_mongos():
    a, c = many(2, lambda i: start("ac"[i], 1, ("--shardsvr", "--configsvr")[i], **({"configsvr": True} if i else {})))
    m = [run("mongos", "--configdb", f"c/127.0.0.1:{c[0]}") for _ in range(2)]; [wait(lambda: direct(x).admin.command("ping"), "mongos", 60) for x in m]
    direct(m[0]).admin.command("addShard", f"a/127.0.0.1:{a[0]}"); p = Proxy("m", m); q = p.connect(); q.d.x.insert_one({"_id": 1, "v": 1}); eq(q.d.x.find_one({"_id": 1}, comment=L)["v"], 1)
    first = [k for k, r in p.roles().items() if r == "primary"][0]; docker("kill", f"{NAME}-{first}"); t = time.time()
    wait(lambda: q.d.x.update_one({"_id": 1}, {"$inc": {"v": 1}}).modified_count, "the other mongos", 15); print(f"     the other mongos after {time.time() - t:.1f} s", flush=True)
    wait(lambda: q.d.x.find_one({"_id": 1}, comment=L)["v"] == 2, "old result", 5); wait(lambda: p.http("/v1/changes")[0]["working"], lambda: str(p.http("/v1/changes")), 15)
    direct([x for x in m if x != first][0]).d.x.update_one({"_id": 1}, {"$set": {"v": 77}}); wait(lambda: q.d.x.find_one({"_id": 1}, comment=L)["v"] == 77, "follows through the other", 5)
    # Secondaries behind mongos: nobody knows how far they are behind, so such results are not kept while changes are followed.
    r = p.connect(reads=True, readPreference="secondaryPreferred"); [eq(r.d.x.find_one({"_id": 1}, comment=L)["v"], 77) for _ in range(3)]
    x = [x for x in p.http("/v1/queries?limit=100") if "d.x.find({_id: ?})" in x["text"]][0]; n = x["backend_calls"]; r.d.x.find_one({"_id": 1}, comment=L); eq([x for x in p.http("/v1/queries?limit=100") if x["id"] == x["id"] and "d.x.find({_id: ?})" in x["text"]][0]["backend_calls"], n + 1)


picked = [t for t in TESTS if not args or t.__name__ in args]; bad = []


def go(t):
    s = time.time()
    try: t(); print(f"ok   {t.__name__} ({time.time() - s:.1f} s)", flush=True)
    except BaseException: bad.append(t.__name__); print(f"FAIL {t.__name__}\n{traceback.format_exc()[-6000:]}", flush=True)


many(len(picked), lambda i: go(picked[i]))
print(f"{len(picked) - len(bad)} of {len(picked)} ok" + (f", failed: {', '.join(bad)}" if bad else ""), flush=True)
os._exit((stop(), bool(bad))[1])
