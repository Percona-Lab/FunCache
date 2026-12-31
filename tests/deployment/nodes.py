#!/usr/bin/env python3
"""Cache nodes come and go at random under load. Is every answer right, does anybody have to wait, and what does the database notice?

  sudo nodes.py FUNCACHE_BINARY FDB_CLUSTER_FILE [--seconds 60] [--seed N] [--quiet]

Linux, Docker, python3 with pymysql. Three proxies that follow the changes in MySQL 8.4 (in a container, on 127.0.0.1), and 2 to 6 cache
nodes that are started, stopped, killed and frozen (as if the network was cut), one event every second or two. --quiet: the same load
without events, to compare. Half of the queries ask a table that never changes: after
a while, the database should only run what was lost with a node. The rest ask a table in which a row changes twice per second. An answer is wrong if it is
of another row, damaged, or older than a change that all proxies must know by now. Removes everything at the end."""
import argparse, collections, hashlib, json, os, random, secrets, shutil, signal, socket, subprocess, tempfile, threading, time, urllib.request
import pymysql

a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter); a.add_argument("bin"); a.add_argument("fdb"); a.add_argument("--seconds", type=int, default=60); a.add_argument("--seed", type=int, default=int(time.time())); a.add_argument("--quiet", action="store_true"); a.add_argument("--only", default="add,stop,kill,freeze,thaw,restart,both", help="kinds of events"); a.add_argument("--clients", type=int, default=24); A = a.parse_args()
D, ID, PW, ROWS, AGE = tempfile.mkdtemp(prefix="fcnodes-"), f"fcnodes{os.getpid()}", secrets.token_hex(12), 3000, 2.0; used = set(); rnd = random.Random(A.seed)
def port():
    while True:
        s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close()
        if p not in used: used.add(p); return p
P = port()
def connect(p, user="app"): return pymysql.connect(host="127.0.0.1", port=p, user=user, password=PW, database="shop" if user == "app" else None, autocommit=True, ssl_disabled=True, read_timeout=20)
def run(name, what, conf): open(f"{D}/{name}.toml", "w").write(conf); return subprocess.Popen([A.bin, what, "-c", f"{D}/{name}.toml"], stderr=open(f"{D}/{name}.log", "a"))
FDB = f'[fdb]\ncluster_file = "{A.fdb}"\nprefix = "{ID}"\n'

class Node:
    n = 0
    def __init__(self, at=None): Node.n += 1; self.name, self.port, self.state, self.size = f"node{Node.n}", at or port(), "up", rnd.choice([32, 64, 128]); self.begin()
    def begin(self): self.p = run(self.name, "node", FDB + f'[node]\nlisten = "127.0.0.1:{self.port}"\nsize = "{self.size}MB"\nleave_time = "5s"\n'); self.state = "up"

class Proxy:
    def __init__(self, i):
        self.port, self.admin = port(), port()
        self.p = run(f"proxy{i}", "serve", f'listen = "127.0.0.1:{self.port}"\nthreads = 2\n[backend]\naddress = "127.0.0.1:{P}"\n[cache]\nlocal_size = "2MB"\nmax_result = "500KB"\n[admin]\nlisten = "127.0.0.1:{self.admin}"\n'
                     f'[prefetch]\nenabled = false\n[invalidation]\nenabled = true\nuser = "reader"\npassword = "{PW}"\n[shared]\nshare = "always"\n{FDB}')
        for _ in range(100):
            try: connect(self.port).close(); return
            except pymysql.Error: time.sleep(0.1)
        raise SystemExit(open(f"{D}/proxy{i}.log").read())
    def get(self, what="status"): return json.load(urllib.request.urlopen(f"http://127.0.0.1:{self.admin}/v1/{what}"))

nodes, proxies, wrong, times, events, over = [], [], [], [], [], threading.Event(); committed = collections.defaultdict(list); lock = threading.Lock()
body = lambda i, v: hashlib.md5(f"{i}-{v}".encode()).hexdigest() * (1 + (i * 7919) % 97 * (40 if i % 50 == 0 else 1))

def writer():
    c = connect(P, "root").cursor(); r = random.Random(1); v = {}
    while not over.is_set():
        i = min(int(r.paretovariate(0.6)), ROWS); v[i] = v.get(i, 0) + 1; c.execute("update shop.t set v = %s, c = %s where id = %s", (v[i], body(i, v[i]), i))
        with lock: committed[i].append((time.time(), v[i]))
        time.sleep(0.5)

def client(k):
    r, c, mine = random.Random(k), None, []
    while not over.is_set():
        try:
            if c is None: conn = connect(proxies[k % 3].port); c = conn.cursor()
            i = min(int(r.paretovariate(0.5)), ROWS) if r.random() < 0.5 else r.randrange(1, ROWS + 1); table = "tf"[r.random() < 0.5]; t = time.time(); c.execute(f"/* sqlcache: ttl=1h */ select id, v, c from {table} where id = {i}"); x = c.fetchone(); dt = time.time() - t
        except pymysql.Error as e: wrong.append(("error", time.time(), k % 3, repr(e))); c = None; time.sleep(0.05); continue
        mine.append((t, dt * 1000))
        if not x or x[0] != i or x[2] != body(i, x[1]): wrong.append(("damaged", t, i, str(x)[:80]))
        with lock: least = max((v for at, v in committed[i] if at < t - AGE and table == "t"), default=0)
        if x and x[1] < least: wrong.append(("too old", t, i, f"version {x[1]}, {least} was there {AGE} s before"))
        time.sleep(0.004)
    with lock: times.extend(mine)

def disturb():
    began = time.time()
    while time.time() - began < A.seconds - 6:
        up = [n for n in nodes if n.state == "up"]; frozen = [n for n in nodes if n.state == "frozen"]; dead = [n for n in nodes if n.state == "dead"]
        can = (["add"] * 2 if len(up) < 6 else []) + (["stop", "kill", "freeze"] if len(up) > 2 else []) + ["thaw"] * 2 * bool(frozen) + ["restart"] * bool(dead) + ["both"] * (len(up) > 4)
        can = [x for x in can if x in A.only.split(",")]
        if not can: time.sleep(0.2); continue
        for what in {"both": ["kill", "stop"]}.get(e := rnd.choice(can), [e]):
            n = rnd.choice({"thaw": frozen, "restart": dead}.get(what, up))
            if n.state == "up" or what in ("thaw", "restart", "add"):
                if what == "add": n = Node(); nodes.append(n)
                elif what == "stop": n.p.terminate(); n.state = "left"
                elif what == "kill": n.p.kill(); n.state = "dead"
                elif what == "freeze": n.p.send_signal(signal.SIGSTOP); n.state = "frozen"
                elif what == "thaw": n.p.send_signal(signal.SIGCONT); n.state = "up"
                elif what == "restart": n.p.wait(); n.begin()
                events.append((time.time(), what, n.name))
        time.sleep(rnd.uniform(0.3, 2.5))
    for n in nodes:
        if n.state == "frozen": n.p.send_signal(signal.SIGCONT); n.state = "up"

try:
    open(os.open(f"{D}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w").write(f"MYSQL_ROOT_PASSWORD={PW}\n")
    subprocess.run(["docker", "run", "-d", "--name", ID, "--network", "host", "--env-file", f"{D}/env", "mysql:8.4", "--bind-address=127.0.0.1", f"--port={P}", "--mysqlx=OFF"], check=True, capture_output=True)
    for _ in range(200):
        try: time.sleep(0.5); r = connect(P, "root").cursor(); break
        except pymysql.Error: pass
    r.execute("create database shop"); r.execute("create table shop.t(id int primary key, v int not null, c mediumtext)"); r.execute("create user app@'%%' identified by '%s'" % PW if False else f"create user app@'%' identified by '{PW}'"); r.execute("grant select on shop.* to app@'%'")
    r.execute(f"create user reader@'%' identified by '{PW}'"); r.execute("grant replication slave, replication client on *.* to reader@'%'"); r.execute("grant select on *.* to reader@'%'")
    r.executemany("insert into shop.t values (%s, 0, %s)", [(i, body(i, 0)) for i in range(1, ROWS + 1)]); r.execute("create table shop.f like shop.t"); r.execute("insert into shop.f select * from shop.t")
    nodes += [Node() for _ in range(4)]; time.sleep(1); proxies += [Proxy(i) for i in range(3)]; time.sleep(3)
    T = [threading.Thread(target=f, args=x) for f, x in [(writer, ())] + [(client, (k,)) for k in range(A.clients)]]; t0 = time.time(); [t.start() for t in T]
    if A.quiet: time.sleep(A.seconds - 6)
    else: disturb()
    time.sleep(6); over.set(); [t.join() for t in T]; took = time.time() - t0
    r.execute("select sum(count_star) from performance_schema.events_statements_summary_by_digest where schema_name = 'shop' and digest_text like '%FROM `f` WHERE%'"); ran = int(r.fetchone()[0] or 0)
    # Now that all is quiet: a new result of one proxy is found by the others at once, for every key. Nothing is held up by what happened.
    late = []
    for i in range(1, 301):
        c = [connect(p.port).cursor() for p in proxies] if i == 1 else c; q = f"/* sqlcache: ttl=1h */ select id, v, 'after' from t where id = {i}"
        for x in c:
            t = time.time(); x.execute(q); x.fetchall(); late.append(time.time() - t)
        time.sleep(0.002)
    s = [p.get() for p in proxies]; t = {k: sum(x["totals"][k] for x in s) for k in ("queries", "hit_local", "hit_shared", "coalesced", "miss", "shared_errors")}; v = sorted(x[1] for x in times); n = len(v)
    up = {f"127.0.0.1:{x.port}" for x in nodes if x.state == "up"}; seen = [{x["address"] for x in y["shared_cache"]["nodes"] if x["available"]} for y in s]
    print(f"seed {A.seed}: {len(events)} events: {dict(collections.Counter(e[1] for e in events))}" + (f", at the end {len(up)} nodes" if up else ""))
    print(f"{n:,} answers in {took:.0f} s, {len(wrong)} wrong. From local memory {t['hit_local'] / t['queries']:.1%}, from cache nodes {t['hit_shared'] / t['queries']:.1%}, another client's query {t['coalesced'] / t['queries']:.1%}, database {t['miss'] / t['queries']:.1%}")
    print(f"table without changes: {ROWS:,} different queries, asked about {n // 2:,} times, run {ran:,} times = {ran / ROWS:.2f} per query")
    print(f"time: median {v[n // 2]:.2f} ms, 99% {v[int(n * .99)]:.1f}, 99.9% {v[int(n * .999)]:.1f}, 99.99% {v[int(n * .9999)]:.0f}, longest {v[-1]:.0f}; over 100 ms: {sum(x > 100 for x in v)}; failed requests to nodes {t['shared_errors']}")
    print(f"found at the node that had the key before: {sum(x['shared_cache']['found_at_previous_node'] for x in s)}; afterwards {len(late)} new queries: longest {max(late) * 1000:.0f} ms")
    for w in wrong[:10]: print("  WRONG", w[0], f"at {w[1] - t0:.2f} s", *w[2:], "| before it:", [(round(e[0] - w[1], 1), *e[1:]) for e in events if -4 < e[0] - w[1] <= 0])
    slow = sorted((x for x in times if x[1] > 250), key=lambda x: -x[1])[:5]
    for at, ms in slow: print(f"  slow: {ms:.0f} ms at {at - t0:.2f} s | before it:", [(round(e[0] - at, 1), *e[1:]) for e in events if -2 < e[0] - at <= ms / 1000])
    if any(x != up for x in seen): print("  WRONG: the proxies see", seen, "but there are", up); wrong.append(0)
    bad = [f for f in os.listdir(D) if f.endswith(".log") and "panicked" in open(f"{D}/{f}").read()]
    if bad: print("  WRONG: panics in", bad, *[l for f in bad for l in open(f"{D}/{f}") if "panicked" in l][:3]); wrong.append(0)
    if max(late) > 1: print("  WRONG: something was held up"); wrong.append(0)
    raise SystemExit(bool(wrong))
finally:
    over.set()
    for x in [*nodes, *proxies]:
        if x.p.poll() is None: x.p.kill()
    subprocess.run(["docker", "rm", "-fv", ID], capture_output=True)
    subprocess.run(["fdbcli", "-C", A.fdb, "--timeout", "10", "--exec", f"writemode on; clearrange {ID}/ {ID}0"], capture_output=True)
    if "KEEP" in os.environ: print("logs in", D)
    else: shutil.rmtree(D, ignore_errors=True)
