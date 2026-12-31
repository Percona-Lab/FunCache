#!/usr/bin/env python3
"""A small FunCache on each application server, reached through a Unix socket, and a cache node as the shared tier.

  sudo app_servers.py FUNCACHE_BINARY [--servers 4] [--rtt 0.5] [--seconds 8] [--out]

Linux, root, Docker, fdbserver and fdbcli, python3 with pymysql. Each application server, the database and the machine with the
cache node and FoundationDB is a network namespace of its own on a bridge without a way out; netem adds the delay of a network. Compares three set-ups with
the same load, then takes FoundationDB away, then the cache node. Removes everything at the end."""
import argparse, json, os, random, secrets, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time
import pymysql

a = argparse.ArgumentParser(); a.add_argument("bin"); a.add_argument("--servers", type=int, default=4); a.add_argument("--rtt", type=float, default=0.5, help="ms"); a.add_argument("--seconds", type=int, default=8)
a.add_argument("--worker", help=argparse.SUPPRESS); A = a.parse_args()
CONNS, FAST, SLOW, TTL = 6, 300, 20, "4s"
Q = {"fast": lambda k: f"/* sqlcache: ttl={TTL} */ select c from t where id = {k + 1}", "slow": lambda k: f"/* sqlcache: ttl={TTL} */ select sum(sqrt(a * {k + 1})), max(c) from big where a % 97 <> {k}"}


def worker(j):
    """The application on one server: keep-alive connections, each with a pause between queries."""
    j = json.loads(j); end = j["until"]; out = {"fast": [], "slow": [], "errors": 0}; L = threading.Lock()
    def run(i):
        r = random.Random(i + 100 * j["n"]); mine = {"fast": [], "slow": []}; bad = 0; s = None
        while time.time() < end:
            try:
                if s is None: c = pymysql.connect(**j["to"], user="app", password=j["pw"], database="shop", autocommit=True, ssl_disabled=True, read_timeout=20); s = c._sock
                kind = "slow" if r.random() < 0.05 else "fast"
                b = b"\3" + Q[kind](min(int(r.paretovariate(1.0)) - 1, (FAST if kind == "fast" else SLOW) - 1) if r.random() < 0.7 else r.randrange(FAST if kind == "fast" else SLOW)).encode()
                t = time.perf_counter(); s.sendall(struct.pack("<I", len(b)) + b); x = s.recv(65536); n = (time.perf_counter() - t) * 1000
                if x[4] == 255 or not x: raise OSError(x)
                mine[kind].append((time.time(), n))
            except (OSError, pymysql.Error, IndexError): bad += 1; s = None; time.sleep(0.01)
            time.sleep(0.002)
        with L: [out[k].extend(mine[k]) for k in mine]; out["errors"] += bad
    T = [threading.Thread(target=run, args=(i,)) for i in range(CONNS)]; [t.start() for t in T]; [t.join() for t in T]
    print(json.dumps(out))


if A.worker: worker(A.worker); sys.exit()

D, ID, PW = tempfile.mkdtemp(), f"fcd{os.getpid() % 10000}", secrets.token_hex(12)
def sh(*c, **k): return subprocess.run(c, check=k.pop("check", True), capture_output=True, text=True, **k).stdout
def inside(ns, *c, **k): return subprocess.Popen(["ip", "netns", "exec", ns, *c], **k)
started, spaces = [], []
def net(ns, ip, delay=0):
    v = f"{ID}{len(spaces)}"; spaces.append(ns); sh("ip", "netns", "add", ns); sh("ip", "link", "add", v, "type", "veth", "peer", "name", "eth0", "netns", ns); sh("ip", "link", "set", v, "master", ID, "up")
    for c in (["addr", "add", f"{ip}/24", "dev", "eth0"], ["link", "set", "eth0", "up"], ["link", "set", "lo", "up"]): sh("ip", "-n", ns, *c)
    if delay: sh("tc", "-n", ns, "qdisc", "add", "dev", "eth0", "root", "netem", "delay", f"{delay}ms")
def clean():
    for p in started: p.kill()
    sh("docker", "rm", "-fv", ID, check=False)
    for n in spaces: sh("ip", "netns", "del", n, check=False)
    sh("ip", "link", "del", ID, check=False); shutil.rmtree(D, ignore_errors=True)


def fdb():
    p = inside(f"{ID}-fdb", shutil.which("fdbserver") or "/usr/sbin/fdbserver", "-p", "10.77.9.3:4500", "-C", f"{D}/fdb.cluster", "-d", f"{D}/fdb", "-L", f"{D}/fdb", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); started.append(p); return p


def node(prefix):
    f = f"{D}/node{prefix}"; open(f + ".toml", "w").write(f'[fdb]\ncluster_file = "{D}/fdb.cluster"\nprefix = "{prefix}"\n[node]\nlisten = "10.77.9.3:3390"\nsize = "256MB"\n')
    p = inside(f"{ID}-fdb", A.bin, "node", "-c", f + ".toml", stderr=open(f + ".log", "a")); started.append(p); time.sleep(1); return p


class App:
    def __init__(self, n, more, name):
        self.ns, self.sock = f"{ID}-app{n}", f"{D}/app{n}.sock"
        f = f"{D}/{name}{n}"; open(f + ".toml", "w").write(f"""listen = ["{self.sock}", "127.0.0.1:3307"]
threads = 2
[backend]
address = "10.77.9.2:3306"
[cache]
local_size = "32MB"
[admin]
listen = "127.0.0.1:3380"
{more}""")
        self.log = f + ".log"; self.p = inside(self.ns, A.bin, "serve", "-c", f + ".toml", stderr=open(self.log, "w"), stdout=subprocess.DEVNULL); started.append(self.p)
        for _ in range(200):
            if os.path.exists(self.sock) and self.p.poll() is None: break
            time.sleep(0.05)
        else: raise Exception(open(self.log).read())
    def totals(self): return json.loads(sh("ip", "netns", "exec", self.ns, "curl", "-s", "127.0.0.1:3380/v1/status"))["totals"]
    def memory(self): return int(next(l for l in open(f"/proc/{self.p.pid}/status") if l.startswith("VmRSS")).split()[1]) >> 10
    def stop(self): self.p.terminate(); self.p.wait(); os.path.exists(self.sock) and os.remove(self.sock)


def db(q): c = pymysql.connect(unix_socket=f"{D}/my/mysqld.sock", user="root", password=PW, autocommit=True).cursor(); c.execute(q); return c.fetchall()
def ran():
    n = {"fast": 0, "slow": 0}
    for t, c in db("select digest_text, count_star from performance_schema.events_statements_summary_by_digest where schema_name = 'shop' and digest_text like 'SELECT%'"): n["slow" if "big" in t else "fast"] += c if "FROM" in t else 0
    return n
def load(apps, seconds, tcp=False):
    until = time.time() + seconds
    P = [inside(x.ns, sys.executable, __file__, "-", "--worker", json.dumps({"n": i, "pw": PW, "until": until, "to": {"host": "127.0.0.1", "port": 3307} if tcp else {"unix_socket": x.sock}}), stdout=subprocess.PIPE, text=True) for i, x in enumerate(apps)]
    r = [json.loads(p.communicate()[0]) for p in P]
    return {k: sorted(sum((x[k] for x in r), [])) for k in ("fast", "slow")} | {"errors": sum(x["errors"] for x in r)}
def pct(v, p): v = sorted(x[1] for x in v); return v[min(int(len(v) * p), len(v) - 1)] if v else 0


try:
    sh("ip", "link", "add", ID, "type", "bridge"); sh("ip", "link", "set", ID, "up"); net(f"{ID}-db", "10.77.9.2"); net(f"{ID}-fdb", "10.77.9.3")
    for i in range(A.servers): net(f"{ID}-app{i}", f"10.77.9.{10 + i}", A.rtt)
    os.makedirs(f"{D}/fdb"); os.makedirs(f"{D}/my"); os.chmod(D, 0o755); os.chmod(f"{D}/my", 0o777)
    open(f"{D}/fdb.cluster", "w").write("test:test@10.77.9.3:4500"); server = fdb()
    open(os.open(f"{D}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w").write(f"MYSQL_ROOT_PASSWORD={PW}\nMYSQL_ROOT_HOST=localhost\n")
    # Its network is ours, so that it is reachable from nowhere else.
    sh("docker", "run", "-d", "--name", ID, "--network", "none", "--env-file", f"{D}/env", "-v", f"{D}/my:/var/run/mysqld", "mysql:8.4", "--innodb-buffer-pool-size=512M", "--skip-log-bin")
    for _ in range(300):
        try: db("select 1"); time.sleep(1); db("select 1"); break
        except pymysql.Error: time.sleep(0.3)
    pid = sh("docker", "inspect", "-f", "{{.State.Pid}}", ID).strip(); sh("ip", "netns", "del", f"{ID}-db"); spaces.remove(f"{ID}-db"); sh("ip", "netns", "attach", f"{ID}-my", pid); spaces.append(f"{ID}-my")
    sh("ip", "link", "add", f"{ID}m", "type", "veth", "peer", "name", "eth0", "netns", f"{ID}-my"); sh("ip", "link", "set", f"{ID}m", "master", ID, "up"); sh("ip", "-n", f"{ID}-my", "addr", "add", "10.77.9.2/24", "dev", "eth0"); sh("ip", "-n", f"{ID}-my", "link", "set", "eth0", "up")
    db("create database shop"); db("set session cte_max_recursion_depth = 1000000"); db("create table shop.t(id int primary key, c varchar(300))"); db("create table shop.big(id int primary key, a int, c char(20))")
    db("insert into shop.t with recursive x(i) as (select 1 union all select i + 1 from x where i < 1000) select i, repeat(md5(i), 6) from x"); db("insert into shop.big select t.id * 1000 + u.id, t.id + u.id, 'x' from shop.t t join shop.t u on t.id <= 250")
    db(f"create user app@'10.77.9.%' identified by '{PW}'"); db("grant select on shop.* to app@'10.77.9.%'")
    sh("ip", "netns", "exec", f"{ID}-app0", "fdbcli", "-C", f"{D}/fdb.cluster", "--timeout", "20", "--exec", "configure new single memory")
    print(f"{A.servers} application servers with {CONNS} connections each, network round trip {A.rtt} ms, {A.seconds} s each after 5 s of the same load\n")
    print(f"{'':32}{'fast queries: median, 99%, runs':>38}{'slow queries: median, 99%, runs':>40}  errors")
    shared = f'[fdb]\ncluster_file = "{D}/fdb.cluster"\n'
    def show(name, r, n): print(f"{name:32}" + "".join(f"{pct(r[k], .5):.2f} ms {pct(r[k], .99):8.2f} ms {f'{n[k]:,} of {len(r[k]):,}' if n else '':>16}".rjust(38 if k == 'fast' else 40) for k in ("fast", "slow")) + f"{r['errors']:8}", flush=True)
    for name, more in (("no shared tier", ""), ("shared where worth it (default)", shared), ("everything shared", '[shared]\nshare = "always"\n' + shared)):
        keeper = node(len(name)) if more else None
        apps = [App(i, more + f'prefix = "{len(name)}"\n' * bool(more), name.split()[0]) for i in range(A.servers)]
        load(apps, 5); b = ran(); r = load(apps, A.seconds); n = ran(); show(name, r, {k: n[k] - b[k] for k in n})
        if name.startswith("shared"):
            r = load(apps, 4, tcp=True); print(f"{'  the same over TCP, 127.0.0.1':32}{pct(r['fast'], .5):18.2f} ms {pct(r['fast'], .99):8.2f} ms")
            print(f"  memory of each FunCache: {max(x.memory() for x in apps)} MB")
            # Without FoundationDB: does the application notice?
            t0 = time.time(); threading.Timer(2, lambda: server.kill()).start(); threading.Timer(8, lambda: globals().update(server=fdb())).start(); b = ran(); r = load(apps, 12); n = ran()
            for what, x, y in (("before", 0, 2), ("without FoundationDB", 2, 8), ("after its return", 9, 12)): show("  " + what, {k: [z for z in r[k] if x <= z[0] - t0 < y] for k in ("fast", "slow")} | {"errors": r["errors"]}, None)
            print(f"  runs in these 12 s: {n['fast'] - b['fast']} fast, {n['slow'] - b['slow']} slow", flush=True)
            # Without the only cache node.
            back = lambda: globals().update(keeper=node(len(name))); t0 = time.time(); threading.Timer(2, lambda: keeper.kill()).start(); threading.Timer(8, back).start(); r = load(apps, 12)
            for what, x, y in (("before", 0, 2), ("without the cache node", 2, 8), ("after its return", 9, 12)): show("  " + what, {k: [z for z in r[k] if x <= z[0] - t0 < y] for k in ("fast", "slow")} | {"errors": r["errors"]}, None)
        if name.startswith("shared"):
            server.kill(); server.wait(); apps[0].stop(); t0 = time.time(); apps[0] = App(0, more + f'prefix = "{len(name)}"\n', "again")
            r = load(apps[:1], 3); print(f"  restarted without FoundationDB: listens after {r['fast'][0][0] - t0 if r['fast'] else -1:.1f} s, {len(r['fast'])} answers, {r['errors']} errors"); why = lambda: {k: v for k, v in apps[0].totals()["not_cached"].items() if v}
            print("    not cached:", why()); server = fdb(); time.sleep(4); b = apps[0].totals()["hit_local"]; load(apps[:1], 2); print(f"  FoundationDB is back: {apps[0].totals()['hit_local'] - b} answers from the cache")
        [x.stop() for x in apps]
        if keeper: keeper.kill(); keeper.wait()
finally: clean()
