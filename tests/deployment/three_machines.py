#!/usr/bin/env python3
"""Three machines, each with a cache node and a member of one FoundationDB cluster that keeps two copies. Each is lost once.

  sudo three_machines.py FUNCACHE_BINARY

Linux, Docker, fdbserver and fdbcli, python3 with pymysql. Everything runs on 127.0.0.1; a "machine" is a cache node and an fdbserver
that are killed together. Two proxies ask for results all the time. Checks that every query is answered and that rules still
change while a machine is away. Removes everything at the end."""
import json, os, secrets, shutil, socket, subprocess, sys, tempfile, threading, time, urllib.request
import pymysql

BIN, D, ID, PW, N, used = sys.argv[1], tempfile.mkdtemp(prefix="fcthree-"), f"fcthree{os.getpid()}", secrets.token_hex(12), 2000, set()
def port():
    while True:
        s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close()
        if p not in used: used.add(p); return p
P, F = port(), f"{D}/fdb.cluster"; started = []
def run(name, *c): p = subprocess.Popen(c, stdout=open(f"{D}/{name}.log", "a"), stderr=subprocess.STDOUT); started.append(p); return p
def connect(p, user="app"): return pymysql.connect(host="127.0.0.1", port=p, user=user, password=PW, database="shop" if user == "app" else None, autocommit=True, ssl_disabled=True, read_timeout=20)
def cli(x): return subprocess.run(["fdbcli", "-C", F, "--timeout", "30", "--exec", x], capture_output=True, text=True).stdout
FDB = f'[fdb]\ncluster_file = "{F}"\nprefix = "x"\n'

class Machine:
    def __init__(self, i): self.i, self.fdb, self.node = i, port(), port()
    def begin(self, node=True):
        os.makedirs(f"{D}/fdb{self.i}", exist_ok=True); z = f"m{self.i}"; own = f"{D}/fdb{self.i}.cluster"
        if not os.path.exists(own): shutil.copy(F, own)
        self.p = [run(f"fdb{self.i}", shutil.which("fdbserver") or "/usr/sbin/fdbserver", "-p", f"127.0.0.1:{self.fdb}", "-C", own, "-d", f"{D}/fdb{self.i}", "-L", f"{D}/fdb{self.i}", "-m", "2GiB", "--cache-memory", "256MiB", "--locality-machineid", z, "--locality-zoneid", z)]
        if node: self.cache()
    def cache(self): open(f"{D}/node{self.i}.toml", "w").write(FDB + f'[node]\nlisten = "127.0.0.1:{self.node}"\nsize = "64MB"\n'); self.p.append(run(f"node{self.i}", BIN, "node", "-c", f"{D}/node{self.i}.toml"))
    def lose(self): [p.kill() for p in self.p]; [p.wait() for p in self.p]

class Proxy:
    def __init__(self, i):
        self.port, self.admin = port(), port()
        open(f"{D}/proxy{i}.toml", "w").write(f'listen = "127.0.0.1:{self.port}"\nthreads = 2\n[backend]\naddress = "127.0.0.1:{P}"\n[cache]\nlocal_size = "1MB"\n[prefetch]\nenabled = false\n[admin]\nlisten = "127.0.0.1:{self.admin}"\n[shared]\nshare = "always"\n{FDB}'); run(f"proxy{i}", BIN, "serve", "-c", f"{D}/proxy{i}.toml")
    def http(self, how, what, body=None): return json.loads(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{self.admin}/v1/{what}", method=how, data=body and json.dumps(body).encode(), headers={"content-type": "application/json"}), timeout=20).read() or b"null")

try:
    M = [Machine(i) for i in range(3)]; open(F, "w").write(f"test:test@127.0.0.1:{M[0].fdb}"); [m.begin(node=False) for m in M]; time.sleep(1)
    print(cli("configure new double ssd").strip()); time.sleep(2); print(cli("coordinators " + " ".join(f"127.0.0.1:{m.fdb}" for m in M)).strip()); [m.cache() for m in M]
    open(os.open(f"{D}/env", os.O_WRONLY | os.O_CREAT, 0o600), "w").write(f"MYSQL_ROOT_PASSWORD={PW}\nMYSQL_ROOT_HOST=%\n")
    subprocess.run(["docker", "run", "-d", "--name", ID, "-p", f"127.0.0.1:{P}:3306", "--env-file", f"{D}/env", "mysql:8.4", "--skip-log-bin", "--innodb-buffer-pool-size=256M"], check=True, capture_output=True)
    for _ in range(300):
        try: connect(P, "root").close(); time.sleep(1); r = connect(P, "root").cursor(); break
        except pymysql.Error: time.sleep(0.3)
    for q in ("create database shop", "set session cte_max_recursion_depth = 100000", "create table shop.t(id int primary key, c varchar(300))", f"insert into shop.t with recursive x(i) as (select 1 union all select i + 1 from x where i < {N}) select i, repeat(md5(i), 6) from x", f"create user app@'%' identified by '{PW}'", "grant select on shop.* to app@'%'"): r.execute(q)
    X = [Proxy(0), Proxy(1)]; time.sleep(2); over, times, bad = threading.Event(), [], []
    def client(k):
        c, i = None, k * 37
        while not over.is_set():
            i = (i + 7) % N; t = time.time()
            try: c = c or connect(X[k % 2].port).cursor(); c.execute(f"/* sqlcache: ttl=1h */ select id from t where id = {i + 1}"); assert c.fetchone() == (i + 1,); times.append((t, time.time() - t))
            except Exception as e: bad.append(repr(e)); c = None; time.sleep(0.1)
    T = [threading.Thread(target=client, args=(k,)) for k in range(8)]; [t.start() for t in T]; time.sleep(8)
    ran = lambda: sum(x.http("GET", "status")["totals"]["miss"] for x in X)
    def rule():
        """How long until a rule made on one proxy holds on the other."""
        t = time.time(); name = "u%d" % int(t * 1000); X[0].http("PUT", "rules/users/" + name, {"ttl": "60s"})
        while name not in json.dumps(X[1].http("GET", "rules")): assert time.time() - t < 20, "the rule did not arrive"; time.sleep(0.02)
        return time.time() - t
    print(f"\n{N} results on 3 cache nodes. A rule reaches the other proxy after {rule() * 1000:.0f} ms", flush=True)
    for m in M:
        b, t = ran(), time.time(); m.lose(); time.sleep(8); k = rule(); lost, away = ran() - b, time.time(); m.begin(); time.sleep(6); y = sorted(d for s, d in times if s >= t)
        print(f"machine {m.i + 1} lost: {lost:,} results run again ({lost / N:.0%}); longest answer {y[-1] * 1000:.0f} ms, 99.9% {y[int(len(y) * .999)] * 1000:.1f} ms of {len(y):,}; failed {len(bad)}; a rule while it is away: {k * 1000:.0f} ms", flush=True)
        for _ in range(60):
            if "Healthy" in cli("status"): break
            time.sleep(1)
        else: print("not healthy again:", cli("status")[-1500:])
    over.set(); [t.join() for t in T]; print("failed queries:", len(bad), bad[:3]); sys.exit(bool(bad))
finally:
    for p in started: p.kill()
    subprocess.run(["docker", "rm", "-fv", ID], capture_output=True)
    if os.environ.get("KEEP"): print("logs in", D)
    else: shutil.rmtree(D, ignore_errors=True)
