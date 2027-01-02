#!/usr/bin/env python3
"""memory.py IMAGE [SECONDS] [MEMORY]: a proxy in a container with a hard limit of memory lives through 2,000 connections that
read results of 1 KB to 8 MB, some of them slowly. Without memory.limit it is killed sooner or later. Needs Docker and pymysql."""
import json, os, random, resource, secrets, selectors, ssl, subprocess, sys, tempfile, time, urllib.request
import pymysql
from ports import free_port

image, seconds, memory = sys.argv[1], int((sys.argv[2:] or [60])[0]), (sys.argv[3:] or ["512m"])[0]
CONNECTIONS, ROWS = int(os.environ.get("CONNECTIONS", 2000)), 3000
LIMIT, SIZE = os.environ.get("LIMIT", '"auto"'), os.environ.get("SIZE", "60%")
resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, resource.getrlimit(resource.RLIMIT_NOFILE)[1]),) * 2)
id_, pw = f"fcmemory{os.getpid()}", secrets.token_hex(8)
db, port, admin = free_port(), free_port(), free_port()
run = lambda *a, **k: subprocess.run(a, check=True, capture_output=True, text=True, **k).stdout.strip()


def connect(p, wait=120, **how):
    end = time.time() + wait
    while True:
        try: return pymysql.connect(host="127.0.0.1", port=p, user="root", password=pw, autocommit=True, **how)
        except pymysql.err.OperationalError:
            if time.time() > end: raise
            time.sleep(0.5)


def http(path):
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{admin}{path}", timeout=5))


class Client:
    """Reads the answer without keeping it, and knows where it ends."""
    def __init__(self, i):
        # Every other one is encrypted.
        self.tls = i % 2 == 1; slow = i % 40 == 0
        self.c = connect(port, 20, **({} if self.tls else {"ssl_disabled": True})); assert hasattr(self.c._sock, "pending") == self.tls; self.s = self.c._sock; self.s.setblocking(False); self.slow, self.next, self.out = slow, 0.0, None

    def ask(self, n):
        sql = f"/* sqlcache: ttl=5s */ select b from m.t where id = {n}".encode(); self.out = n; self.asked = time.time(); self.head, self.left, self.ends, self.bytes = b"", 0, 0, 0
        self.s.send((len(sql) + 1).to_bytes(3, "little") + b"\0\x03" + sql)

    def read(self):
        """True at the end."""
        try: data = self.s.recv(8192 if self.slow else 1 << 20)
        except (BlockingIOError, ssl.SSLWantReadError): return False
        if not data: raise Exception(f"connection {self.c.thread_id()} was closed ({'slow' if self.slow else 'fast'}, {self.bytes:,} bytes of result {self.out}, asked {time.time() - self.asked:.1f} s ago)")
        self.bytes += len(data); at = 0
        while at < len(data):
            if self.left:
                skip = min(self.left, len(data) - at); self.left -= skip; at += skip; continue
            # Header of the packet, and its first byte.
            n = min(5 - len(self.head), len(data) - at); self.head += data[at:at + n]; at += n
            if len(self.head) == 5:
                size, kind = int.from_bytes(self.head[:3], "little"), self.head[4]
                if kind == 0xff: raise Exception("the query failed")
                self.ends += kind == 0xfe and size < 9; self.left = size - 1; self.head = b""
                if self.ends == 2 and not self.left: return True
        return self.ends == 2 and not self.left


def main(t):
    with open(f"{t}/env", "w") as f: f.write(f"MYSQL_ROOT_PASSWORD={pw}\nMYSQL_ROOT_HOST=%\n")
    run("docker", "run", "-d", "--name", f"{id_}-db", "--network", "host", "--env-file", f"{t}/env", "mysql:8.4", f"--port={db}", "--bind-address=127.0.0.1",
        "--mysqlx=OFF", f"--max-connections={CONNECTIONS + 100}", "--innodb-buffer-pool-size=1G", "--max-allowed-packet=64M", "--skip-log-bin", "--performance-schema=OFF", "--log-error-verbosity=3",
        # Otherwise it ends connections of the slow clients when this machine is busy, as it does without FunCache.
        "--net-write-timeout=3600")
    with open(f"{t}/c.toml", "w") as f:
        f.write(f'listen = "127.0.0.1:{port}"\n[backend]\naddress = "127.0.0.1:{db}"\n[admin]\nlisten = "127.0.0.1:{admin}"\n'
                f'[cache]\nlocal_size = "{SIZE}"\n' + (f"[memory]\nlimit = {LIMIT}\n" if LIMIT else ""))
    os.chmod(t, 0o755); os.chmod(f"{t}/c.toml", 0o644)
    r = random.Random(7); c = connect(db).cursor(); c.execute("create database m"); c.execute("create table m.t (id int, n int, b text character set latin1, primary key (id, n))")
    sizes = [int(min(8 << 20, max(1024, r.lognormvariate(9.7, 1.6)))) for _ in range(ROWS)]; sizes[7] = 8 << 20; sizes[8] = 1024
    # In rows of 32 KB: with a single one, MySQL would keep 8 MB for each connection.
    rows = [(i, k, i, min(1024, n // 32 - k * 1024)) for i, n in enumerate(sizes) for k in range(-(-n // (32 << 10)))]
    for k in range(0, len(rows), 200): c.executemany("insert into m.t values (%s, %s, repeat(md5(%s), %s))", rows[k:k + 200])
    print(f"{ROWS} results, {sum(sizes) >> 20} MB, the largest {max(sizes) >> 20} MB", flush=True)
    run("docker", "run", "-d", "--name", f"{id_}-proxy", "--network", "host", "--read-only", "--memory", memory, "--memory-swap", memory, "--ulimit", "nofile=30000:30000", "-e", f"FUNCACHE_LOG={os.environ.get('FUNCACHE_LOG', 'info,funcache::mysql::session=debug')}",
        "-v", f"{t}/c.toml:/etc/funcache.toml:ro", image, "serve", "-c", "/etc/funcache.toml")
    try: connect(port, 20).close()
    except pymysql.err.OperationalError as e: sys.exit(f"{e}\n" + subprocess.run(["docker", "logs", f"{id_}-proxy"], capture_output=True, text=True).stderr)
    clients = [Client(i) for i in range(CONNECTIONS)]; sel = selectors.DefaultSelector()
    for x in clients: sel.register(x.s, selectors.EVENT_READ, x); x.ask(r.randrange(ROWS))
    begin = said = time.time(); answers = volume = 0; top = 0; short = set(); waiting = []; slowest = 0
    try:
        while (now := time.time()) < begin + seconds:
            for key, _ in sel.select(0.05):
                x = key.data
                done = x.read()
                # What was decrypted already does not wake us up.
                while not done and x.tls and x.s.pending(): done = x.read()
                if done:
                    assert sizes[x.out] // 32 * 32 < x.bytes < sizes[x.out] * 1.001 + 300, (x.out, sizes[x.out], x.bytes)
                    answers += 1; volume += x.bytes
                    # Popular ones more often, but all of them now and then.
                    x.ask(int(ROWS * r.random() ** 3))
                elif x.slow: sel.unregister(x.s); waiting.append((now + 0.02, x))
            while waiting and waiting[0][0] <= now: x = waiting.pop(0)[1]; sel.register(x.s, selectors.EVENT_READ, x)
            if now > said + 1:
                said = now; t0 = time.time(); s = http("/v1/state"); m = http("/v1/status")["memory"]; slowest = max(slowest, time.time() - t0)
                top = max(top, m.get("counted") or m["process"]); short |= {p["message"] for p in s["problems"] if p["code"] == "MemoryShort"}
                if int(now - begin) % max(10, seconds // 20) == 0:
                    print(f"{now - begin:5.0f} s: {answers:,} answers, {volume >> 30} GB; memory {({k: v >> 20 for k, v in m.items() if v})}", flush=True)
    except Exception as e:
        print(f"after {time.time() - begin:.0f} s: {type(e).__name__}: {e}")
        print("killed for memory:", run("docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.Status}}", f"{id_}-proxy"))
        print(subprocess.run(["docker", "logs", "--tail", "15", f"{id_}-proxy"], capture_output=True, text=True).stderr)
        print("database:", subprocess.run(["docker", "logs", "--tail", "15", f"{id_}-db"], capture_output=True, text=True).stderr); sys.exit(1)
    state = run("docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.Running}} {{.RestartCount}}", f"{id_}-proxy"); assert state == "false true 0", state
    s = http("/v1/state"); assert s["connections"]["open"] >= CONNECTIONS, s["connections"]; assert 0 < s["load"] <= 1, s["load"]
    if LIMIT: assert m["limit"] >> 20 == 512 or memory != "512m", m
    connect(port, 5).close()
    print(f"ok: {seconds} s, {answers:,} answers, {volume >> 30} GB, at most {top >> 20} MB counted, short {len(short)} times, state after at most {slowest:.2f} s, load {s['load']:.2f}")
    for x in sorted(short)[-3:]: print("  ", x)


with tempfile.TemporaryDirectory() as t:
    try: main(t)
    finally: subprocess.run(["docker", "rm", "-fv", f"{id_}-proxy", f"{id_}-db"], capture_output=True)
