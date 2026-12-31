"""What the tests for MySQL and PostgreSQL share."""
import argparse, ctypes, itertools, os, secrets, shutil, statistics, subprocess, tempfile, threading, time

def arguments(doc):
    a = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawDescriptionHelpFormatter); a.add_argument("bin"); a.add_argument("--fdb"); a.add_argument("--rounds", type=int, default=3); a.add_argument("--seconds", type=float, default=0.7); a.add_argument("--only", default="", help="names, separated by commas")
    return a.parse_args()

class Bench:
    """`connect(address)`: a connection of the application. `fd(connection)`: its socket."""
    def __init__(self, args, pg, connect, fd):
        self.a, self.pg, self.connect, self.fd, self.pw, self.id = args, pg, connect, fd, secrets.token_hex(12), f"fclat{os.getpid()}"
        self.dir = tempfile.mkdtemp(prefix="fclat-"); os.chmod(self.dir, 0o755); self.started = []; self.containers = [self.id]; self.targets = {}; self.number = itertools.count(1, 10_000_000)
        subprocess.run(["cc", "-O2", "-shared", "-fPIC", "-o", f"{self.dir}/loop.so", os.path.dirname(os.path.abspath(__file__)) + "/loop.c"], check=True); self.lib = ctypes.CDLL(f"{self.dir}/loop.so")
        self.lib.run.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint64, ctypes.c_int, ctypes.c_int, ctypes.c_double, ctypes.POINTER(ctypes.c_float), ctypes.c_int]
    def write(self, name, text): open(f"{self.dir}/{name}", "w").write(text); os.chmod(f"{self.dir}/{name}", 0o644); return f"{self.dir}/{name}"
    def wants(self, name): return not self.a.only or any(x.lower() in name.lower() for x in self.a.only.split(","))
    def start(self, name, address, *cmd, **k):
        """Start a proxy and wait until it answers. One that does not start is left out, with the reason."""
        log = f"{self.dir}/{name.split()[0]}-{len(self.started)}.log"; p = subprocess.Popen(cmd, stdout=open(log, "w"), stderr=subprocess.STDOUT, cwd=self.dir, **k); self.started.append(p)
        for _ in range(100):
            try: c = self.connect(address); c.cursor().execute("select 1"); c.close(); self.targets[name] = address; return
            except Exception as e: why = e; time.sleep(0.1)
        print(f"{name} left out: {why}\n" + open(log).read()[-1500:], flush=True)
    def queries(self, address, sql, conns, vary=True):
        C = [self.connect(address) for _ in range(conns)]; out = [None] * conns
        for c in C: os.set_blocking(self.fd(c), True)
        def go(i):
            us = (ctypes.c_float * 200_000)(); self.lib.run(self.fd(C[i]), self.pg, sql.encode(), next(self.number), vary, 9000 if vary else 100, 0.1, us, 200_000)  # warm-up
            n = self.lib.run(self.fd(C[i]), self.pg, sql.encode(), next(self.number), vary, 9000 if vary else 100, self.a.seconds, us, 200_000)
            if n > 0: out[i] = us[:n]
        T = [threading.Thread(target=go, args=(i,)) for i in range(conns)]; [t.start() for t in T]; [t.join() for t in T]; [c.close() for c in C]
        v = sorted(x for o in out for x in o); return v[len(v) // 2], v[int(len(v) * .99)], len(v) / self.a.seconds
    def logins(self, address):
        v = []
        for _ in range(200):
            t = time.perf_counter(); c = self.connect(address); c.cursor().execute("select 1"); c.close(); v.append((time.perf_counter() - t) * 1e6)
        v.sort(); return v[len(v) // 2], v[int(len(v) * .99)], 0
    def compare(self, small, large, marks, direct):
        """`marks`: first word of a name -> comments for (not cached, cached); without cached: has no cache."""
        cases = []
        for conns in (1, 16):
            for size, sql in (("1 row, 0.2 KB", small), ("100 rows, 20 KB", large)):
                for i, what in ((0, "not cached"), (1, "miss, then stored"), (2, "from the cache")):
                    for n, s in self.targets.items():
                        m = marks.get(n.split()[0], ("",))
                        if i and len(m) < 2: continue
                        q = sql.format(m[min(i, 1)]); cases.append(((conns, size, what), n, lambda s=s, q=q, c=conns, v=i < 2: self.queries(s, q, c, v)))
        cases += [((1, "new connection, select 1, close", ""), n, lambda s=s: self.logins(s)) for n, s in self.targets.items()]
        R, base, last = {}, {}, None
        for i in range(self.a.rounds):
            k = i * 7
            for g, n, f in cases[k:] + cases[:k]:
                try: R.setdefault((g, n), []).append(f())
                except Exception as e: print("failed:", g, n, repr(e)[:200], flush=True)
        for g, n, _ in cases:
            if (g, n) not in R: continue
            v = R[g, n]; m, p, q = (statistics.median(x[i] for x in v) for i in range(3))
            if g != last: print(f"\n{g[0]} connection{'s' * (g[0] > 1)}, {g[1]}{', ' * bool(g[2])}{g[2]}"); last = g
            if n == direct: base[g[:2]] = m, p
            b = base.get(g[:2], (0, 0)); print(f"  {n:32} median {m:6.0f} µs ({m - b[0]:+5.0f})   99% {p:6.0f} µs ({p - b[1]:+5.0f})   " + (f"{q:8,.0f}/s" if q else "") + f"   medians {min(x[0] for x in v):.0f} to {max(x[0] for x in v):.0f}", flush=True)
    def clean(self):
        for p in self.started: p.terminate()
        for p in self.started:
            try: p.wait(5)
            except subprocess.TimeoutExpired: p.kill()
        subprocess.run(["docker", "rm", "-fv", *self.containers], capture_output=True); shutil.rmtree(self.dir, ignore_errors=True)
