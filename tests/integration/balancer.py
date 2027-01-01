"""What Kubernetes does, in small: a load balancer that sends new connections to proxies that say they are ready, and looks only now and then."""
import json, random, signal, socket, threading, time, urllib.error, urllib.request


def health(port, path="readyz"):
    """Status and answer; status 0 = nobody is there."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/{path}", timeout=5) as r: return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except OSError as e: return 0, str(e)


def ready(port):
    c, text = health(port)
    return c == 200 and json.loads(text)["ready"] is True


class Balancer:
    def __init__(self, every=0.5):
        self.targets, self.ready, self.refused = {}, [], 0  # port: port of its health checks
        self.l = socket.create_server(("127.0.0.1", 0), backlog=500); self.port = self.l.getsockname()[1]
        def look():
            while True: self.ready = [p for p, h in list(self.targets.items()) if ready(h)]; time.sleep(every)
        def serve():
            while True: threading.Thread(target=self.one, args=(self.l.accept()[0],), daemon=True).start()
        for f in (look, serve): threading.Thread(target=f, daemon=True).start()

    def add(self, port, health_port):
        self.targets[port] = health_port
        t = time.time()
        while port not in self.ready: assert time.time() - t < 20, "not ready"; time.sleep(0.05)

    def one(self, c):
        try: s = socket.create_connection(("127.0.0.1", random.choice(self.ready)), 5); s.settimeout(None)
        except (OSError, IndexError): self.refused += 1; return c.close()
        for x in (c, s): x.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        def way(a, b):
            try:
                while d := a.recv(65536): b.sendall(d)
            except OSError: pass
            try: b.shutdown(socket.SHUT_WR)
            except OSError: pass
        t = threading.Thread(target=way, args=(c, s), daemon=True); t.start(); way(s, c); t.join(); c.close(); s.close()


def replaced(make, session, clients=50, rounds=2, again=True):
    """Clients with short transactions go on while the proxy is replaced. `make(i)` starts one, with health checks at `.health`;
    `session(port)` gives a function for one transaction, which says "again" for an end before it began. Returns what happened."""
    b = Balancer(); old = make(0); b.add(old.port, old.health); stop, count, bad = threading.Event(), {"done": 0, "again": 0}, []
    def client():
        go = None
        while not stop.is_set():
            try:
                go = go or session(b.port); r = go(); count["done" if r != "again" else "again"] += 1
                if r == "again": go = None
            except Exception as e: bad.append(f"{time.time():.2f} {type(e).__name__}: {e}"); go = None
            time.sleep(0.002)
    ts = [threading.Thread(target=client, daemon=True) for _ in range(clients)]; [t.start() for t in ts]; time.sleep(1)
    for i in range(1, rounds + 1):
        new = make(i); b.add(new.port, new.health); old.p.send_signal(signal.SIGTERM); t = time.time(); assert old.p.wait(30) == 0, "the exit code"
        count[f"took {i}"] = round(time.time() - t, 1); old = new; time.sleep(0.5)
    stop.set(); [t.join(20) for t in ts]
    assert not bad and not b.refused, (len(bad), bad[:5], b.refused, count)
    assert count["done"] > 200 and (count["again"] >= clients * rounds * 0.3 or not again), count
    return count
