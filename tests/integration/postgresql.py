#!/usr/bin/env python3
"""PostgreSQL through FunCache: ways to log in, with and without TLS on each side, and what must pass through.

  postgresql.py [IMAGE]    needs Docker, psycopg, asyncpg and target/debug/funcache (or FUNCACHE=...)

The server has random passwords and listens on 127.0.0.1 and Docker's own network on this machine: FunCache allows more on 127.0.0.1.
Fails if a login works that should not, or the other way round."""
import asyncio, atexit, os, secrets, socket, subprocess, sys, tempfile, threading, time, urllib.request
import asyncpg, psycopg

IMAGE = sys.argv[1] if len(sys.argv) > 1 else "postgres:18"
NAME, PW, TMP = f"fcpostgresql-{os.getpid()}", "pw-" + secrets.token_hex(8), tempfile.mkdtemp()
HOST = subprocess.run(["docker", "network", "inspect", "bridge", "-f", "{{(index .IPAM.Config 0).Gateway}}"], capture_output=True, text=True).stdout.strip()
failed = []


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


procs = []
@atexit.register
def stop():
    [p.kill() for p in procs]
    subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)


for n in ("server", "own"):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", f"/CN={n}", "-addext", f"subjectAltName=IP:{HOST}",
                    "-keyout", f"{TMP}/{n}.key", "-out", f"{TMP}/{n}.pem"], check=True, capture_output=True)
DB = port()
hba = f"""local all all trust
host all trusted all trust
host all md5 all md5
host all clear all password
hostssl all need_tls all scram-sha-256
hostnossl all need_tls all reject
hostssl all need_cert all cert
hostnossl all need_cert all reject
host all all all scram-sha-256
"""
open(f"{TMP}/hba", "w").write(hba)
os.chmod(TMP, 0o755); [os.chmod(f"{TMP}/{f}", 0o644) for f in ("server.key", "server.pem", "hba")]
env = f"{TMP}/env"
with open(os.open(env, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: f.write(f"POSTGRES_PASSWORD={PW}\n")
subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)
# The server wants its key for itself, so it gets a copy.
start = f"cp /tls/server.* /tls/hba /tmp/ && chown postgres /tmp/server.* /tmp/hba && chmod 600 /tmp/server.key && exec docker-entrypoint.sh postgres -c listen_addresses=127.0.0.1,{HOST} " \
        f"-c port={DB} -c ssl=on -c ssl_cert_file=/tmp/server.pem -c ssl_key_file=/tmp/server.key -c ssl_ca_file=/tmp/server.pem -c hba_file=/tmp/hba -c max_connections=60"
subprocess.run(["docker", "run", "-d", "--name", NAME, "--network", "host", "--env-file", env, "-v", f"{TMP}:/tls:ro", "--entrypoint", "sh", IMAGE, "-c", start], check=True, capture_output=True)


def connect(p, user="postgres", tls=False, host=HOST, **o):
    return psycopg.connect(host=host, port=p, user=user, password=o.pop("password", PW), dbname=o.pop("dbname", "postgres"), sslmode="require" if tls else "disable",
                           connect_timeout=10, autocommit=True, **o)


for _ in range(120):
    try: admin = connect(DB); break
    except psycopg.OperationalError as e: err = e; time.sleep(0.5)
else: sys.exit(f"the server does not start: {err}\n" + subprocess.run(["docker", "logs", "--tail", "15", NAME], capture_output=True, text=True).stderr)
for u in ("scram", "clear", "need_tls", "need_cert", "trusted", "many"): admin.execute(f"create role {u} login password '{PW}'")
admin.execute("set password_encryption = 'md5'"); admin.execute(f"create role md5 login password '{PW}'"); admin.execute("reset password_encryption")


def proxy(tls, cert=None, address=None, extra="", listen=None):
    p, a = port(), port()
    name = f"{TMP}/{p}"
    t = f'cert = "{TMP}/{cert}.pem"\nkey = "{TMP}/{cert}.key"\n' if cert else ""
    listen = listen or f'["{HOST}:{p}", "127.0.0.1:{p}"]'
    open(name + ".toml", "w").write(f'protocol = "postgresql"\nlisten = {listen}\n[backend]\naddress = "{address or f"{HOST}:{DB}"}"\ntls = "{tls}"\n[admin]\nlisten = "127.0.0.1:{a}"\n[tls]\n{t}{extra}')
    procs.append(subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", name + ".toml"], stdout=open(name + ".log", "w"), stderr=subprocess.STDOUT))
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", a), 1).close(); break
        except OSError: time.sleep(0.05)
    else: sys.exit("FunCache does not start: " + open(name + ".log").read())
    proxy.admin = a
    return p


def attempt(p, user, tls, driver, **o):
    try:
        if driver == "asyncpg":
            async def go():
                c = await asyncpg.connect(host=HOST, port=p, user=user, password=PW, database="postgres", ssl="require" if tls else "disable", timeout=10)
                r = await c.fetchval("select 'fine'"); await c.close(); return r
            return "ok" if asyncio.run(go()) == "fine" else "?"
        with connect(p, user, tls, **o) as c: return "ok" if c.execute("select 'fine'").fetchone()[0] == "fine" else "?"
    except Exception as e: return str(e).strip().splitlines()[-1]


def check(what, ok, more=""):
    print(f"{'ok   ' if ok else 'WRONG'} {what} {more if not ok else ''}", flush=True)
    if not ok: failed.append(what)


def logins():
    plain, tls, same = proxy("disabled"), proxy("required", "own"), proxy("required", "server")
    ways = {"direct TLS": (DB, True), "TLS/TLS": (tls, True), "TLS/TLS same cert": (same, True), "TLS/plain": (plain, True),
            "direct plain": (DB, False), "plain/TLS": (tls, False), "plain/plain": (plain, False)}
    server_tls = {"direct TLS", "TLS/TLS", "TLS/TLS same cert", "plain/TLS"}
    # The last ones say for libpq whether the login is bound to the certificate. Without a word, it is if possible.
    kinds = {u: (u, "libpq", {}) for u in ("scram", "md5", "clear", "need_tls", "need_cert", "trusted")}
    kinds |= {"asyncpg": ("scram", "asyncpg", {}), "unbound": ("scram", "libpq", dict(channel_binding="disable")), "bound": ("scram", "libpq", dict(channel_binding="require")),
              "wrong": ("scram", "libpq", dict(password="wrong"))}
    def expected(k, w):
        if k in ("wrong", "need_cert"): return False
        if k == "bound": return w in ("direct TLS", "TLS/TLS same cert")
        if k == "need_tls" and w not in server_tls: return False
        if k in ("scram", "need_tls"): return w != "TLS/TLS"
        if k == "clear": return w != "TLS/plain"
        return True
    print(f"{IMAGE}, libpq {psycopg.pq.version()}; client / server side\n{'':12}" + "".join(f"{w:>19}" for w in ways))
    errors = {}
    for k, (user, driver, o) in kinds.items():
        cells = []
        for w, (p, t) in ways.items():
            r = attempt(p, user, t, driver, **o)
            if r != "ok": errors.setdefault((k, r), []).append(w)
            cells.append("ok" if r == "ok" else "no")
            if (r == "ok") != expected(k, w): failed.append(f"login {k}, {w}: {r}")
        print(f"{k:12}" + "".join(f"{c:>19}" for c in cells))
    for (k, e), w in errors.items(): print(f"{k}: {', '.join(w)}\n    {e[:260]}")
    check("TLS without asking first", attempt(same, "scram", True, "libpq", sslnegotiation="direct") == "ok", attempt(same, "scram", True, "libpq", sslnegotiation="direct"))


def local():
    """The server on the same machine lets local users in without a password. The proxy must not extend that to others."""
    p = proxy("preferred", address=f"127.0.0.1:{DB}")
    r = attempt(p, "trusted", False, "libpq")
    check("no way around the password for clients from elsewhere", "has not asked for a password" in r, r)
    r = attempt(p, "trusted", False, "libpq", host="127.0.0.1")
    check("the same user from this machine", r == "ok", r)
    r = attempt(p, "scram", True, "libpq")
    check("preferred: no TLS on the same machine, so that all logins work", r == "ok", r)
    d = tempfile.mkdtemp()
    s = port()
    proxy("disabled", listen=f'"{d}/.s.PGSQL.{s}"')
    r = attempt(s, "scram", False, "libpq", host=d)
    check("Unix socket", r == "ok", r)
    r = attempt(proxy("disabled", address=f"127.0.0.1:{port()}"), "scram", False, "libpq")
    check("message without a server", "cannot reach" in r, r)


def traffic():
    p = proxy("required", "server")
    with connect(p, tls=True) as c, connect(p, tls=True) as d:
        check("process id", c.info.backend_pid == c.execute("select pg_backend_pid()").fetchone()[0])
        # Cancel: on a connection of its own, with TLS and without.
        for safe in (True, False):
            t = threading.Timer(0.5, lambda: c.cancel_safe(timeout=5) if safe else c.cancel()); t.start(); t0 = time.time()
            try: c.execute("select pg_sleep(20)"); r = "not cancelled"
            except psycopg.errors.QueryCanceled: r = "ok"
            check(f"cancel ({'new' if safe else 'old'} function)", r == "ok" and time.time() - t0 < 5, r); t.join()
        c.execute("create table copied(i int, t text)")
        n, text = 200_000, "x" * 100
        with c.cursor().copy("copy copied from stdin") as cp:
            for i in range(n): cp.write_row((i, text))
        with c.cursor().copy("copy copied to stdout") as cp: size = sum(len(b) for b in cp)
        check("COPY in both directions", c.execute("select count(*) from copied").fetchone()[0] == n and size > n * 100, size)
        try:
            with c.cursor().copy("copy copied from stdin") as cp: cp.write("no number\tx\n")
            r = "no error"
        except psycopg.errors.InvalidTextRepresentation: r = "ok"
        check("error in COPY, session goes on", r == "ok" and c.execute("select 1").fetchone() == (1,), r)
        big = c.execute("select repeat('y', 50000000)").fetchone()[0]
        check("value of 50 MB", len(big) == 50_000_000)
        check("parameter of 20 MB", c.execute("select length(%s::text)", ["z" * 20_000_000]).fetchone()[0] == 20_000_000)
        with c.pipeline():
            cur = [c.execute("select %s::int, repeat('p', 1000)", [i]) for i in range(5000)]
        check("pipeline of 5000 queries", [x.fetchone()[0] for x in cur] == list(range(5000)))
        c.execute("listen news"); d.execute("notify news, 'hello'")
        got = [x.payload for x in c.notifies(timeout=5, stop_after=1)]
        check("notification while idle", got == ["hello"], got)
        notes = []; c.add_notice_handler(lambda x: notes.append(x.message_primary)); c.execute("do $$ begin raise notice 'note'; end $$")
        check("notice", notes == ["note"], notes)
        for i in range(20): r = c.execute("select %s::int + 1", [i], prepare=True).fetchone()[0]
        check("prepared statement", r == 20)
        with c.transaction():
            c.execute("declare cu cursor for select * from generate_series(1, 1000)"); r = len(c.execute("fetch 300 from cu").fetchall())
        check("cursor in a transaction", r == 300)
        m = urllib.request.urlopen(f"http://127.0.0.1:{proxy.admin}/metrics", timeout=5).read().decode()
        q = sum(float(l.split()[-1]) for l in m.splitlines() if l.startswith("funcache_answers_total"))
        check("queries counted", q > 5000, q)
        pid = d.info.backend_pid; admin.execute("select pg_terminate_backend(%s)", [pid]); time.sleep(0.3)
        try: d.execute("select 1"); r = "works"
        except psycopg.OperationalError as e: r = str(e)
        check("message of the server when it ends a session", "administrator command" in r, r)
    async def many():
        cs = [await asyncpg.connect(host=HOST, port=p, user="many", password=PW, database="postgres", ssl="disable") for _ in range(30)]
        r = await asyncio.gather(*(c.fetchval("select sum(i) from generate_series(1, $1) i", 1000 + i) for i, c in enumerate(cs) for _ in range(1)))
        [await c.close() for c in cs]; return r
    check("30 clients at the same time", len(asyncio.run(many())) == 30)
    for _ in range(50):
        left = admin.execute("select count(*) from pg_stat_activity where usename = 'many'").fetchone()[0]
        if left == 0: break
        time.sleep(0.1)
    check("no session is left on the server", left == 0, left)
    # A client that disappears in the middle of a query: the server must learn it.
    s = connect(p, "many"); s.pgconn.send_query(b"select pg_sleep(1)"); time.sleep(0.2); os.close(os.dup(s.fileno())); s.pgconn.finish(); time.sleep(1.5)
    check("a client that disappears", admin.execute("select count(*) from pg_stat_activity where usename = 'many'").fetchone()[0] == 0)


def limits():
    p = proxy("disabled", extra="[user_quota]\nmax_connections = 2\n")
    a, b = connect(p, "many"), connect(p, "many")
    r = attempt(p, "many", False, "libpq")
    check("connections per user", "too many connections for user" in r, r)
    a.close(); time.sleep(0.2); r = attempt(p, "many", False, "libpq")
    check("free again", r == "ok", r); b.close()


logins(); local(); traffic(); limits()
for p in procs:
    if p.poll() is not None: failed.append("FunCache has stopped")
print("\n".join(["", *("FAILED: " + f for f in failed)]) if failed else "all as expected")
sys.exit(bool(failed))
