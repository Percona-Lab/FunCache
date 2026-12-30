#!/usr/bin/env python3
"""Ways to log in, with the clients that come with the servers: directly, and through FunCache with and without TLS on each side.

  logins.py mysql|percona|mariadb [IMAGE]    needs Docker and target/debug/funcache (or FUNCACHE=...)

The servers have random passwords and listen on 127.0.0.1 and Docker's own network on this machine: on 127.0.0.1, MariaDB's client
does not verify certificates, and FunCache allows more. Prints a table; fails if something differs from expected()."""
import atexit, os, secrets, socket, subprocess, sys, tempfile, time

KIND = sys.argv[1]
MARIA = KIND == "mariadb"
IMAGE = sys.argv[2] if len(sys.argv) > 2 else {"mysql": "mysql:9.7", "percona": "percona/percona-server:8.4", "mariadb": "mariadb:12.3"}[KIND]
NAME, ROOT, PW, TMP = f"fclogin-{KIND}", secrets.token_hex(12), "pw-" + secrets.token_hex(6), tempfile.mkdtemp()
CLIENT = "mariadb" if MARIA else "mysql"


HOST = subprocess.run(["docker", "network", "inspect", "bridge", "-f", "{{(index .IPAM.Config 0).Gateway}}"], capture_output=True, text=True).stdout.strip()


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]


def inside(*a, env=None, user=None):
    e = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
    return subprocess.run(["docker", "exec", "-i", *(["-u", user] if user else []), *e, NAME, *a], capture_output=True, text=True, timeout=30)


def sql(q, check=True):
    r = inside(CLIENT, "-uroot", "-h127.0.0.1", f"-P{DB}", *(["--skip-ssl-verify-server-cert"] if MARIA else []), "-Nse", q, env={"MYSQL_PWD": ROOT})
    if check and r.returncode: raise Exception(f"{q}: {r.stderr}")
    return r.returncode == 0 and (check or r.stdout or not q.startswith('select'))


procs = []
@atexit.register
def stop():
    [p.kill() for p in procs]
    subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)


DB = port()
subprocess.run(["docker", "rm", "-fv", NAME], capture_output=True)
v = "MARIADB" if MARIA else "MYSQL"
env = f"{TMP}/env"
# Two self-signed certificates: the server's, and one that is only FunCache's.
for n in ("server", "own"):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", f"/CN={n}", "-addext", f"subjectAltName=IP:{HOST}",
                    "-keyout", f"{TMP}/{n}.key", "-out", f"{TMP}/{n}.pem"], check=True, capture_output=True)
    os.chmod(f"{TMP}/{n}.key", 0o644)
os.chmod(TMP, 0o711)
with open(os.open(env, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: f.write(f"{v}_ROOT_PASSWORD={ROOT}\n{v}_ROOT_HOST=127.0.0.1\n")
subprocess.run(["docker", "run", "-d", "--name", NAME, "--network", "host", "--hostname", NAME, "--env-file", env, "-v", f"{TMP}/server.pem:/tls/server.pem:ro", "-v", f"{TMP}/server.key:/tls/server.key:ro",
                IMAGE, "--ssl-cert=/tls/server.pem", "--ssl-key=/tls/server.key", f"--bind-address=127.0.0.1,{HOST}", f"--port={DB}",
                "--innodb-buffer-pool-size=64M", *([] if MARIA else ["--mysqlx=OFF", *(["--mysql-native-password=ON"] if "8.4" in IMAGE else [])])], check=True, capture_output=True)
subprocess.run(["docker", "cp", "-q", f"{TMP}/own.pem", f"{NAME}:/own.pem"], check=True)
for _ in range(120):
    if sql("select 1", check=False): break
    time.sleep(0.5)
else: sys.exit("the server does not start: " + subprocess.run(["docker", "logs", "--tail", "15", NAME], capture_output=True, text=True).stderr
               + inside(CLIENT, "-uroot", "-h127.0.0.1", f"-P{DB}", "-e", "select 1", env={"MYSQL_PWD": ROOT}).stderr)

# A PAM service that knows one password.
inside("sh", "-c", f"""cat > /etc/pam.d/fctest <<'P'
auth required pam_exec.so expose_authtok quiet /etc/fctest.sh
account required pam_permit.so
P
printf '#!/bin/sh\\n[ "$(tr -d "\\\\000")" = "{PW}" ]\\n' > /etc/fctest.sh; chmod 755 /etc/fctest.sh; chmod 644 /etc/pam.d/fctest""", user="root")

A = "@'%'"
accounts, options = {}, {}
def account(name, how, *opt, first=()):
    for q in first: sql(q, check=False)
    if sql(f"create user `{name}`{A} {how}", check=False): accounts[name] = how.replace(PW, "..."); options[name] = opt
    else: print(f"{name:12} not on this server")

if MARIA:
    account("native", f"identified via mysql_native_password using password('{PW}')")
    account("ed25519", f"identified via ed25519 using password('{PW}')", first=["install soname 'auth_ed25519'"])
    account("parsec", f"identified via parsec using password('{PW}')", first=["install soname 'auth_parsec'"])
    account("caching", f"identified via caching_sha2_password using password('{PW}')", first=["install soname 'auth_mysql_sha2'"])
    account("either", f"identified via ed25519 using password('{PW}x') or mysql_native_password using password('{PW}')")
    account("pam", "identified via pam using 'fctest'", first=["install soname 'auth_pam_v1'"])
else:
    account("caching", f"identified with caching_sha2_password by '{PW}'")
    account("sha256", f"identified with sha256_password by '{PW}'")
    account("native", f"identified with mysql_native_password by '{PW}'")
    account("pam_clear", "identified with auth_pam_compat as 'fctest'", "--enable-cleartext-plugin", first=["install plugin auth_pam_compat soname 'auth_pam_compat.so'"])
    account("pam_dialog", "identified with auth_pam as 'fctest'", first=["install plugin auth_pam soname 'auth_pam.so'"])
    how = "auth_pam_compat as 'fctest'"
    account("two_factors", f"identified with caching_sha2_password by '{PW}' and identified with {how}", "--enable-cleartext-plugin", f"--password2={PW}")
account("need_tls", f"identified by '{PW}' require ssl")
account("need_cert", f"identified by '{PW}' require x509")
account("wrong", f"identified by '{PW}-other'")
account("empty", "identified by ''")


def proxy(back, front="", name=None):
    p, a = port(), port()
    name = name or back
    c = f"{TMP}/{name}.toml"
    open(c, "w").write(f'listen = "{HOST}:{p}"\n[backend]\naddress = "{HOST}:{DB}"\ntls = "{back}"\n[admin]\nlisten = "127.0.0.1:{a}"\n[tls]\n{front}\n')
    procs.append(subprocess.Popen([os.environ.get("FUNCACHE", "target/debug/funcache"), "serve", "-c", c], stdout=open(f"{TMP}/{name}.log", "w"), stderr=subprocess.STDOUT))
    for _ in range(100):
        try: socket.create_connection((HOST, p), 1).close(); return p
        except OSError: time.sleep(0.05)
    sys.exit("FunCache does not start: " + open(f"{TMP}/{name}.log").read())


ways = [("direct, TLS", DB, True)] + [(f"TLS / {n}", p, True) for n, p in (("TLS", proxy("required")), ("plain", proxy("disabled")))]
ways += [("direct, plain", DB, False)] + [(f"plain / {n}", p, False) for n, p in (("TLS", ways[1][1]), ("plain", ways[2][1]))]


def attempt(user, p, *ssl):
    pw = "" if user == "empty" else PW
    pw = ["--password1=" + PW] if user == "two_factors" else ["-p" + pw] if pw else ["--skip-password"]
    r = inside(CLIENT, f"-u{user}", f"-h{HOST}", f"-P{p}", *ssl, *pw, *options[user], "-Nse", "select 'fine'")
    e = [l for l in r.stderr.splitlines() if "ERROR" in l]
    return "ok" if r.stdout.strip() == "fine" else (e or [r.stderr.strip() or "?"])[-1]


def expected(user, way):
    """Whether this login works."""
    client, server = way.split(" / ") if " / " in way else (way.split()[-1],) * 2
    if user in ("wrong", "need_cert"): return False
    if user == "need_tls" or (MARIA and user == "caching"): return server == "TLS"
    # A password sent as it is: not from an encrypted connection to an open one.
    if user in ("pam", "pam_clear", "pam_dialog", "two_factors"): return (client, server) != ("TLS", "plain")
    return True


errors, different = {}, []
def table(title, rows, columns, run, expect):
    print(f"\n{title}\n{'':12}" + "".join(f"{c:>16}" for c in columns))
    for u in rows:
        cells = []
        for c in columns:
            # Twice: the second login can take a shorter way.
            r = [run(u, c) for _ in range(2)]
            x = "ok" if r == ["ok", "ok"] else "no" if "ok" not in r else "once"
            if x != "ok": errors.setdefault((u, r[-1] if x == "no" else str(r)), []).append(c)
            if x != ("ok" if expect(u, c) else "no"): different.append((u, c, x))
            cells.append(x)
        print(f"{u:12}" + "".join(f"{x:>16}" for x in cells))


def main():
    use = {w: (p, tls) for w, p, tls in ways}
    def run(u, w):
        p, tls = use[w]
        if MARIA: return attempt(u, p, *(["--ssl", "--skip-ssl-verify-server-cert"] if tls else ["--skip-ssl"]))
        return attempt(u, p, *(["--ssl-mode=REQUIRED"] if tls else ["--ssl-mode=DISABLED", "--get-server-public-key"]))
    table(f"{IMAGE}; client / server side", accounts, use, run, expected)
    if MARIA:
        # The client's own defaults: it wants TLS, and a certificate that it can check, for some logins with the help of the password.
        def files(n): return f'cert = "{TMP}/{n}.pem"\nkey = "{TMP}/{n}.key"'
        ports = {"direct": (DB,), "own": (ways[1][1],), "no TLS": (proxy("required", 'mode = "off"', "off"),),
                 "server's": (proxy("required", files("server"), "same"),), "own + ssl-ca": (proxy("required", files("own"), "ca"), "--ssl-ca=/own.pem")}
        # The server proves that it knows the password and its certificate with its first challenge, which the client only learns with native.
        same = ("native", "either", "need_tls")
        table(f"{IMAGE}; client defaults, by FunCache's certificate", [u for u in accounts if u not in ("wrong", "need_cert", "empty")], ports,
              lambda u, c: attempt(u, *ports[c]), lambda u, c: c == "own + ssl-ca" or (c == "server's" and u in same) or (c == "direct" and u not in ("caching", "pam")))
    print()
    for (u, e), w in errors.items(): print(f"{u}: {', '.join(w)}\n    {e[:260]}")
    for d in different: print("DIFFERENT:", *d)
    sys.exit(bool(different))


main()
