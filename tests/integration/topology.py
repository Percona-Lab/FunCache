#!/usr/bin/env python3
"""Tests with several real servers in Docker: following the primary, reading from replicas.

  topology.py classic|mariadb|group|galera|names    needs Docker and the binary target/debug/funcache (or FUNCACHE=...)

The servers can be reached from this machine only and get a random root password. They are removed at the end.
"""
import json, os, secrets, signal, socket, subprocess, sys, tempfile, threading, time, traceback
import pymysql
from ports import free_port

PW = secrets.token_hex(12)
KIND = sys.argv[1]
MARIADB = KIND in ("galera", "mariadb")
IMAGE = "mariadb:12.3" if MARIADB else "mysql:8.4"
BASE = {"classic": 3410, "group": 3420, "galera": 3430, "mariadb": 3440, "names": 3450}[KIND]
NET, SUBNET = f"fctopo-{KIND}", {"galera": "172.30.3", "mariadb": "172.30.4"}.get(KIND)
T0 = time.time()
MON = "[monitor]\nuser = \"funcache_mon\"\npassword = \"mon-pw\"\ninterval = \"500ms\"\n"


def sh(*a, **kw):
    r = subprocess.run(a, capture_output=True, text=True, **kw)
    if r.returncode:
        raise subprocess.CalledProcessError(r.returncode, a, r.stdout, r.stderr[-500:])
    return r.stdout


class Server:
    def __init__(self, n, *args):
        # Behind a name, all have the same port.
        self.args = args; self.n, self.port, self.name = n, BASE + (0 if KIND == "names" else n), f"fctopo-{KIND}-{n}"
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)
        env = ["MARIADB_ROOT_PASSWORD=" + PW, "MARIADB_ROOT_HOST=%"] if MARIADB else ["MYSQL_ROOT_PASSWORD=" + PW, "MYSQL_ROOT_HOST=127.0.0.1"]
        own = [] if MARIADB else ["--mysqlx=0", "--gtid-mode=ON", "--enforce-gtid-consistency=ON"]
        # MariaDB's image cannot initialize itself with the network of the host.
        self.host = f"{SUBNET}.{10 + n}" if MARIADB else f"127.0.5.{n}" if KIND == "names" else "127.0.0.1"
        net = [NET, "--ip", self.host] if MARIADB else ["host"]
        files = ["-v", f"{TMP}/certs:/certs:ro"] if KIND == "names" else []
        sh("docker", "run", "-d", "--name", self.name, "--network", *net, *files, "--tmpfs", "/var/lib/mysql", *[x for e in env for x in ("-e", e)], IMAGE,
           f"--bind-address={self.host}", f"--port={self.port}", f"--server-id={n}", f"--report-host={self.host}", f"--report-port={self.port}",
           "--log-bin=binlog", *(["--binlog-format=ROW", "--log-slave-updates=ON"] if MARIADB else []), "--innodb-buffer-pool-size=64M", *(["--slave-net-timeout=4"] if MARIADB else []), *own, *args)

    @property
    def address(self):
        return f"{self.host}:{self.port}"

    def connect(self, user="root", pw=PW, **kw):
        return pymysql.connect(host=self.host, port=self.port, user=user, password=pw, autocommit=True, connect_timeout=3, **kw)

    def ready(self, limit=40):
        # While the image prepares its files, a temporary server runs without a port.
        wait(lambda: self.run("select 1") is not None, limit, f"start of {self.name}")
        return self

    def run(self, *stmts):
        c = self.connect()
        try:
            for s in stmts:
                with c.cursor() as k:
                    k.execute(s)
                    r = k.fetchall()
            return r
        finally:
            c.close()


class Proxy:
    def __init__(self, name, conf):
        self.port, self.reads, self.admin = (free_port() for _ in range(3))
        self.log = f"{TMP}/{name}.log"; self.conf = f"{TMP}/{name}.toml"
        conf = conf.replace("READS", f'"127.0.0.1:{self.reads}"')
        with open(f"{TMP}/{name}.toml", "w") as f:
            f.write(f'listen = "127.0.0.1:{self.port}"\nthreads = 2\n{conf}\n[admin]\nlisten = "127.0.0.1:{self.admin}"\n')
        self.p = subprocess.Popen([BIN, "serve", "-c", f"{TMP}/{name}.toml"], stderr=open(self.log, "w"), env={**os.environ, "FUNCACHE_LOG": "debug", "FUNCACHE_TEST_HOSTS": TMP + "/hosts"})
        proxies.append(self)
        wait(lambda: socket.create_connection(("127.0.0.1", self.admin), 1), 10, "start of the proxy")

    def ctl(self, *a):
        return sh(BIN, "--admin", f"127.0.0.1:{self.admin}", *a)

    def servers(self):
        return {s["address"]: s for s in json.loads(self.ctl("servers", "--json"))}

    def roles(self):
        """Numbers of the primary and of the replicas in use."""
        # Those in use last: another program that reads the binary log can look like a server with the same port.
        r = {int(a.rsplit(":", 1)[1]) - BASE: s["role"] for a, s in sorted(self.servers().items(), key=lambda x: x[1]["role"] in ("primary", "replica"))}
        return next((n for n, x in r.items() if x == "primary"), None), sorted(n for n, x in r.items() if x == "replica")

    def connect(self, reads=False, user="app", pw="app-pw", **kw):
        return pymysql.connect(host="127.0.0.1", port=self.reads if reads else self.port, user=user, password=pw, database="test1",
                               autocommit=True, read_timeout=30, **kw)

    def where(self, reads=False):
        c = self.connect(reads)
        n = one(c, "select @@port") - BASE
        c.close()
        return n


def one(c, sql):
    with c.cursor() as k:
        k.execute(sql)
        return k.fetchall()[0][0]


def wait(f, limit, what):
    """Until f returns something true. Returns how long it took."""
    t, last = time.time(), None
    while time.time() - t < limit:
        try:
            last = f()
            if last:
                return time.time() - t
        except (OSError, pymysql.err.MySQLError, subprocess.CalledProcessError) as e:
            last = e
        time.sleep(0.1)
    raise AssertionError(f"not within {limit} s: {what}; last: {last!r}")


def eq(a, b, msg=""):
    if a != b:
        raise AssertionError(f"{msg}: expected {b!r}, got {a!r}")


def lost(c):
    """The session was ended, and the client notices when it uses it."""
    try:
        one(c, "select 1")
    except pymysql.err.MySQLError as e:
        eq(e.args[0] in (2006, 2013), True, f"error {e}")
        return True
    return False


INV = MON + '[invalidation]\nenabled = true\nuser = "binlog"\npassword = "log-pw"\n[reads]\nlisten = READS\n'
READER = ["create user binlog@'%' identified by 'log-pw'", "grant select, show view, replication slave, " + ("binlog monitor" if MARIADB else "replication client") + " on *.* to binlog@'%'"]
SQL = "/* sqlcache: ttl=10m, prefetch=off */ select v from inv"


class Follower:
    """A proxy that ends results when their data changes. Its servers change under it."""
    def __init__(self, address):
        self.P = Proxy("follower", f'[backend]\naddress = "{address}"\n{INV}')
        self.n = 0
        self.working()

    def state(self):
        return json.loads(self.P.ctl("changes", "--json"))[0]

    def working(self, limit=20):
        return wait(lambda: self.state()["working"], limit, "changes are followed: " + self.P.ctl("changes"))

    def write(self, to):
        self.n += 1
        to.run("create table if not exists test1.inv (id int primary key, v int)", f"replace into test1.inv values (1, {self.n})")

    def hits(self):
        t = json.loads(self.P.ctl("status"))["totals"]
        return t["hit_local"]

    def check(self, to, reads=True, limit=5):
        """Everybody sees what is written now, and then it comes from the cache again."""
        for port in (False, True) if reads else (False,):
            c = self.P.connect(port)
            def seen():
                nonlocal c
                try: return one(c, SQL) == self.n
                except pymysql.err.Error:  # A switch can end the session. Clients connect again then.
                    c = self.P.connect(port); raise
            for _ in range(3):
                self.write(to)
                wait(seen, limit, f"change {self.n} seen, reads={port}")
            h = self.hits()
            wait(lambda: (one(c, SQL), self.hits() > h + 5)[1], 10, "cached again")
            eq(one(c, SQL), self.n, "result")
            c.close()

    def reset_log(self, to):
        """Somebody resets the binary log: what is read from it then can't be continued. MariaDB refuses this while the log is being read."""
        c = self.P.connect()
        # Mostly one change before and one after it: then the log looks the same as before.
        for i in range(16):
            one(c, SQL)
            for _ in range((1, 1, 4, 1, 2)[i % 5]):
                self.write(to)
            to.run("reset binary logs and gtids")
            time.sleep(i % 3 * 0.3)
            self.write(to)
            wait(lambda: one(c, SQL) == self.n, 7, f"change seen after reset {i}")
        c.close()
        self.working()
        self.check(to, reads=False)

    def after_switch(self, to, before):
        """A result from before the switch, and a change that was made while nobody was looking."""
        c = self.P.connect()
        wait(lambda: one(c, SQL) == before, 10, "change during the switch")
        c.close()
        self.working()
        self.check(to, reads=False)


def say(s):
    print(f"ok    {KIND}: {s} ({time.time() - T0:.0f} s)", flush=True)


def accounts(s, more=""):
    how = "identified by"
    s.run("create database test1", "create table test1.t (id int primary key, v double)", "insert into test1.t values (1, 0)",
          f"create user app@'%' {how} 'app-pw'", "grant all on test1.* to app@'%'",
          f"create user funcache_mon@'%' {how} 'mon-pw'", "grant replication client on *.* to funcache_mon@'%'",
          *([] if MARIADB else ["grant select on performance_schema.* to funcache_mon@'%'"]), *([more] if more else []))


def follow(replica, source):
    replica.run("stop replica", "reset replica all") if replica.run("show replica status") else None
    replica.run(f"change replication source to source_host='{source.host}', source_port={source.port}, source_user='repl', source_password='repl-pw', "
                "source_auto_position=1, get_source_public_key=1, source_connect_retry=1", "start replica", "set global super_read_only=1")


# ----------------------------------------------------------------

def classic():
    s = [Server(n) for n in (1, 2, 3)]
    [x.ready() for x in s]
    a, b, c = s
    # The accounts are created on every server through replication.
    [x.run("reset binary logs and gtids") for x in s]
    a.run("create user repl@'%' identified by 'repl-pw'", "grant replication slave on *.* to repl@'%'")
    follow(b, a); follow(c, a)
    # REPLICATION SLAVE is optional: it lets the proxy find replicas by itself.
    accounts(a, "grant replication slave on *.* to funcache_mon@'%'")
    wait(lambda: all(x.run("select count(*) from test1.t") for x in (b, c)), 20, "replication")
    say("servers ready")

    # Knows only one replica; finds the others.
    P = Proxy("one", f'[backend]\naddress = "{b.address}"\n{MON}[reads]\nlisten = READS\nmax_lag = "6s"\n')
    # Knows all; refuses reads without a replica; does not look for more.
    R = Proxy("refuse", '[backend]\naddress = [' + ",".join(f'"{x.address}"' for x in s) + f']\n{MON}discover = false\n[reads]\nlisten = READS\nfallback = "refuse"\n')
    for x in (P, R):
        wait(lambda: x.roles() == (1, [2, 3]), 10, "roles")
    eq(P.where(), 1, "normal port")
    many = [P.connect(True) for _ in range(6)]
    eq(sorted(one(x, "select @@port") - BASE for x in many), [2, 2, 2, 3, 3, 3], "sessions on replicas")
    [x.close() for x in many]
    eq({P.where(True) for _ in range(20)}, {2, 3}, "one session after another uses both replicas")
    # Servers leave the configuration and come back, without a restart. Sessions on the others notice nothing.
    old = open(R.conf).read(); two = old.replace(f',"{c.address}"', ""); assert two != old
    def use(t): open(R.conf, "w").write(t); R.p.send_signal(signal.SIGHUP)
    on = {one(x, "select @@port") - BASE: x for x in [R.connect(True) for _ in range(4)]}; w = R.connect(); cur = w.cursor(); cur.execute("begin"); cur.execute("select 1"); eq(sorted(on), [2, 3])
    use(two); wait(lambda: R.roles() == (1, [2]), 5, "one replica less"); wait(lambda: lost(on[3]), 5, "its sessions end"); eq(one(on[2], "select @@port") - BASE, 2); eq(one(w, "select 2"), 2); eq(one(R.connect(True), "select @@port") - BASE, 2)
    use(old); wait(lambda: R.roles() == (1, [2, 3]), 5, "it is back"); eq(one(on[2], "select 3"), 3); eq(one(w, "select 4"), 4)
    say("found all servers, sessions spread over the replicas")
    a.run(*READER)
    F = Follower(a.address)
    F.check(a)
    eq(len(F.P.servers()), 3, "a proxy that reads the log is not a server")
    say("results end when data changes, also those read from replicas")

    # Lag: results from a replica that is 3 s behind, kept for 5 s, must never be older than 5 s.
    P.ctl("set", "user", "app", "--ttl", "5s")
    for x in (b, c):
        x.run("stop replica sql_thread", "change replication source to source_delay=3", "start replica sql_thread")
    stop = threading.Event()

    def write():
        w = a.connect()
        while not stop.is_set():
            w.query(f"update test1.t set v={time.time()} where id=1")
            time.sleep(0.05)

    th = threading.Thread(target=write); th.start()
    try:
        time.sleep(5)
        r, n = P.connect(True), P.connect()
        before = json.loads(P.ctl("status"))["totals"]
        worst, seen = 0, set()
        for _ in range(140):
            for x in (r, n):
                v = one(x, "select v from t where id=1")
                worst = max(worst, time.time() - v); seen.add(v)
            time.sleep(0.05)
        after = json.loads(P.ctl("status"))["totals"]
        hits = after["hit_local"] - before["hit_local"]
        assert worst < 5.3 and hits > 200 and len(seen) > 2, f"age {worst:.2f} s, {hits} hits, {len(seen)} results"
        r.close(); n.close()
        say(f"results are at most {worst:.1f} s old with a TTL of 5 s and replicas 3 s behind, {hits} of 280 from the cache")

        # One falls too far behind: no new sessions, and those it has end. The other one stays in use.
        c.run("stop replica sql_thread", "change replication source to source_delay=0", "start replica sql_thread")
        on = {}
        while len(on) < 2:
            x = P.connect(True); on.setdefault(one(x, "select @@port") - BASE, x)
        b.run("stop replica sql_thread", "change replication source to source_delay=60", "start replica sql_thread")
        wait(lambda: P.roles() == (1, [3]), 20, "slow replica not used")
        wait(lambda: lost(on[2]), 6, "session on the slow replica ends")
        eq(one(on[3], "select @@port"), c.port, "other session")
        eq({P.where(True) for _ in range(4)}, {3}, "new sessions")
        b.run("stop replica sql_thread", "change replication source to source_delay=0", "start replica sql_thread")
        wait(lambda: P.roles() == (1, [2, 3]), 20, "caught up")
        say("a replica that is too far behind is left out until it has caught up")
    finally:
        stop.set(); th.join()

    # Replication stopped everywhere.
    b.run("stop replica"); c.run("stop replica")
    for x in (P, R):
        wait(lambda: x.roles() == (1, []), 10, "no replicas")
    eq(P.where(True), 1, "reads fall back to the primary")
    try:
        R.connect(True); raise AssertionError("not refused")
    except pymysql.err.MySQLError as e:
        eq(e.args[0], 1105, str(e))
    b.run("start replica"); c.run("start replica")
    wait(lambda: P.roles() == (1, [2, 3]), 10, "replicas are back")
    say("without a replica: primary, or refused, as configured")

    # A replica 2 s behind must not bring old data back.
    b.run("stop replica sql_thread", "change replication source to source_delay=2", "start replica sql_thread")
    c.run("stop replica sql_thread", "change replication source to source_delay=2", "start replica sql_thread")
    F.write(a); x = F.P.connect(True); end = time.time() + 1.5
    while time.time() < end:
        one(x, SQL); time.sleep(0.02)
    wait(lambda: one(x, SQL) == F.n, 6, "change seen through a slow replica")
    y = F.P.connect(); eq((one(y, SQL), one(x, SQL)), (F.n, F.n), "new data on both ports")
    b.run("stop replica sql_thread", "change replication source to source_delay=0", "start replica sql_thread")
    c.run("stop replica sql_thread", "change replication source to source_delay=0", "start replica sql_thread")
    F.check(a)
    say("replicas behind the primary: no result from before a change stays")

    # Planned switch to b. Idle sessions end; a transaction may finish.
    idle, trx = P.connect(), P.connect()
    one(idle, "select 1")
    trx.query("start transaction"); one(trx, "select count(*) from t")
    b.run("stop replica", "reset replica all", "set global read_only=0")
    follow(a, b); follow(c, b)
    F.write(b)
    took = wait(lambda: P.roles() == (2, [1, 3]), 10, "roles after the switch")
    wait(lambda: lost(idle), 3, "idle session ends")
    eq(one(trx, "select @@port"), a.port, "transaction goes on")
    trx.query("commit"); time.sleep(0.3)
    eq(lost(trx), True, "session ends after the transaction")
    eq(P.where(), 2, "new sessions")
    P.connect().query("insert into t values (100, 1)")
    say(f"planned switch followed after {took:.1f} s")
    F.after_switch(b, F.n)
    assert "from now on" not in open(F.P.log).read().split("from now on", 1)[1], "the position should be valid on the new primary"
    say("changes are followed on the new primary, without a gap")

    # The primary hangs, somebody promotes c. Until then nothing is a primary: no guess.
    stuck = P.connect()
    wait(lambda: P.roles() == (2, [1, 3]), 5, "stable")
    end = []

    def sleeper():
        t = time.time()
        try:
            one(stuck, "select sleep(25)"); end.append("finished")
        except pymysql.err.MySQLError as e:
            end.append((e.args[0], time.time() - t))

    th = threading.Thread(target=sleeper); th.start()
    sh("docker", "pause", b.name)
    wait(lambda: P.roles()[0] is None, 15, "primary missing is noticed")
    c.run("stop replica", "reset replica all", "set global read_only=0")
    follow(a, c)
    wait(lambda: P.roles() == (3, [1]), 10, "roles after the failover")
    eq(P.where(), 3, "new sessions")
    th.join()
    assert end[0][0] in (2006, 2013), end
    F.write(c); F.after_switch(c, F.n)
    say(f"failover followed; a query on the hanging primary was ended after {end[0][1]:.0f} s")

    # The old primary returns, still writable. It must not be used: the one with a replica wins.
    sh("docker", "unpause", b.name)
    wait(lambda: P.servers()[b.address]["error"] is None, 15, "old primary answers")
    time.sleep(2)
    eq(P.roles(), (3, [1]), "old primary is back")
    say("an old primary that comes back is not used")

    # The monitoring account stops working: everything goes on with the last known primary.
    keep = P.connect()
    c.run("alter user funcache_mon@'%' identified by 'other'"); b.run("alter user funcache_mon@'%' identified by 'other'")
    for x in s:
        for (i,) in x.run("select id from information_schema.processlist where user='funcache_mon'"):
            x.run(f"kill {i}")
    wait(lambda: all(x["error"] for x in P.servers().values()), 20, "monitoring fails")
    time.sleep(1)
    eq((one(keep, "select @@port") - BASE, P.where()), (3, 3), "without monitoring")
    say("broken monitoring does not stop the service")
    c.run("alter user funcache_mon@'%' identified by 'mon-pw'")
    F.reset_log(c)
    say("changes are followed after the binary log was reset")


def mariadb():
    s = [Server(n) for n in (1, 2, 3)]
    [x.ready() for x in s]
    a, b, c = s

    def follow(x, source):
        x.run("stop slave", "reset slave all", f"change master to master_host='{source.host}', master_port={source.port}, master_user='repl', "
              "master_password='repl-pw', master_use_gtid=slave_pos, master_connect_retry=1", "start slave", "set global read_only=1")

    [x.run("reset master") for x in s]
    follow(b, a); follow(c, a)
    a.run("create user repl@'%' identified by 'repl-pw'", "grant replication slave on *.* to repl@'%'",
          "create database test1", "create table test1.t (id int primary key, v double)",
          "create user app@'%' identified by 'app-pw'", "grant all on test1.* to app@'%'",
          # As in the documentation.
          "create user funcache_mon@'%' identified by 'mon-pw'", "grant slave monitor, replication master admin, process on *.* to funcache_mon@'%'")
    wait(lambda: all(x.run("select count(*) from test1.t") for x in (b, c)), 20, "replication")
    wait(lambda: all(x.run("select count(*) from mysql.user where user='funcache_mon'")[0][0] for x in (b, c)), 20, "accounts")
    say("servers ready")
    P = Proxy("maria", f'[backend]\naddress = "{b.address}"\n{MON}[reads]\nlisten = READS\nmax_lag = "4s"\n')
    wait(lambda: P.roles() == (1, [2, 3]), 10, "roles")
    eq((P.where(), sorted({P.where(True) for _ in range(8)})[0] in (2, 3)), (1, True), "sessions")
    say("found all servers")
    a.run(*READER)
    F = Follower(a.address); F.check(a)
    say("results end when data changes, also those read from replicas")
    b.run("stop slave", "change master to master_delay=60", "start slave")
    for i in range(12):
        a.run(f"insert into test1.t values ({i}, 0)"); time.sleep(0.5)
    wait(lambda: P.roles() == (1, [3]), 10, "slow replica not used")
    b.run("stop slave", "change master to master_delay=0", "start slave")
    wait(lambda: P.roles() == (1, [2, 3]), 10, "caught up")
    say("a replica that is too far behind is left out until it has caught up")
    sh("docker", "kill", a.name)
    wait(lambda: P.roles()[0] is None, 10, "primary missing is noticed")
    c.run("stop slave", "reset slave all", "set global read_only=0")
    took = wait(lambda: P.roles()[0] == 3, 10, "promoted replica")
    F.write(c)
    follow(b, c)
    wait(lambda: P.roles() == (3, [2]), 10, "roles after the failover")
    F.after_switch(c, F.n)
    say("changes are followed on the new primary: " + ("started anew" if open(F.P.log).read().count("from now on") > 1 else "without a gap"))
    P.connect().query("insert into t values (100, 1)")
    say(f"failover followed {took:.1f} s after the promotion")


def group():
    seeds = ",".join(f"127.0.0.1:{BASE + n + 100}" for n in (1, 2, 3))
    s = [Server(n, "--plugin-load-add=group_replication.so", "--loose-group-replication-group-name=6f9a3c1e-0000-4000-8000-000000000001",
                f"--loose-group-replication-local-address=127.0.0.1:{BASE + n + 100}", f"--loose-group-replication-group-seeds={seeds}",
                "--loose-group-replication-start-on-boot=OFF", "--loose-group-replication-member-expel-timeout=0",
                "--loose-group-replication-recovery-get-public-key=ON") for n in (1, 2, 3)]
    [x.ready() for x in s]
    a = s[0]
    for x in s:
        x.run("set sql_log_bin=0", "create user repl@'%' identified by 'repl-pw'", "grant replication slave, backup_admin, connection_admin, group_replication_stream on *.* to repl@'%'",
              "set sql_log_bin=1", "reset binary logs and gtids",
              "change replication source to source_user='repl', source_password='repl-pw' for channel 'group_replication_recovery'")
    a.run("set global group_replication_bootstrap_group=ON", "start group_replication", "set global group_replication_bootstrap_group=OFF")
    accounts(a)
    for x in s[1:]:
        x.run("start group_replication")
    online = lambda: a.run("select count(*) from performance_schema.replication_group_members where member_state='ONLINE'")[0][0] == 3
    wait(online, 60, "three members")
    say("servers ready")
    P = Proxy("gr", f'[backend]\naddress = "{s[1].address}"\n{MON}[reads]\nlisten = READS\n')
    wait(lambda: P.roles() == (1, [2, 3]), 10, "roles")
    eq((P.where(), sorted(P.where(True) for _ in range(2))[0] in (2, 3)), (1, True), "sessions")
    say("found all members and the primary")
    a.run(*READER)
    F = Follower(a.address); F.check(a)
    say("results end when data changes, also those read from other members")
    # A planned change of the primary.
    idle = P.connect(); one(idle, "select 1")
    uuid = s[1].run("select @@server_uuid")[0][0]
    a.run(f"select group_replication_set_as_primary('{uuid}')")
    took = wait(lambda: P.roles() == (2, [1, 3]), 10, "roles after the change")
    wait(lambda: lost(idle), 3, "idle session ends")
    P.connect().query("insert into t values (100, 1)")
    F.write(s[1]); F.after_switch(s[1], F.n)
    say(f"planned change followed after {took:.1f} s")
    # The primary dies; the group elects another one by itself.
    t = time.time()
    sh("docker", "kill", s[1].name)

    def write():
        c = P.connect(); c.query("insert into t values (101, 1)"); c.close()
        return True

    wait(write, 40, "writes work again")
    took = time.time() - t
    p, r = P.roles()
    assert p in (1, 3) and r == [4 - p], (p, r)
    F.write(s[p - 1]); F.after_switch(s[p - 1], F.n)
    say(f"crash of the primary: writes through the proxy again after {took:.1f} s")
    # One of the remaining two dies: no majority, so no primary and no reads from an isolated member.
    sh("docker", "kill", s[p - 1].name)
    wait(lambda: P.roles() == (None, []), 30, "no majority")
    say("a member without majority is not used")


def galera():
    lib = "--wsrep-provider=/usr/lib/galera/libgalera_smm.so"
    s = []
    for n in (1, 2, 3):
        s.append(Server(n, "--wsrep-on=ON", lib, "--innodb-autoinc-lock-mode=2", "--wsrep-cluster-name=fctopo",
                        "--wsrep-cluster-address=gcomm://" + ("" if n == 1 else s[0].name),
                        f"--wsrep-node-name=n{n}", f"--wsrep-node-incoming-address={SUBNET}.{10 + n}:{BASE + n}", "--wsrep-sst-method=rsync"))
        s[-1].ready()
        size = lambda: s[0].run("show status like 'wsrep_cluster_size'")[0][1] == str(n) and s[-1].run("show status like 'wsrep_local_state'")[0][1] == "4"
        wait(size, 60, f"{n} nodes")
        if n == 1:
            accounts(s[0])
    say("servers ready")
    P = Proxy("galera", f'[backend]\naddress = "{s[0].address}"\n{MON}[reads]\nlisten = READS\n')
    wait(lambda: P.roles() == (1, [2, 3]), 10, "roles")
    eq((P.where(), {P.where(True) for _ in range(6)} <= {2, 3}), (1, True), "sessions")
    say("found all nodes; all writes go to one")
    s[0].run(*READER)
    F = Follower(s[0].address); F.check(s[0]); F.check(s[2])
    say("results end when data changes, on whatever node")
    # A node that is taken out for maintenance.
    s[1].run("set global wsrep_desync=ON")
    wait(lambda: P.roles() == (1, [3]), 10, "desynced node not used")
    s[1].run("set global wsrep_desync=OFF")
    wait(lambda: P.roles() == (1, [2, 3]), 10, "node is back")
    say("a node that is not synced is left out")
    t = time.time()
    sh("docker", "kill", s[0].name)

    def write():
        c = P.connect(); c.query("insert into t values (101, 1)"); c.close()
        return True

    wait(write, 40, "writes work again")
    say(f"crash of the node in use: writes through the proxy again after {time.time() - t:.1f} s")
    F.write(s[2]); F.after_switch(s[2], F.n)
    say("changes are followed on another node")
    one_writer(s)


def one_writer(s):
    """Proxies that start at different times write to the same node. Node 1 is down now."""
    fdb = os.environ.get("FDB_CLUSTER_FILE"); new = lambda name, fdb=None, more="": Proxy(name, f'[backend]\naddress = {json.dumps([x.address for x in s])}\n{more}{MON}' + (f'[fdb]\ncluster_file = "{fdb}"\nprefix = "writer-{os.getpid()}"\n' if fdb else ""))
    by = lambda P: [x["chosen_by"] for x in P.servers().values() if x["role"] == "primary"]
    alone = new("alone"); first = new("first", fdb, 'writer = "first"\n'); wait(lambda: alone.roles()[0] == first.roles()[0] == 2, 10, "node 2")
    eq((by(alone), by(first)), (["this proxy"], ["backend.writer"]))
    if fdb:
        A = new("first-of-all", fdb); wait(lambda: A.roles() == (2, [3]), 10, "the first choice"); B = new("second", fdb); wait(lambda: B.roles() == (2, [3]), 10, "the same"); eq((by(A), by(B)), (["all proxies together"],) * 2)
        assert "chosen by all proxies together" in A.ctl("servers"), A.ctl("servers")
        open(TMP + "/away", "w").write("a:b@127.0.0.1:1"); D = new("no-fdb", TMP + "/away"); wait(lambda: D.roles()[0] == 2, 15, "FoundationDB away: as without"); eq(by(D), ["this proxy"])
    # It had started the cluster, and has to join it now.
    sh("docker", "rm", "-fv", s[0].name); s[0] = Server(1, *[x for x in s[1].args if "cluster-address" not in x and "node-" not in x], f"--wsrep-cluster-address=gcomm://{s[1].name},{s[2].name}", "--wsrep-node-name=n1", f"--wsrep-node-incoming-address={s[0].address}"); wait(lambda: s[0].run("show status like 'wsrep_local_state'")[0][1] == "4", 60, "node 1 is back")
    took = wait(lambda: first.roles()[0] == 1, 10, "the first one again"); say(f'writer = "first": back on node 1 after {took:.1f} s'); time.sleep(2)
    # Node 2 could not be used while it sent its data to node 1, so they may be there already. Away from it, and it comes back.
    s[0].run("set global wsrep_desync=ON"); wait(lambda: all(P.roles()[0] in (2, 3) for P in [alone, first] + ([A, B] if fdb else [])), 10, "node 1 is not used"); s[0].run("set global wsrep_desync=OFF")
    wait(lambda: first.roles()[0] == 1, 10, "the first one again"); eq(alone.roles()[0] in (2, 3), True, "one that runs does not go back"); late = new("late"); wait(lambda: late.roles()[0] == 1, 10, "one that starts now, alone, takes another: what FoundationDB prevents")
    if not fdb: return
    C = new("third", fdb); wait(lambda: C.roles()[0], 10, "a choice"); n = A.roles()[0]; eq((n in (2, 3), [P.roles()[0] for P in (B, C)]), (True, [n] * 2), "all write to the same")
    say("proxies that start later write to the same node")
    sh("docker", "kill", s[n - 1].name); t = time.time(); seen = [set() for _ in range(3)]
    def moved():
        now = [P.roles()[0] for P in (A, B, C)]
        for x, r in zip(seen, now): x.add(r)
        return all(r not in (n, None) for r in now)
    wait(moved, 20, "another node"); now = {P.roles()[0] for P in (A, B, C)}; eq(len(now), 1, "the same one"); eq([x - {n, None} for x in seen], [now] * 3, "nobody was elsewhere in between"); eq((by(A), by(C)), (["all proxies together"],) * 2)
    say(f"crash of that node: all have the same new one after {time.time() - t:.1f} s")


def names():
    """One name leads to all servers, as with a headless Service of Kubernetes."""
    d = TMP + "/certs"; os.mkdir(d); os.chmod(TMP, 0o755)
    ssl = lambda *a: sh("openssl", *a)
    ssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=test ca", "-keyout", d + "/ca.key", "-out", d + "/ca.crt")
    ssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=db", "-keyout", d + "/tls.key", "-out", d + "/tls.csr")
    open(d + "/ext", "w").write("subjectAltName=DNS:db.test")
    ssl("x509", "-req", "-days", "2", "-in", d + "/tls.csr", "-CA", d + "/ca.crt", "-CAkey", d + "/ca.key", "-CAcreateserial", "-extfile", d + "/ext", "-out", d + "/tls.crt")
    [os.chmod(f"{d}/{f}", 0o644) for f in os.listdir(d)]
    tls = ["--ssl-ca=/certs/ca.crt", "--ssl-cert=/certs/tls.crt", "--ssl-key=/certs/tls.key"]

    def hosts(*n, more=""):
        with open(TMP + "/hosts.new", "w") as f:
            f.write("".join(f"{x} " + " ".join(f"127.0.5.{i}" for i in n) + "\n" for x in ("db.test", "other.test")) + more)
        os.rename(TMP + "/hosts.new", TMP + "/hosts")

    s = [Server(n, *tls) for n in (1, 2, 3)]
    [x.ready() for x in s]
    a, b, c = s
    [x.run("reset binary logs and gtids") for x in s]
    a.run("create user repl@'%' identified by 'repl-pw'", "grant replication slave on *.* to repl@'%'")
    follow(b, a); follow(c, a)
    accounts(a, "grant replication slave on *.* to funcache_mon@'%'")
    wait(lambda: all(x.run("select count(*) from test1.t") for x in (b, c)), 20, "replication")
    say("servers ready")
    hosts(1, 2)
    verify = f'tls = "verify"\nca = "{d}/ca.crt"\n'
    conf = lambda name, more="": f'[backend]\naddress = "{name}:{BASE}"\nconnect_timeout = "20s"\n{verify}{MON}{more}[reads]\nlisten = READS\n'
    N = Proxy("names", conf("db.test", "discover = false\n"))
    D = Proxy("discover", conf("db.test"))
    # The certificate is for another name.
    W = Proxy("wrong", conf("other.test"))

    def roles(p):
        r = {int(a.split(":")[0].rsplit(".", 1)[1]): s["role"] for a, s in p.servers().items()}
        return next((n for n, x in r.items() if x == "primary"), None), sorted(n for n, x in r.items() if x == "replica")

    at = lambda p, reads=False: one(p.connect(reads), "select @@server_id")
    wait(lambda: roles(N) == (1, [2]), 10, "roles of those behind the name")
    eq((at(N), at(N, True)), (1, 2), "sessions")
    eq({(x["configured_as"], x["found"]) for x in N.servers().values()}, {(f"db.test:{BASE}", False)})
    assert f"{b.address} (db.test:{BASE})" in N.ctl("servers"), N.ctl("servers")
    state = json.loads(N.ctl("state"))
    eq(state["server_groups"][0]["servers"][0]["configured_as"], f"db.test:{BASE}")
    # Found through the primary, by an address that is in no certificate.
    wait(lambda: roles(D) == (1, [2]) and "certificate" in (D.servers()[c.address]["error"] or ""), 10, "roles with discovery")
    wait(lambda: len(W.servers()) == 2 and all(x["error"] and "ertificate" in x["error"] for x in W.servers().values()), 15, "a certificate for another name is refused: " + W.ctl("servers"))
    say("each address behind the name is a server, and certificates are checked against the name")
    old = N.connect(); one(old, "select 1")
    hosts(1, 2, 3)
    took = wait(lambda: roles(N) == (1, [2, 3]), 12, "a new one")
    wait(lambda: roles(D) == (1, [2, 3]) and len(D.servers()) == 3, 12, "the same with discovery")
    # One that still answers stays, also if the name does not lead there, and nothing changes while nobody knows the name.
    hosts(1, 3); time.sleep(6); eq(roles(N), (1, [2, 3]), "still answers")
    os.rename(TMP + "/hosts", TMP + "/away"); time.sleep(6); eq(roles(N), (1, [2, 3]), "name unknown"); hosts(1, 3)
    sh("docker", "rm", "-f", b.name)
    wait(lambda: len(N.servers()) == 2 and roles(N) == (1, [3]), 15, "one is gone")
    eq(one(old, "select 2"), 2, "sessions on others stay")
    say(f"servers come (after {took:.1f} s) and go with the name")
    # Another one takes over, and the old one is not in the name any more.
    wait(lambda: c.run("show replica status") and c.run("select count(*) from test1.t"), 5, "replica")
    t = time.time()
    sh("docker", "rm", "-f", a.name); hosts(3)
    c.run("stop replica", "reset replica all", "set global super_read_only=0", "set global read_only=0")

    def write():
        x = N.connect(); x.query("insert into t values (101, 1)"); x.close()
        return True
    wait(write, 30, "writes work again")
    say(f"writes work again {time.time() - t:.1f} s after the crash of the primary")
    b = Server(2, *tls); hosts(2, 3); b.ready(); b.run("reset binary logs and gtids"); follow(b, c)
    wait(lambda: roles(N)[0] == 3 and 2 in roles(N)[1], 30, "a server that comes back under the same address")
    eq(at(N), 3)
    # Other settings: the same servers, found at once, and the sessions stay.
    keep = N.connect(); one(keep, "select 1")
    text = open(N.conf).read(); open(N.conf, "w").write(text.replace('interval = "500ms"', 'interval = "400ms"')); N.p.send_signal(signal.SIGHUP); time.sleep(2)
    eq(roles(N), (3, [2])); eq(one(keep, "select 3"), 3)
    open(N.conf, "w").write(text.replace(f"db.test:{BASE}", c.address).replace('tls = "verify"', 'tls = "required"')); N.p.send_signal(signal.SIGHUP)
    wait(lambda: list(N.servers()) == [c.address], 5, "an address instead of the name"); eq(at(N), 3)
    say("back under the same address; other settings while it runs")


ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BIN = os.environ.get("FUNCACHE", ROOT + "/target/debug/funcache")
TMP = tempfile.mkdtemp(prefix=f"fctopo-{KIND}-")
proxies = []
bad = False
try:
    if MARIADB:
        subprocess.run(["docker", "network", "create", "--subnet", SUBNET + ".0/24", NET], capture_output=True)
    globals()[KIND]()
    for p in proxies:
        assert "panicked" not in open(p.log).read(), "panic in " + p.log
except BaseException:
    bad = True
    print(f"FAIL  {KIND}\n" + "".join(f"  line {f.lineno}: {f.line}\n" for f in traceback.extract_tb(sys.exc_info()[2]) if f.filename == __file__)
          + f"  {sys.exc_info()[1]!r} {getattr(sys.exc_info()[1], 'stderr', '') or ''}\n  logs in {TMP}", flush=True)
    for p in proxies:
        try:
            print(p.ctl("servers"))
        except Exception:
            pass
finally:
    for p in proxies:
        p.p.terminate()
    if not (bad and os.environ.get("KEEP")):
        for n in (1, 2, 3):
            subprocess.run(["docker", "rm", "-f", f"fctopo-{KIND}-{n}"], capture_output=True)
        if MARIADB:
            subprocess.run(["docker", "network", "rm", NET], capture_output=True)
sys.exit(bad)
