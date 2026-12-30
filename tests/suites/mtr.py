#!/usr/bin/env python3
"""Runs the *.test files of MySQL or MariaDB on two equal servers in lockstep, the second one through FunCache, and
compares the replies packet by packet. See README.md."""
import argparse, glob, os, re, resource, sys, time
import pymysql

ap = argparse.ArgumentParser()
ap.add_argument("--direct", required=True, help="host:port of the first server")
ap.add_argument("--other", required=True, help="host:port of FunCache, or of the second server")
ap.add_argument("--admin", required=True, help="host:port of the second server itself, for cleaning up")
ap.add_argument("--suite", required=True, help="directory with t and include")
ap.add_argument("--out", default="", help="file for the differences: test, line, kind, statement, both sides")
ap.add_argument("--time", type=float, default=20, help="seconds per test")
ap.add_argument("--shard", default="0/1", help="i/n: only the i-th of n parts")
ap.add_argument("--twice", action="store_true", help="run each query twice, so that the second answer can come from the cache")
ap.add_argument("--comment", action="store_true", help="ask for caching with a comment in all queries whose result should not change by itself")
ap.add_argument("--prepare", action="store_true", help="use prepared statements where possible")
ap.add_argument("-v", action="store_true")
ap.add_argument("tests", nargs="*")
A = ap.parse_args()
PW = os.environ["MTR_PASSWORD"]
resource.setrlimit(resource.RLIMIT_AS, (3 << 30, 3 << 30))

SKIP_TEST = re.compile(r"^(mysqld_|mysqldump|mysqlbinlog|mysqlpump|shutdown|restart|upgrade|bootstrap|clone|rpl_|binlog|ndb|windows|dd_upgrade|keyring|mysql_upgrade|mysql_install|init_file|basedir|lowercase_table|named_pipe|shm)|_debug$|_big$|^big")
# Not possible in such a run, or (binary log) documented as something that following changes cannot cope with.
SKIP_STMT = re.compile(r"""(?isx)^\s*(shutdown|restart|clone|reset\s+(master|binary|persist)|purge|binlog|import\s+table|alter\s+instance
    |set\s+.*(sql_log_bin|binlog_format|persist|require_secure_transport|super_read_only|offline_mode|log_output|default_authentication|authentication_policy)
    |(set|alter|drop|rename)\s+(password|user).*\broot\b|set\s+password\s*=|flush\s+(binary|logs)|(start|stop|change)\s+(replica|slave|master|group|replication)
    |(un)?install)""")
LOCAL = re.compile(r"""@\s*(['"`]?)localhost\b\1""", re.I)
# Different each time, or from tables whose changes nobody announces.
VARIES = re.compile(r"""(?i)\b(rand|random_bytes|now|sysdate|cur(date|time)|current_\w+|localtime(stamp)?|utc_\w+|unix_timestamp|uuid\w*|sys_guid|sleep|benchmark
    |information_schema|performance_schema|mysql|sys|from_unixtime|statement_digest\w*|connection_id|nextval|lastval)\b""", re.X)
DEAD = (OSError, MemoryError, pymysql.err.MySQLError, EOFError)


def lenenc(p, i):
    n = p[i]
    if n < 251: return n, i + 1
    k = {252: 2, 253: 3, 254: 8}[n]
    return int.from_bytes(p[i + 1:i + 1 + k], "little"), i + 1 + k


class Conn:
    """One session: pymysql logs in, the rest are packets."""
    def __init__(self, addr, user="root", pw=None, db="test"):
        h, p = addr.rsplit(":", 1)
        self.c = pymysql.connect(host=h, port=int(p), user=user, password=PW if pw is None else pw, database=db or None, autocommit=None,
                                 charset="utf8mb4", local_infile=True, connect_timeout=10, read_timeout=25, ssl_disabled=True,
                                 client_flag=1 << 23)  # session tracking
        self.s = self.c._sock
        self.buf = b""
        self.pending = None

    def send(self, cmd, body=b""):
        d = bytes([cmd]) + body
        out, seq = b"", 0
        while True:
            part = d[:0xFFFFFF]; d = d[0xFFFFFF:]
            out += len(part).to_bytes(3, "little") + bytes([seq]); out += part; seq += 1
            if len(part) < 0xFFFFFF: break
        self.s.sendall(out)

    def _need(self, n):
        while len(self.buf) < n:
            d = self.s.recv(1 << 16)
            if not d: raise EOFError("connection closed")
            self.buf += d

    def packet(self):
        out = b""
        while True:
            self._need(4)
            n = int.from_bytes(self.buf[:3], "little"); self.seq = self.buf[3]
            self._need(4 + n)
            out += self.buf[4:4 + n]; self.buf = self.buf[4 + n:]
            if n < 0xFFFFFF: return out

    def flags(self, b):
        """Without the flags for a plan without index and a slow query: they depend on statistics and the machine."""
        return (int.from_bytes(b, "little") & ~0x830).to_bytes(2, "little")

    def eof(self, p):
        return p[:3] + self.flags(p[3:5]) if p[0] == 0xFE else p

    def until_eof(self, end):
        r, size, rest, n = [], 0, [], 0
        while True:
            p = self.packet(); n += 1
            if n & 1023 == 0 and time.time() > end: raise TimeoutError("result too large")
            if p[0] == 0xFF or p[0] == 0xFE and len(p) < 9: return r + rest, self.eof(p)
            size += len(p) | 1
            if size < 20_000_000: r.append(p)
            else: rest = [b"%d more rows, hash %d" % (1, hash(p)) if not rest else self.more(rest[0], p)]

    def more(self, was, p):
        """Of very large results, only the number and the sum of the hashes of the other rows are kept."""
        n, h = map(int, re.findall(rb"-?\d+", was))
        return b"%d more rows, hash %d" % (n + 1, h + hash(p))

    def reply(self):
        """[(kind, columns, rows, end)] for each result."""
        res, limit = [], time.time() + A.time
        while True:
            if len(res) & 63 == 63 and time.time() > limit: raise TimeoutError("too many results")
            p = self.packet()
            if p[0] == 0xFB:  # the client's file: there is none
                self.s.sendall(b"\0\0\0" + bytes([self.seq + 1]))
                p = self.packet()
            if p[0] == 0xFF: return res + [("error", [], [], p)]
            if p[0] == 0:
                _, i = lenenc(p, 1); _, i = lenenc(p, i)
                p = p[:i] + self.flags(p[i:i + 2]) + p[i + 2:]
                res.append(("ok", [], [], p)); more = p[i] & 8
            else:
                cols, end = self.until_eof(limit)
                if end[0] == 0xFF: return res + [("error", cols, [], end)]
                rows, end = self.until_eof(limit)
                res.append(("error" if end[0] == 0xFF else "rows", cols, rows, end)); more = end[0] == 0xFE and end[3] & 8
            if not more: return res

    def ask(self, q, prepare=False):
        self.start(q, prepare); return self.finish()

    def start(self, q, prepare=False):
        self.pending = (q, prepare)
        self.send(0x16 if prepare else 3, q)

    def finish(self):
        (q, prepare), self.pending = self.pending, None
        if not prepare: return self.reply()
        p = self.packet()
        if p[0] == 0xFF:
            code = int.from_bytes(p[1:3], "little")
            if code in (1295, 1064, 1461): return self.ask(q)  # not possible in this protocol
            return [("error", [], [], p)]
        sid, cols, params = p[1:5], int.from_bytes(p[5:7], "little"), int.from_bytes(p[7:9], "little")
        head = [("prepared", [], [], p[5:])]
        if params: head[0][1].extend(self.until_eof(time.time() + A.time)[0])
        if cols: head[0][1].extend(self.until_eof(time.time() + A.time)[0])
        if params:
            self.send(0x19, sid); return self.ask(q)
        self.send(0x17, sid + b"\0" + b"\1\0\0\0")
        r = self.reply()
        self.send(0x19, sid)
        return head + r

    def rows(self, q):
        """Text of the result as lists, for the test runner itself."""
        out = []
        for k, cols, rows, _ in self.ask(q if isinstance(q, bytes) else q.encode()):
            for r in rows:
                l, i = [], 0
                while i < len(r):
                    if r[i] == 0xFB: l.append(None); i += 1; continue
                    n, i = lenenc(r, i); l.append(r[i:i + n].decode("utf8", "replace")); i += n
                out.append(l)
        return out

    def names(self, cols):
        l = []
        for c in cols:
            i = 0
            for _ in range(5):
                n, i = lenenc(c, i); v = c[i:i + n]; i += n
            l.append(v.decode("utf8", "replace"))
        return l

    def close(self):
        try: self.s.close()
        except OSError: pass


# ------------------------------------------------------------------ the language of the tests

def open_quote(s):
    q, i = "", 0
    while i < len(s):
        c = s[i]
        if q:
            if c == "\\" and q != "`": i += 1
            elif c == q: q = ""
        elif c in "'\"`": q = c
        elif c == "#" or s.startswith("-- ", i):
            while i < len(s) and s[i] != "\n": i += 1
        elif s.startswith("/*", i):
            j = s.find("*/", i + 2)
            if j < 0: return "*"
            i = j + 1
        i += 1
    return q


def word(s, w):
    m = re.match(re.escape(w) + r"(?=$|[\s(])", s, re.I)
    return s[m.end():].strip() if m else None


def split(text):
    """[(line number, command or statement)]"""
    res, cur, start, delim = [], "", 0, ";"
    lines = text.split("\n"); i = -1
    while i + 1 < len(lines):
        i += 1
        l = lines[i].rstrip("\r"); t = l.strip()
        if not cur.strip():
            cur = ""; start = i + 1
            if not t or t[0] == "#": continue
            dashed = t.startswith("--")
            w = t[2:].strip() if dashed else t
            for c in ("perl", "write_file", "append_file"):
                a = word(w.rstrip(delim), c)
                if a is not None:
                    end = a.split()[-1] if a and not a.split()[-1].startswith("$") and len(a.split()) > (c != "perl") else "EOF"
                    while i + 1 < len(lines) and lines[i + 1].strip() != end: i += 1
                    i += 1; break
            else:
                if dashed:
                    d = word(w, "delimiter")
                    if d is not None: delim = d
                    else: res.append((start, "--" + w))
                    continue
                if t in "{}": res.append((start, t)); continue
                if re.match(r"(while|if)\s*\(", t):
                    if t.endswith("{"): res += [(start, t[:-1].strip()), (start, "{")]
                    else: res.append((start, t))
                    continue
                d = word(t, "delimiter")
                if d is not None:
                    if d.endswith(delim) and d != delim: d = d[:-len(delim)]
                    delim = d.strip() or ";"; continue
                rest = l
                q = ""
            if i >= len(lines) or lines[i].strip() == "EOF" or "rest" not in locals() or not (rest is l): continue
        rest = l + "\n"
        q, j, frm = open_quote(cur), 0, 0
        while j < len(rest):
            c = rest[j]
            if q == "*":
                if rest.startswith("*/", j): q = ""; j += 1
            elif q:
                if c == "\\" and q != "`": j += 1
                elif c == q: q = ""
            elif c in "'\"`": q = c
            elif rest.startswith("/*", j): q = "*"; j += 1
            elif c == "#" or rest.startswith("-- ", j): j = len(rest)
            elif rest.startswith(delim, j):
                cur += rest[frm:j]
                if cur.strip(): res.append((start, cur.strip()))
                cur = ""; start = i + 1; j += len(delim) - 1; frm = j + 1
            j += 1
        cur += rest[frm:]
    return res


IGNORED = set("""error echo disable_warnings enable_warnings disable_query_log enable_query_log disable_result_log enable_result_log sorted_result
replace_column replace_result replace_regex replace_numeric_round disable_info enable_info enable_metadata disable_metadata disable_abort_on_error
enable_abort_on_error disable_ps_protocol enable_ps_protocol vertical_results horizontal_results exec exec_in_background execw remove_file remove_files_wildcard
cat_file diff_files file_exists copy_file copy_files_wildcard list_files list_files_write_file list_files_append_file move_file mkdir rmdir force-rmdir force-cpdir chmod sleep die assert real_sleep
character_set result_format partially_sorted_result disable_connect_log enable_connect_log disable_reconnect enable_reconnect disable_async_client
enable_async_client disable_testcase enable_testcase disable_session_track_info enable_session_track_info disable_rpl_parse enable_rpl_parse
send_shutdown shutdown_server output lowercase_result query_attributes disable_view_protocol enable_view_protocol disable_ps2_protocol enable_ps2_protocol
disable_cursor_protocol enable_cursor_protocol disable_service_connection enable_service_connection disable_prepare_warnings enable_prepare_warnings
optimizer_trace sync_with_master save_master_pos sync_slave_with_master start_timer end_timer require result evalp evalp_ps disable_column_names enable_column_names
disable_query_verbose enable_query_verbose expr dirty_close ping enable_non_blocking_api disable_non_blocking_api disable_ps_warnings enable_ps_warnings remove_files""".split())


class Abort(Exception): pass


class Test:
    def __init__(self, name, diffs):
        self.name, self.diffs = name, diffs
        self.vars = {k: (v, v) for k, v in dict(ENGINE="InnoDB", DEFAULT_ENGINE="InnoDB", engine_type="InnoDB", mysql_errno="0", MYSQL_TEST_DIR="/tests",
                     MYSQLTEST_VARDIR="/tmp", MYSQLD_DATADIR="/var/lib/mysql", MYSQL_TMP_DIR="/tmp").items()}
        self.conns, self.conn, self.depth = {}, "default", 0
        self.end = time.time() + A.time
        self.ran = self.same = self.late = 0
        self.kinds = {}

    def pair(self, name=None):
        n = name or self.conn
        if n not in self.conns:
            if n != "default": raise Abort("no connection " + n)
            self.conns[n] = (Conn(A.direct), Conn(A.other))
        return self.conns[n]

    def expand(self, s):
        return tuple(re.sub(r"\\?\$\{?(\w+)\}?", lambda m: m[0][1:] if m[0][0] == "\\" else self.vars.get(m[1], ("", ""))[k], s) for k in (0, 1))

    def value(self, s):
        s = s.strip()
        if len(s) > 1 and s[0] == s[-1] == "`":
            out = []
            for c, q in zip(self.pair(), self.expand(s[1:-1])):
                r = c.rows(q); out.append("\t".join("NULL" if x is None else x for x in r[0]) if r else "")
            return tuple(out)
        m = re.match(r"query_get_value\((.*),\s*([^,]+?)\s*,\s*(\S+?)\s*\)\s*$", s, re.S | re.I)
        if m:
            out = []
            for c, q, n in zip(self.pair(), self.expand(m[1].strip().strip("\"'")), self.expand(m[3])):
                r = c.ask(q.encode()); v = "No such row"
                if r[0][0] == "rows":
                    names = c.names(r[0][1]); rows = c.rows(q)
                    if m[2].strip("`'\"") in names and n.isdigit() and int(n) <= len(rows): v = rows[int(n) - 1][names.index(m[2].strip("`'\""))] or "NULL"
                out.append(v)
            return tuple(out)
        if len(s) > 1 and s[0] == s[-1] and s[0] in "'\"": s = s[1:-1]
        return self.expand(s)

    def truth(self, c):
        c = c.strip()
        if c.startswith("(") and c.endswith(")"): c = c[1:-1].strip()
        if "`" not in c:
            for op in ("==", "!=", "<=", ">=", "<", ">"):
                if op in c:
                    x, y = (self.value(z)[0].strip() for z in c.split(op, 1))
                    try: x, y = float(x), float(y)
                    except ValueError: pass
                    return {"==": x == y, "!=": x != y, "<=": str(x) <= str(y) if type(x) != type(y) else x <= y, ">=": str(x) >= str(y) if type(x) != type(y) else x >= y,
                            "<": str(x) < str(y) if type(x) != type(y) else x < y, ">": str(x) > str(y) if type(x) != type(y) else x > y}[op]
        no = c.startswith("!")
        v = self.value(c[1:] if no else c)[0].strip()
        return (v not in ("", "0")) != no

    def file(self, path):
        if self.depth > 10 or not os.path.isfile(path): return
        self.depth += 1
        # The accounts of the tests are for the socket file; here, all connections use TCP.
        self.block(split(LOCAL.sub(r"@\g<1>127.0.0.1\1", open(path, encoding="utf8", errors="surrogateescape").read()).replace("@127.0.0.1", "@'127.0.0.1'")))
        self.depth -= 1

    def block(self, ls):
        i = 0
        while i < len(ls):
            if time.time() > self.end: raise Abort("time")
            no, text = ls[i]
            w = text[2:] if text.startswith("--") else text
            m = re.match(r"(while|if)\s*(\(.*)", w, re.S)
            if m:
                depth, j = 0, i + 1
                while j < len(ls):
                    depth += (ls[j][1] == "{") - (ls[j][1] == "}")
                    if depth == 0 and ls[j][1] == "}": break
                    j += 1
                body, i = ls[i + 2:j], j + 1
                n = 0
                while self.truth(m[2]) and n < 3000:
                    self.block(body); n += 1
                    if m[1] == "if": break
                    if time.time() > self.end: raise Abort("time")
                continue
            i += 1
            if not self.command(no, w, text.startswith("--")) and not text.startswith("--") and text not in "{}": self.statement(no, text)

    def command(self, no, w, dashed):
        k = re.match(r"[\w-]+", w)
        k = k[0].lower() if k else ""
        a = w[len(k):].strip()
        if k == "let":
            n, _, v = a.partition("=")
            v = v.strip()
            self.vars[n.strip().lstrip("$")] = self.value(v.rstrip(";") if dashed else v)
        elif k in ("inc", "dec"):
            n = a.strip(" ;$")
            v = self.vars.get(n, ("0", "0"))
            self.vars[n] = tuple(str((int(x) if x.lstrip("-").isdigit() else 0) + (1 if k == "inc" else -1)) for x in v)
        elif k == "source": self.source(self.expand(a.strip(" ;"))[0])
        elif k == "connect" and a: self.connect(no, a)
        elif k == "connection":
            n = self.expand(a.strip(" ;"))[0]
            if n: self.conn = n; self.pair()
        elif k == "disconnect":
            for c in self.conns.pop(self.expand(a.strip(" ;"))[0], ()): c.close()
        elif k == "eval": self.statement(no, a)
        elif k == "send" or k == "send_eval":
            if a: self.start(no, a if k == "send_eval" else a, k == "send_eval")
            else: self.sending = True
        elif k == "reap": self.reap(no)
        elif k in ("exit", "skip", "skip_if_hypergraph"):
            if k != "skip_if_hypergraph": raise Abort("exit")
        elif k in ("reset_connection",):
            for c in self.pair(): c.send(0x1F); c.reply()
        elif k == "change_user":
            for n in [self.conn]:
                for c in self.conns.pop(n, ()): c.close()
                self.conns[n] = (Conn(A.direct), Conn(A.other))
        elif k in ("query_vertical", "query_horizontal"): self.statement(no, a)
        elif k in IGNORED: pass
        else: return False
        return True

    def source(self, f):
        b = os.path.basename(f)
        if re.match(r"(have_)?debug|have_debug|.*restart|.*shutdown|start_mysqld|kill_mysqld|not_valgrind", b) and not b.startswith("not_"):
            raise Abort("needs " + b)
        if b == "wait_condition.inc":
            for k, c in enumerate(self.pair()):
                q = self.vars.get("wait_condition", ("select 1",) * 2)[k]
                t = time.time()
                while time.time() - t < 5:
                    r = c.rows(q)
                    if r and r[0][0] not in ("0", None, ""): break
                    time.sleep(0.02)
            return
        if re.match(r"have_|not_|count_sessions|wait_until_count_sessions|big_test|force_|no_", b): return
        if "/rpl/" in f or "/rpl_" in f: return
        if "wait" in b: time.sleep(0.1); return
        self.file(os.path.join(A.suite, f.replace("suite/../", "")))

    def connect(self, no, a):
        x = [y.strip(" \"'`") for y in self.expand(a.strip("() ;"))[0].split(",")]
        user = x[2] if len(x) > 2 and x[2] else "root"
        pw = x[3] if len(x) > 3 and x[3] else (None if user == "root" else "")
        db = x[4] if len(x) > 4 and x[4] else "test"
        db = "" if db == "*NO-ONE*" else db
        got = []
        for addr in (A.direct, A.other):
            r = None
            for d in (db, ""):
                try: r = Conn(addr, user, pw, d); break
                except (AttributeError, NotImplementedError): r = pymysql.err.NotSupportedError(0, "not in this client"); break
                except pymysql.err.MySQLError as e:
                    r = e
                    if e.args[0] != 1044 or len(x) > 4 and x[4]: break
            got.append(r)
        ok = [isinstance(r, Conn) for r in got]
        self.ran += 1
        if ok == [True, True]:
            self.conns[x[0]] = tuple(got); self.conn = x[0]; self.same += 1
        elif ok == [False, False] and got[0].args[0] == got[1].args[0]: self.same += 1
        else:
            for r in got:
                if isinstance(r, Conn): r.close()
            self.differ(no, "login", "connect " + user, *(("ok" if o else str(r)) for o, r in zip(ok, got)))
            raise Abort("login")

    # -------------------------------------------------------------- statements

    def start(self, no, q, _=False):
        if SKIP_STMT.match(q): return
        for c, x in zip(self.pair(), self.expand(q) if "$" in q else (q, q)): c.start(x.encode("utf8", "surrogateescape"))

    def reap(self, no):
        a, b = self.pair()
        if a.pending and b.pending:
            q = a.pending[0].decode("utf8", "replace")
            self.compare(no, q, *self.both())

    def both(self):
        out = []
        for c in self.pair():
            try: out.append(c.finish())
            except DEAD as e: out.append(e)
        if any(isinstance(x, Exception) for x in out):
            for c in self.conns.pop(self.conn, ()): c.close()
            if self.conn != "default": self.lost = True
        return out

    sending = False

    def statement(self, no, q):
        if self.sending: self.sending = False; return self.start(no, q)
        if SKIP_STMT.match(q): return
        qs = [x.encode("utf8", "surrogateescape") for x in (self.expand(q) if "$" in q else (q, q))]
        reads = re.match(r"[\s(]*(select|with|table|values)\b", q, re.I)
        if A.comment and reads and not any(VARIES.search(x.decode("utf8", "replace")) for x in qs): qs = [b"/* sqlcache: ttl=1h */ " + x for x in qs]
        for _ in range(2 if A.twice and reads else 1):
            p = self.pair()
            if p[0].pending: return
            for c, x in zip(p, qs): c.start(x, A.prepare)
            a, b = self.both()
            if A.twice and reads and not isinstance(a, Exception) and not isinstance(b, Exception) and self.kind(q, a, b)[0]:
                # The change may not have arrived yet: FunCache follows the binary log.
                time.sleep(0.2)
                for c, x in zip(p, qs): c.start(x, A.prepare)
                a2, b2 = self.both()
                if not isinstance(a2, Exception) and not isinstance(b2, Exception) and not self.kind(q, a2, b2)[0]:
                    self.late += 1; self.note(no, "late", q, *self.kind(q, a, b)[1:]); a, b = a2, b2
            self.compare(no, q, a, b)
            if isinstance(a, Exception) or isinstance(b, Exception): raise Abort("connection lost")

    def kind(self, q, a, b):
        """What differs first, and both sides of it."""
        if len(a) != len(b): return "results", len(a), len(b)
        for (k1, c1, r1, e1), (k2, c2, r2, e2) in zip(a, b):
            if k1 != k2: return k1 + "/" + k2, e1, e2
            if c1 != c2:
                x = next(((x, y) for x, y in zip(c1, c2) if x != y), (len(c1), len(c2))); return ("columns", *x)
            if r1 != r2:
                if not re.search(r"order\s+by", q, re.I): r1, r2 = sorted(r1), sorted(r2)
                if r1 != r2:
                    x = next(((x, y) for x, y in zip(r1, r2) if x != y), (f"{len(r1)} rows", f"{len(r2)} rows")); return ("rows", *x)
            if e1 != e2: return "error" if k1 == "error" else "end", e1, e2
        return "", "", ""

    def compare(self, no, q, a, b):
        if isinstance(a, Exception) and isinstance(b, Exception): return
        self.ran += 1
        if isinstance(a, Exception) or isinstance(b, Exception): return self.differ(no, "lost", q, repr(a)[:200], repr(b)[:200])
        k, x, y = self.kind(q, a, b)
        if k: self.differ(no, k, q, x, y)
        else: self.same += 1

    def differ(self, no, kind, q, a, b):
        self.kinds[kind] = self.kinds.get(kind, 0) + 1
        self.note(no, kind, q, a, b)

    def note(self, no, kind, q, a, b):
        if self.diffs:
            f = lambda s: re.sub(r"\s+", " ", s if isinstance(s, str) else repr(s))[:600]
            print(self.name, no, kind, f(q), f(a), f(b), sep="\t", file=self.diffs, flush=True)

    def run(self):
        why = ""
        try: self.file(f"{A.suite}/t/{self.name}.test")
        except Abort as e: why = str(e)
        except Exception as e: why = "runner: " + repr(e)[:100]
        for p in self.conns.values():
            for c in p: c.close()
        return why


# ------------------------------------------------------------------ between two tests

class Admin:
    """Gives a server back the state of a new one."""
    def __init__(self, addr):
        self.addr = addr
        self.c = Conn(addr, "suite_admin", db="")
        self.maria = "Maria" in self.c.rows("select version()")[0][0]
        self.sys = {"mysql", "sys", "information_schema", "performance_schema"}
        # As in the environment that the tests are written for: every account may use the database test.
        p = [r[0] for r in self.c.rows("select column_name from information_schema.columns where table_schema='mysql' and table_name='db' and column_name like '%\\_priv'")]
        self.everyone = f"insert ignore into mysql.db (host, db, user, {', '.join(p)}) values " + ", ".join(f"('%', '{d}', ''" + ", 'Y'" * len(p) + ")" for d in ("test", "test\\\\_%"))
        self.globals = self.read()
        self.users = {tuple(r) for r in self.c.rows("select user, host from mysql.user")}

    def read(self):
        t = "information_schema.global_variables" if self.maria else "performance_schema.global_variables"
        skip = re.compile("gtid|timestamp|^last|hostname|server_uuid|binlog_format")
        return {k.lower(): v for k, v in self.c.rows(f"select variable_name, variable_value from {t}") if not skip.search(k.lower())}

    def clean(self):
        me = self.c.rows("select connection_id()")[0][0]
        # Events that are running outlive their database, and would write into the tables of a later test.
        for d, e in self.c.rows("select event_schema, event_name from information_schema.events"): self.c.ask(f"drop event `{d}`.`{e}`".encode())
        end = time.time() + 10
        while True:
            busy = [i for i, u in self.c.rows("select id, user from information_schema.processlist") if i != me and u not in ("system user", "event_scheduler", "funcache_log")]
            if not busy: break
            if time.time() > end: print("still running after the test:", self.c.rows("show processlist"), file=sys.stderr, flush=True); break
            for i in busy: self.c.ask(b"kill " + i.encode())
            time.sleep(0.02)
        for r in self.c.rows("xa recover"): pass
        self.c.ask(b"unlock tables"); self.c.ask(b"set foreign_key_checks=0")
        for (d,) in self.c.rows("show databases"):
            if d.lower() not in self.sys: self.c.ask(("drop database `" + d.replace("`", "``") + "`").encode())
        # Some tests change the account that they run with.
        for q in ("create user if not exists root@'127.0.0.1'", f"alter user root@'127.0.0.1' identified by '{PW}'" + ("" if self.maria else " account unlock password expire default"),
                  "grant all on *.* to root@'127.0.0.1' with grant option", self.everyone, "flush privileges"): self.c.ask(q.encode())
        for u, h in self.c.rows("select user, host from mysql.user"):
            if (u, h) not in self.users: self.c.ask(f"drop {'role' if self.maria and not h else 'user'} `{u}`{'' if self.maria and not h else f'@`{h}`'}".encode())
        for k, v in self.read().items():
            old = self.globals.get(k)
            if old is not None and v != old:
                x = old if re.fullmatch(r"-?\d+(\.\d+)?", old) else "'" + old.replace("\\", "\\\\").replace("'", "''") + "'"
                self.c.ask(f"set global {k} = {x}".encode())
        self.c.ask(b"create database test")


def main():
    names = A.tests or sorted(n for n in (os.path.basename(f)[:-5] for f in glob.glob(A.suite + "/t/*.test")) if not SKIP_TEST.search(n))
    i, n = map(int, A.shard.split("/"))
    diffs = open(A.out, "w", errors="replace") if A.out else None
    admins = [Admin(A.direct), Admin(A.admin)]
    for name in names[i::n]:
        for k, a in enumerate(admins):
            try: a.clean()
            except DEAD: admins[k].c = Conn(a.addr, "suite_admin", db=""); admins[k].clean()
        t0 = time.time(); t = Test(name, diffs); why = t.run()
        print(f"{name}\t{t.same}\t{t.ran}\t{t.late}\t{time.time() - t0:.1f}\t{why}\t{t.kinds or ''}", flush=True)


main()
