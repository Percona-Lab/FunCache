#!/usr/bin/env python3
"""Tables and charts of docs/compare/, from the results of https://github.com/Percona-Lab/cache-bench.

  compare.py collect mysql DIR...   medians of the JSON files in DIR go to docs/compare/results.json
  compare.py collect mongodb FILE   the output of the comparison with BSONic
  compare.py write                  fills the parts between <!-- table ... --> marks, draws the charts
"""
import collections
import glob
import html
import json
import pathlib
import re
import statistics
import sys

OUT = pathlib.Path(__file__).parent.parent / "docs/compare"
NAMES = {"funcache": "FunCache", "proxysql": "ProxySQL", "maxscale": "MaxScale", "readyset-shallow": "ReadySet", "pgpool": "Pgpool-II"}
# Built-in examples, and variants for one scenario; scenarios about suspected defects that their makers do not know yet are not published.
SKIP = {"wait", "naive"}
WITHHELD = {"H10", "C5", "C6", "C1"}
# What is needed to tell runs of one scenario apart
BY = {"P1": ["cached", "bytes"], "M7": ["cached", "same"]}

small, big = "cache_mb=64", "cache_mb=1024"
hit, miss, large = "P1 cached=1 bytes=1000", "P1 cached=0 bytes=1000", "P1 cached=1 bytes=1000000"
# Name of the test: what happens, why it matters (both are shown when the mouse is over the name), and how to read the result.
TESTS = {
    "Small results": ("64 clients read results of 1 KB that are all in the cache, each again as soon as it has the answer.",
        "It shows how much the proxy can answer before its processor is full.",
        "1,000 different queries for 5 seconds. Clients, proxy and the simulated database share 8 CPUs. So the processor time for each request says more than the number of requests, and holds on other machines, too."),
    "Large results": ("16 clients read results of 1 MB that are all in the cache, as fast as they can.",
        "Reports and lists are large, and copying them costs more than finding them.",
        "20 different queries for 5 seconds."),
    "Not cached": ("64 clients send queries that nobody asked to cache. They pass through to a database that answers at once.",
        "Most queries of an application are not cached, and each of them pays for the way through the proxy.",
        "Results of 1 KB, for 5 seconds. [How much time it adds to one query](../latency.md) was measured separately, with real databases."),
    "Hot result expires": ("2,000 requests per second ask for the same result. The query takes 0.1 s, and the result may live for 1 s, so it expires ten times.",
        "When a popular result ends, hundreds of clients can miss it at the same moment and all ask the database: a stampede.",
        "10 queries would be enough: one each time the result expires. Up to 15 is no load that a database notices; without protection it would be about 2,000. "
        "The slowest 1% shows whether clients had to wait for the new result. They do not if it is fetched before the old one expires, or if the old one is still served meanwhile. "
        "ProxySQL and MaxScale do the latter with a *soft* time to live, which we set for them; it is off by default."),
    "Many expire together": ("2,000 different results are stored at the same moment, and so they all expire at the same moment, every 3 s. 4,000 requests per second ask for them.",
        "This is what happens after a start, a flush or a batch job: the database is idle, and then gets everything at once.",
        "Measured is the largest number of queries that the database had at the same time. Fewer is better. No product avoids the wave here, they only flatten it. The query takes 50 ms, so about 50 ms for the slowest 1% means that these clients waited for the database once."),
    "Slow query, short life": ("A query takes 600 ms, and its result may be only 200 ms old. 500 requests per second ask for it, for 8 s.",
        "It happens when the database gets slower than anybody expected. If each client that asks meanwhile starts the same query again, a slow database gets thousands of queries instead of a dozen.",
        "If the query runs only once at a time, 10 to 13 queries are enough. **Thousands** mean that every client that arrives in these 600 ms starts the same query again: about 300 at the same time. ProxySQL, MaxScale and Pgpool-II do that. FunCache and ReadySet run it once, and the others wait for the result.\n\n"
        "**Why 10 for one and 13 or 14 for the other?** They count the age of a result differently. FunCache counts from the *start* of the query, since the data can change from then on. So the result is too old as soon as it arrives: those who were waiting get it, and the next client starts the query again. That is one query every 600 ms. "
        "ReadySet counts from when the result *arrives* and keeps it for 200 ms more: one query every 800 ms, with data that is up to 800 ms old. Neither is better for the database in practice, so both are marked as best."),
    "Result turns out uncacheable": ("100 clients ask for the same result at the same time, and wait for the one that runs the query. Then the result comes with a warning, and is not cached.",
        "Waiting for each other is good if there is something to share. If not, a proxy that lets them go one after the other makes the last one wait very long.",
        "Measured is how long the last client waited, as a multiple of the 100 ms that the query takes. 1× is the best possible: all run their own query at once. That is also the largest load for the database. FunCache runs at most 32 at a time here, to protect it, and so the last one waits for about five queries. "
        "After three such results in a row, clients of that kind of query no longer wait for each other."),
    "One huge result": ("The cache is 70% full of popular results. Then one client reads a single result as large as the whole cache.",
        "One export or report should not throw out what everybody else uses.",
        "Measured is how many of the 3,356 popular results had to be fetched from the database again in the next 10 s."),
    "Used only once": ("The cache is 70% full of popular results. Then 1,000 queries per second come that are never repeated, with results of 16 KB, for 10 s.",
        "A search engine's robot, or a batch job that walks through a table, does this. A cache that always keeps the newest results loses the useful ones.",
        "The new results are two to three times the size of the cache. Measured is how many of the popular results had to be fetched from the database again in these 10 s."),
    "Restart": ("The proxy is stopped and started again under load, so its cache is empty. 2,000 requests per second go on, but the database can only run 400 of these queries per second.",
        "Systems that depend on their cache often do not recover from losing it: clients give up after a second and ask again, which makes even more load.",
        "A query takes 40 ms, and the database runs 16 at a time. A client gives up after 1 s and tries again, up to three times. **Time to recover** is the time until 99% of the requests are fast again, and stay so. **Failed requests** are those that got no answer in any of the four attempts, in the 20 s after the restart.\n\n"
        "With 2,000 different queries the database needs 5 s to run each of them once, but many times longer if clients that want the same result each run their own."),
    "Slow database": ("The database gets slow for 5 s: each query takes 510 ms instead of 10 ms. Then it is fast again. Results live for 2 s, and 1,000 requests per second go on all the time.",
        "A backup, a lock or a failing disk does this. A short problem must not become a long one because of all the queries that pile up.",
        "The database runs 16 queries at a time. A client gives up after 1 s and tries again, up to three times. Measured are the requests that got no answer in any of the four attempts, from the moment the database got slow until 10 s after it was fast again."),
    "Full cache, small results": ("The cache is filled with twice as many results of 200 bytes as fit.",
        "With small results, the memory for bookkeeping is larger than the data. Some products count it, and others take it on top of the limit that you set.",
        "Two numbers belong together: the memory that the process really takes, where the best is closest to the limit, and how many results it holds for that. More memory than the limit can end a process in a container; much less means that you paid for memory which is not used."),
    "Mixed sizes": ("Results of very different size replace each other in a full cache, until ten times the size of the cache has passed through.",
        "Memory gets fragmented this way, and a process can grow far over the limit in the course of days.",
        "Memory of the process in the last round. The best is closest to the limit."),
    "Most expire": ("The cache is full, then 95% of the results expire.",
        "Other programs on the machine could use this memory, if it is given back.",
        "Memory of the process when the cache is full, where the best is closest to the limit, and 20 s after the results have expired, where less is better."),
    "Connections": ("5,000 clients connect, each reads one result of 20 KB, and they stay connected.",
        "Applications keep many connections open that do nothing most of the time.",
        "Memory of the process for each connection."),
    "Slow clients": ("50 clients read a result of 20 MB each, at 5 MB per second.",
        "A proxy that first reads the whole result into memory needs 1 GB here, whatever the size of its cache.",
        "Memory that the process takes in addition. The results add up to 1 GB, and the cache has 64 MB. When they are to be cached, a proxy may have to hold more of them, until it knows that they are too large."),
    "Many statements": ("50,000 statements that differ in more than their values, for example in the number of elements of a list.",
        "Generated SQL looks like this. What a proxy remembers about each statement can add up to more than the cache.",
        "Memory that the process takes in addition to a full cache."),
    "Light load": ("50 requests per second for 3 MB of popular results, and now and then a large result.",
        "On a small server, the memory that a proxy needs anyway counts more than the cache.",
        "Memory of the process after one minute."),
}
# {part of the page: [(test, what is measured, run, metric, unit, what is best)]}. Best is hi, lo, a limit to be close to in MB, or ("lo", n): all up to n are equally good.
TABLES = {
    "speed": [
        ("Small results", "requests per second", hit, "requests_per_s", "", "hi"),
        ("", "median", hit, "p50_ms", "ms", "lo"),
        ("", "slowest 1%", hit, "p99_ms", "ms", "lo"),
        ("", "processor time for each", hit, "cache_cpu_us_per_request", "µs", "lo"),
        ("Large results", "requests per second", large, "requests_per_s", "", "hi"),
        ("", "processor time for each", large, "cache_cpu_us_per_request", "µs", "lo"),
        ("Not cached", "requests per second", miss, "requests_per_s", "", "hi"),
        ("", "processor time for each", miss, "cache_cpu_us_per_request", "µs", "lo"),
    ],
    "stress": [
        ("Hot result expires", "queries sent to the database", "H1", "executions", "", ("lo", 15)),
        ("", "slowest 1% of the clients", "H1", "p99_ms", "ms", "lo"),
        ("Many expire together", "most queries at once at the database", "H3", "peak_at_db", "", "lo"),
        ("", "slowest 1% of the clients", "H3", "p99_ms", "ms", "lo"),
        ("Slow query, short life", "queries sent to the database", "H9", "executions", "", ("lo", 15)),
        ("Result turns out uncacheable", "wait of the last client, in query times", "H6", "slowest_in_query_times", "×", "lo"),
        ("One huge result", "popular results lost", "M1", "popular_fetched_again_pct", "%", "lo"),
        ("Used only once", "popular results lost", "M3", "popular_fetched_again_pct", "%", "lo"),
        ("Restart", "time to recover", "F1", "recovery_ms", "ms", "lo"),
        ("", "failed requests", "F1", "given_up_after_pct", "%", "lo"),
        ("Slow database", "failed requests", "F2", "given_up_after_pct", "%", "lo"),
    ],
    "memory": [
        ("Full cache, small results", "64 MB: memory of the process", f"M9 {small}", "mem_end_mb", "MB", 64),
        ("", "64 MB: results in it", f"M9 {small}", "still_cached", "", "hi"),
        ("", "1 GB: memory of the process", f"M9 {big}", "mem_end_mb", "MB", 1024),
        ("", "1 GB: results in it", f"M9 {big}", "still_cached", "", "hi"),
        ("Mixed sizes", "64 MB: memory of the process", f"M10 {small}", "mem_round_10_mb", "MB", 64),
        ("", "1 GB: memory of the process", f"M10 {big}", "mem_round_10_mb", "MB", 1024),
        ("Most expire", "64 MB: when full", f"M11 {small}", "mem_full_mb", "MB", 64),
        ("", "64 MB: 20 s later", f"M11 {small}", "mem_afterwards_mb", "MB", "lo"),
        ("", "1 GB: when full", f"M11 {big}", "mem_full_mb", "MB", 1024),
        ("", "1 GB: 20 s later", f"M11 {big}", "mem_afterwards_mb", "MB", "lo"),
        ("Connections", "memory for each", f"M13 {small}", "kb_per_used_connection", "KB", "lo"),
        ("Slow clients", "not cached: memory added", f"M7 {small} cached=0 same=0", "mem_growth_mb", "MB", "lo"),
        ("", "to be cached: memory added", f"M7 {small} cached=1 same=0", "mem_growth_mb", "MB", "lo"),
        ("Many statements", "memory added", f"M14 {small}", "mem_growth_mb", "MB", "lo"),
        ("Light load", "memory of the process", f"M15 {small}", "mem_at_the_end_mb", "MB", "lo"),
    ],
}
BEST, WORST = "🟢 ", "🔻 "
# So much is no difference, whatever 10% of it is.
NO_DIFFERENCE = {"%": 1, "MB": 5, "×": 0.25}


def marks(values, best, unit=""):
    """Best and worst in a row. Values within 10% of these get the same mark, and if all are, there is none."""
    known = [v for v in values if v is not None]
    if len(known) < 2:
        return [""] * len(values)
    near = lambda a, b: abs(a - b) <= max(0.1 * abs(b), NO_DIFFERENCE.get(unit, 0))
    if isinstance(best, int):
        far = lambda v: abs(v - best)
    elif best == "hi":
        far = lambda v: -v
    else:
        n = best[1] if isinstance(best, tuple) else 0
        far = lambda v: max(v, n)
    first, last = min(known, key=far), max(known, key=far)
    good = lambda v: near(v, first) or far(v) <= far(first)
    if good(last):
        return [""] * len(values)
    return ["" if v is None else BEST if good(v) else WORST if near(v, last) else "" for v in values]


def anchor(name):
    return re.sub(r"[^a-z0-9 -]", "", name.lower()).replace(" ", "-")


def test_link(name):
    """The name of a test with its explanation when the mouse is over it; the link is for those without a mouse."""
    if not name:
        return ""
    what, why, _ = TESTS[name]
    return f'**[{name}](tests.md#{anchor(name)} "{what} {why}")**'


def tests():
    out = []
    for part, title in (("speed", "Speed"), ("stress", "Under stress"), ("memory", "Memory")):
        out.append(f"## {title}\n")
        for name in dict.fromkeys(r[0] for r in TABLES[part] if r[0]):
            what, why, reading = TESTS[name]
            out.append(f"### {name}\n\n{what}\n\n**Why it matters:** {why}\n\n**The numbers:** {reading}\n")
    return "\n".join(out).rstrip()


ORDER = {"mysql": ["funcache", "proxysql", "maxscale", "readyset-shallow"], "postgresql": ["funcache", "proxysql", "pgpool", "readyset-shallow"]}


def number(v):
    if v is None:
        return "–"
    v = max(v, 0)  # memory that was given back counts as none added
    if v >= 1000:
        return f"{float(f'{v:.3g}'):,.0f}"
    return f"{v:.0f}" if v >= 100 or v == round(v) else f"{float(f'{v:.2g}'):g}"


def key(r):
    s, p = r["scenario"], r["params"]
    by = BY.get(s, []) if s[0] != "M" else ["cache_mb"] * (s not in ("M1", "M3")) + BY.get(s, [])
    return " ".join([s, *(f"{k}={p[k]}" for k in by)])


def collect(db, dirs):
    runs = collections.defaultdict(lambda: collections.defaultdict(list))
    for d in dirs:
        for f in glob.glob(f"{d}/**/*.json", recursive=True):
            r = json.load(open(f))
            if r["scenario"] == "M13" and r["metrics"]["failed"]:
                continue  # memory for connections that were refused says nothing
            if r["target"] in NAMES and r["scenario"] not in WITHHELD:
                runs[key(r)][r["target"]].append(r["metrics"])
    path = OUT / "results.json"
    data = json.loads(path.read_text()) if path.exists() else {}
    data[db] = {
        k: {t: {"runs": len(ms), **{m: statistics.median(x[m] for x in ms if m in x) for m in sorted({m for x in ms for m in x})}} for t, ms in sorted(v.items())}
        for k, v in sorted(runs.items())
    }
    path.write_text(json.dumps(data, indent=1) + "\n")


def collect_mongodb(path):
    runs = collections.defaultdict(lambda: collections.defaultdict(list))
    for x, n, rate, p50, p99, rest in re.findall(r"^(\S+) threads=(\d+) (\d+) req/s +median (\d+) us +99% (\d+) us(.*)$", open(path).read(), re.M):
        mem = re.search(r"-> (\d+) MB", rest)
        runs[f"{n} client{'s' if n != '1' else ''}"][x.replace("bst-", "")].append(
            {"requests_per_s": int(rate), "p50_us": int(p50), "p99_us": int(p99), **({"mem_end_mb": int(mem[1])} if mem else {})}
        )
    return {k: {t: {"runs": len(ms), **{m: statistics.median(x[m] for x in ms) for m in ms[0]}} for t, ms in v.items()} for k, v in runs.items()}


def table_mongodb(m):
    ts = {"direct": "without a proxy", "funcache": "FunCache", "bsonic": "BSONic"}
    out = ["| | " + " | ".join(ts.values()) + " |", "|---|--:|--:|--:|"]
    for run in m:
        for what, metric, unit in (("requests per second", "requests_per_s", ""), ("median", "p50_us", " µs"), ("slowest 1%", "p99_us", " µs")):
            values = [m[run][t][metric] for t in ts]
            signs = marks(values, "hi" if metric == "requests_per_s" else "lo")
            out.append(f"| {run}: {what} | " + " | ".join(s + number(v) + unit for s, v in zip(signs, values)) + " |")
    values = [m["32 clients"][t]["mem_end_mb"] for t in ("funcache", "bsonic")]
    out.append("| Memory of the proxy with all 50,000 results | | " + " | ".join(s + number(v) + " MB" for s, v in zip(marks(values, "lo", "MB"), values)) + " |")
    return "\n".join(out)


def fill(page, name, new):
    text = page.read_text()
    page.write_text(re.sub(rf"(<!-- table {name} -->\n).*?(<!-- end -->)", lambda m: m[1] + new + "\n" + m[2], text, flags=re.S))


def table(data, db, name):
    ts = ORDER[db]
    out = ["| Test | Measured | " + " | ".join(NAMES[t] for t in ts) + " |", "|---|---|" + "--:|" * len(ts)]
    for test, what, run, metric, unit, best in TABLES[name]:
        ms = [data[db].get(run, {}).get(t, {}) for t in ts]
        signs = marks([max(m[metric], 0) if metric in m else None for m in ms], best, unit)
        cells = []
        for m, sign in zip(ms, signs):
            c = number(m.get(metric))
            if metric == "recovery_ms" and m.get("recovered") == 0:
                c = f"over {m[metric] / 1000:.0f} s"
            elif metric == "recovery_ms" and c != "–":
                c = f"{m[metric] / 1000:.1f} s"
            elif c != "–" and unit:
                c += ("" if unit in "%×" else " ") + unit
            cells.append(sign + c)
        out.append(f"| {test_link(test)} | {what} | " + " | ".join(cells) + " |")
    return "\n".join(out)


STYLE = """<style>
text{font:13px system-ui,-apple-system,'Segoe UI',sans-serif;fill:#52514e}.t{font-weight:600;font-size:14px;fill:#0b0b0b}.v{fill:#0b0b0b}
.s{fill:#fcfcfb}.b{fill:#2a78d6}.a{stroke:#c3c2b7}.l{stroke:#0b0b0b;stroke-dasharray:3 3}
@media (prefers-color-scheme:dark){text{fill:#c3c2b7}.t,.v{fill:#fff}.s{fill:#1a1a19}.b{fill:#3987e5}.a{stroke:#4a4a47}.l{stroke:#fff}}
</style>"""


def chart(path, panels):
    """One bar for each product; a panel is (title, {name: value}, unit, optional line (value, label))."""
    w, left, room, step = 720, 100, 120, 26
    y, out = 8, []
    for title, values, unit, line in panels:
        y += 22
        out.append(f'<text class="t" x="16" y="{y}">{html.escape(title)}</text>')
        y += 12
        top = max([*values.values(), line[0] if line else 0]) or 1
        scale = (w - left - room) / top
        y0 = y
        for name, v in values.items():
            n = max(v * scale, 1)
            r = min(4, n)
            out.append(f'<text x="{left - 8}" y="{y + 16}" text-anchor="end">{name}</text>')
            out.append(f'<path class="b" d="M{left} {y + 3}h{n - r:.1f}q{r} 0 {r} {r}v{18 - 2 * r}q0 {r} -{r} {r}h-{n - r:.1f}z"/>')
            at = n
            if line and abs(line[0] * scale - n) < 70 and line[0] * scale >= n:
                at = line[0] * scale
            out.append(f'<text class="v" x="{left + at + 7:.1f}" y="{y + 16}">{number(v)}{unit}</text>')
            y += step
        out.append(f'<line class="a" x1="{left}" x2="{left}" y1="{y0}" y2="{y}"/>')
        if line:
            x = left + line[0] * scale
            out.append(f'<line class="l" x1="{x:.1f}" x2="{x:.1f}" y1="{y0}" y2="{y}"/>')
            out.append(f'<text x="{x:.1f}" y="{y + 14}" text-anchor="middle">{line[1]}</text>')
            y += 18
        y += 8
    label = html.escape("; ".join(p[0] for p in panels))
    path.write_text(
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {y + 4}" width="{w}" height="{y + 4}" role="img" aria-label="{label}">{STYLE}'
        f'<rect class="s" width="100%" height="100%" rx="6"/>' + "\n".join(out) + "</svg>\n"
    )


def write():
    data = json.loads((OUT / "results.json").read_text())
    fill(OUT / "tests.md", "tests", tests())
    for db, ts in ORDER.items():
        if db not in data:
            continue
        for name in TABLES:
            if not any(run in data[db] for _, _, run, *_ in TABLES[name]):
                continue
            fill(OUT / f"{db}.md", name, table(data, db, name))

        def of(run, metric):
            return {NAMES[t]: data[db][run][t][metric] for t in ts if metric in data[db].get(run, {}).get(t, {})}

        chart(OUT / f"{db}-memory.svg", [
            ("Mixed sizes, cache limit 64 MB: memory of the process", of(f"M10 {small}", "mem_round_10_mb"), " MB", (64, "limit")),
            ("Mixed sizes, cache limit 1 GB", of(f"M10 {big}", "mem_round_10_mb"), " MB", (1024, "limit")),
        ])
        if hit not in data[db]:
            continue
        chart(OUT / f"{db}-speed.svg", [
            ("Small results: requests per second", of(hit, "requests_per_s"), "", None),
            ("Large results: requests per second", of(large, "requests_per_s"), "", None),
            ("Not cached: requests per second", of(miss, "requests_per_s"), "", None),
        ])
        chart(OUT / f"{db}-stress.svg", [
            ("Used only once: popular results lost", of("M3", "popular_fetched_again_pct"), "%", None),
            ("Restart: failed requests", of("F1", "given_up_after_pct"), "%", None),
            ("Slow database: failed requests", of("F2", "given_up_after_pct"), "%", None),
        ])
    if "mongodb" in data:
        m = data["mongodb"]
        fill(OUT / "mongodb.md", "mongodb", table_mongodb(m))
        names = {"without": "direct", "FunCache": "funcache", "BSONic": "bsonic"}
        chart(OUT / "mongodb-speed.svg", [
            (f"32 clients: {what}", {n: m["32 clients"][t][metric] for n, t in names.items()}, unit, None)
            for what, metric, unit in (("requests per second", "requests_per_s", ""), ("median", "p50_us", " µs"), ("slowest 1%", "p99_us", " µs"))
        ])


if __name__ == "__main__":
    if sys.argv[1:2] == ["collect"]:
        if sys.argv[2] == "mongodb":
            path = OUT / "results.json"
            path.write_text(json.dumps({**json.loads(path.read_text()), "mongodb": collect_mongodb(sys.argv[3])}, indent=1) + "\n")
        else:
            collect(sys.argv[2], sys.argv[3:])
    elif sys.argv[1:] == ["write"]:
        write()
    else:
        sys.exit(__doc__)
