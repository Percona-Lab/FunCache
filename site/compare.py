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
# title: [(what, run, metric, unit)]
TABLES = {
    "speed": [
        ("1 KB from the cache: requests per second", hit, "requests_per_s", ""),
        ("… median", hit, "p50_ms", "ms"),
        ("… slowest 1%", hit, "p99_ms", "ms"),
        ("… CPU time of the proxy for each", hit, "cache_cpu_us_per_request", "µs"),
        ("1 MB from the cache: requests per second", large, "requests_per_s", ""),
        ("… CPU time of the proxy for each", large, "cache_cpu_us_per_request", "µs"),
        ("1 KB, not cached: requests per second", miss, "requests_per_s", ""),
        ("… CPU time of the proxy for each", miss, "cache_cpu_us_per_request", "µs"),
    ],
    "stress": [
        ("**A popular result expires** every second: queries at the database (10 needed)", "H1", "executions", ""),
        ("… slowest 1% of the clients", "H1", "p99_ms", "ms"),
        ("**2,000 results expire together**: most queries at once at the database", "H3", "peak_at_db", ""),
        ("… slowest 1%", "H3", "p99_ms", "ms"),
        ("**A query takes longer than its result may live**: queries at the database (about 13 needed)", "H9", "executions", ""),
        ("**100 clients wait for a result that cannot be cached**: the last one waits, in times of the query", "H6", "slowest_in_query_times", "×"),
        ("**One result as large as the whole cache**: popular results lost", "M1", "popular_fetched_again_pct", "%"),
        ("**Many results used only once**: popular results lost", "M3", "popular_fetched_again_pct", "%"),
        ("**Restart with an empty cache**, slow database: time until all is well again", "F1", "recovery_ms", "ms"),
        ("… requests given up after three tries", "F1", "given_up_after_pct", "%"),
        ("**Database slow for 5 s**: requests given up after it", "F2", "given_up_after_pct", "%"),
    ],
    "memory": [
        ("**Small results** (200 B), cache of 64 MB: the process takes", f"M9 {small}", "mem_end_mb", "MB"),
        ("… and holds", f"M9 {small}", "still_cached", "results"),
        ("… cache of 1 GB: the process takes", f"M9 {big}", "mem_end_mb", "MB"),
        ("… and holds", f"M9 {big}", "still_cached", "results"),
        ("**Results of very different size replace each other**, 64 MB", f"M10 {small}", "mem_round_10_mb", "MB"),
        ("… 1 GB", f"M10 {big}", "mem_round_10_mb", "MB"),
        ("**Most results expire**, 64 MB: full", f"M11 {small}", "mem_full_mb", "MB"),
        ("… 20 s later", f"M11 {small}", "mem_afterwards_mb", "MB"),
        ("… 1 GB: full", f"M11 {big}", "mem_full_mb", "MB"),
        ("… 20 s later", f"M11 {big}", "mem_afterwards_mb", "MB"),
        ("**5,000 connections**, each used once: for each", f"M13 {small}", "kb_per_used_connection", "KB"),
        ("**50 slow clients read 20 MB each**, not cached: added", f"M7 {small} cached=0 same=0", "mem_growth_mb", "MB"),
        ("… cached, each its own", f"M7 {small} cached=1 same=0", "mem_growth_mb", "MB"),
        ("**50,000 different statements** on a full cache: added", f"M14 {small}", "mem_growth_mb", "MB"),
        ("**Light load** on a small server, 3 MB of popular results", f"M15 {small}", "mem_at_the_end_mb", "MB"),
    ],
}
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
            out.append(f"| {run}: {what} | " + " | ".join(number(m[run][t][metric]) + unit for t in ts) + " |")
    out.append("| Memory of the proxy with all 50,000 results | | " + " | ".join(number(m["32 clients"][t]["mem_end_mb"]) + " MB" for t in ("funcache", "bsonic")) + " |")
    return "\n".join(out)


def fill(page, name, new):
    text = page.read_text()
    page.write_text(re.sub(rf"(<!-- table {name} -->\n).*?(<!-- end -->)", lambda m: m[1] + new + "\n" + m[2], text, flags=re.S))


def table(data, db, name):
    ts = ORDER[db]
    out = ["| | " + " | ".join(NAMES[t] for t in ts) + " |", "|---|" + "--:|" * len(ts)]
    for what, run, metric, unit in TABLES[name]:
        cells = []
        for t in ts:
            m = data[db].get(run, {}).get(t, {})
            c = number(m.get(metric))
            if metric == "recovery_ms" and m.get("recovered") == 0:
                c = f"not within {m[metric] / 1000:.0f} s"
            elif c != "–" and unit:
                c += ("" if unit in "%×" else " ") + unit
            cells.append(c)
        out.append(f"| {what} | " + " | ".join(cells) + " |")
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
    for db, ts in ORDER.items():
        if db not in data:
            continue
        for name in TABLES:
            if not any(run in data[db] for _, run, _, _ in TABLES[name]):
                continue
            fill(OUT / f"{db}.md", name, table(data, db, name))

        def of(run, metric):
            return {NAMES[t]: data[db][run][t][metric] for t in ts if metric in data[db].get(run, {}).get(t, {})}

        chart(OUT / f"{db}-memory.svg", [
            ("Cache limit 64 MB, sizes change all the time: memory of the process", of(f"M10 {small}", "mem_round_10_mb"), " MB", (64, "limit")),
            ("Cache limit 1 GB, the same", of(f"M10 {big}", "mem_round_10_mb"), " MB", (1024, "limit")),
        ])
        if hit not in data[db]:
            continue
        chart(OUT / f"{db}-speed.svg", [
            ("Results of 1 KB from the cache: requests per second", of(hit, "requests_per_s"), "", None),
            ("Results of 1 MB from the cache: requests per second", of(large, "requests_per_s"), "", None),
            ("Not cached: requests per second", of(miss, "requests_per_s"), "", None),
        ])
        chart(OUT / f"{db}-stress.svg", [
            ("Many results used only once: popular results lost", of("M3", "popular_fetched_again_pct"), "%", None),
            ("After a restart with an empty cache: requests given up", of("F1", "given_up_after_pct"), "%", None),
            ("After the database was slow for 5 s: requests given up", of("F2", "given_up_after_pct"), "%", None),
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
