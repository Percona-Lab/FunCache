#!/usr/bin/env python3
"""Read a file of `funcache capture`: why were queries not answered from the cache, what did clients wait for, what was
done in vain, and what would have happened with other settings?

  capture.py FILE [--json] [--top N]

The last part replays the recorded requests against a simple model of the cache. The model of the present behaviour is shown
next to what really happened: if the two differ a lot, do not trust the others either."""
import argparse, bisect, collections, gzip, heapq, json, sys

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("file"); ap.add_argument("--json", action="store_true"); ap.add_argument("--top", type=int, default=10)
A = ap.parse_args()

before, after, P, N, T = {}, {}, {}, {}, {}
Q, S, E, R, C, L = [], [], [], [], [], []
sample, seconds, lost, end_us = 1, 0, 0, 0
with gzip.open(A.file, "rt") as f:
    for line in f:
        r = json.loads(line); k = r[0]
        if k == "before": before[r[1]] = r[2]
        elif k == "after": after[r[1]] = r[2]
        elif k == "start": seconds = r[2]
        elif k == "P": P[r[1]] = {"id": r[2], "text": r[3] or "(" + r[2] + ")"}
        elif k == "N": N[r[1]] = r[2]
        elif k == "T": T[r[1]] = r[2]
        elif k == "one_key_in": sample = r[2]
        elif k == "end": end_us, lost = r[1], r[2]
        else: {"q": Q, "s": S, "e": E, "r": R, "c": C, "w": C, "l": L}[k].append(r)
about = after.get("about") or before.get("about") or {}
cfg = about.get("settings", {})
# Keys are followed if they can be divided by this. It can have increased meanwhile: leave out those that were not followed to the end.
if sample > 1: Q, S, E, R = ([r for r in x if r[2] % sample == 0] for x in (Q, S, E, R))
start = 0
span = max(1e-6, (end_us - start) / 1e6)

ANSWERS = ("local", "shared", "waited")
pct = lambda a, b: f"{100 * a / b:.1f}%" if b else "-"
def ms(us): return f"{us / 1e6:.1f} s" if us >= 1e7 else f"{us / 1000:.1f} ms"
def quant(v, q): v = sorted(v); return v[min(len(v) - 1, int(len(v) * q))] if v else 0
out = {"seconds": round(span, 1), "one_key_in": sample, "lost_events": lost}
text = []
def say(*a): text.append(" ".join(map(str, a)))
def head(s): text.append(""); text.append(s); text.append("-" * len(s))


# ---- What happened
cacheable = [q for q in Q if q[5] != "not_cached"]
hits = [q for q in cacheable if q[5] in ANSWERS]
miss = [q for q in cacheable if q[5] == "database"]
say(f"FunCache {cfg.get('version', '?')}, {cfg.get('protocol', '?')}: {span:.0f} s, {len(Q)} queries of {len({q[2] for q in Q})} different ones" +
    (f"; only one in {sample} different queries was recorded" if sample > 1 else "") + (f"; {lost} events lost" if lost else ""))
say(f"Machine: {about.get('machine', {}).get('cpus')} CPUs, {about.get('machine', {}).get('memory_bytes', 0) / 2**30:.0f} GB; local cache {cfg.get('local_bytes', 0) / 2**20:.0f} MB; changes "
    f"{'followed, min_ttl ' + str(cfg['invalidation']['min_ttl_ms']) + ' ms' if cfg.get('invalidation', {}).get('enabled') else 'not followed'}")
head("Answers")
total_wait = sum(q[7] for q in Q)
for s in ("local", "shared", "waited", "database", "not_cached"):
    v = [q[7] for q in Q if q[5] == s]
    if v: say(f"  {s:<11}{len(v):>9} {pct(len(v), len(Q)):>7}   median {ms(quant(v, .5)):>9}   99% {ms(quant(v, .99)):>9}   together {ms(sum(v)):>9} {pct(sum(v), total_wait):>7}")
out["hit_pct_of_cacheable"] = round(100 * len(hits) / max(1, len(cacheable)), 1)
say(f"  Of the queries that may be cached, {pct(len(hits), len(cacheable))} came from the cache.")

# "absent" says only that nothing was there. What happened to the key before says why.
prev_end, seen, evicted, why = {}, set(), set(), collections.Counter()
wait_by, late = collections.Counter(), collections.defaultdict(list)
events = sorted([(e[1], 0, e) for e in E] + [(q[1], 1, q) for q in Q])
for _, kind, r in events:
    if kind == 0: prev_end[r[2]] = r; continue
    k, s, w = r[2], r[5], r[6]
    if s == "database":
        if w in ("absent", "evicted"):
            e = prev_end.get(k)
            w = "removed to make room" if w == "evicted" or e and e[3] == "removed" else "expired" if e and e[3] == "expired" else "seen before, gone" if k in seen else "first time"
        why[w] += 1; wait_by[w] += r[7]; r.append(w)
    seen.add(k)
MEANING = {"first time": "not seen before in this recording", "expired": "TTL over and not refreshed", "changed": "the data has changed", "removed to make room": "a larger local cache helps",
           "own write or flush": "the session has changed the table itself, or somebody flushed", "unconfirmed": "changes could not be followed", "transaction": "in an open transaction",
           "result not storable": "too large, or with warnings", "replica lag": "the replica is too far behind", "seen before, gone": "the reason is not in the recording"}
if miss:
    head("Why queries went to the database although they may be cached")
    for w, n in wait_by.most_common(): say(f"  {w:<22}{why[w]:>9} {pct(why[w], len(miss)):>7}   clients waited {ms(n):>9}   {MEANING.get(w, '')}")
out["misses"] = {w: {"queries": why[w], "waited_ms": round(wait_by[w] / 1000)} for w in why}
direct = collections.Counter(); direct_us = collections.Counter()
for q in Q:
    if q[5] == "not_cached": direct[q[6]] += 1; direct_us[q[6]] += q[8]
if direct:
    head("Not cached at all")
    for w, n in direct_us.most_common(8): say(f"  {w:<22}{direct[w]:>9}   database {ms(n):>9}")

# ---- By pattern
per = collections.defaultdict(lambda: collections.Counter())
for q in Q:
    c = per[q[3]]; c["n"] += 1; c["wait"] += q[7]; c["db"] += q[8]; c["hit"] += q[5] in ANSWERS; c["miss"] += q[5] == "database"; c["no"] += q[5] == "not_cached"
    if len(q) > 10: c["w:" + q[10]] += q[7]
head(f"Patterns with the longest waits (top {A.top})")
def short(t, n=100): t = " ".join(t.split()); return t if len(t) <= n else t[:n - 1] + "…"
for p, c in sorted(per.items(), key=lambda x: -x[1]["wait"])[:A.top]:
    top = max((k for k in c if k.startswith("w:")), key=lambda k: c[k], default=None)
    say(f"  {P[p]['id']}  {c['n']} calls, {len({q[2] for q in Q if q[3] == p})} different, {pct(c['hit'], c['n'])} from the cache, waited {ms(c['wait'])}" + (f", mostly: {top[2:]}" if top else "") + f"\n      {short(P[p]['text'])}")

# ---- In vain
head("Done in vain")
last_hash, same, same_us, rerun = {}, 0, 0, 0
# A result is stored just before the query that made it is answered.
asked = collections.defaultdict(list)
for q in miss: asked[q[2]].append(q)
after_change = collections.Counter()
for s in S:
    k = s[2]
    if k in last_hash:
        rerun += 1
        if last_hash[k] == s[11]: same += 1; same_us += s[9]
        i = bisect.bisect_left(asked[k], s[1], key=lambda q: q[1])
        if i < len(asked[k]) and not s[5] and asked[k][i][6] == "changed": after_change[last_hash[k] == s[11]] += 1
    last_hash[k] = s[11]
ends = E
unused = [e for e in ends if e[4] == 0]
ref = [s for s in S if s[5]]; refx = [e for e in ends if e[5]]
# Refreshes need a free connection. The part of the popular results that got one:
popular_lost = sum(e[3] == "expired" and e[4] >= 2 for e in ends)
WORKS = len(ref) / (len(ref) + popular_lost) if ref or popular_lost else 1.0
say(f"  Results stored: {len(S)}, of these by refreshes {len(ref)} ({ms(sum(s[9] for s in ref))} on the database)")
if ends: say(f"  Never used before they were gone: {len(unused)} of {len(ends)} ({pct(len(unused), len(ends))}); of the refreshed ones {pct(sum(e[4] == 0 for e in refx), len(refx))}")
if rerun: say(f"  Ran again and returned the same: {pct(same, rerun)} of {rerun}, {ms(same_us)} on the database. Near 100%: results could live longer")
if after_change:
    n = sum(after_change.values()); out["same_after_change_pct"] = round(100 * after_change[True] / n, 1)
    say(f"  Ran again because a table had changed, and returned the same: {pct(after_change[True], n)} of {n}. Near 100%: the changes are in other rows")
if ref or popular_lost: say(f"  Popular results refreshed before they expired: {pct(len(ref), len(ref) + popular_lost)}"); out["refreshed_in_time_pct"] = round(100 * WORKS, 1)
if R: say("  Attempts to refresh that failed: " + ", ".join(f"{w} {n}" for w, n in collections.Counter(r[3] for r in R).most_common()))
out["stored"] = len(S); out["stored_never_used_pct"] = round(100 * len(unused) / max(1, len(ends)), 1); out["same_result_pct"] = round(100 * same / max(1, rerun), 1)

# ---- Changes
if C:
    head("Tables that change most often")
    by = collections.Counter(r[2] for r in C if r[0] == "c") or collections.Counter(r[2] for r in C)
    for t, n in by.most_common(A.top): say(f"  {N[t]:<40}{n / span:>9.2f} per second (of many within 10 ms, one is counted)")

# ---- Replay
class Key:
    __slots__ = ("req", "run", "size", "tables", "ttl", "least", "hash")
    def __init__(s): s.req, s.run, s.size, s.tables, s.ttl, s.least, s.hash = [], [], 1000, (), 0, 0, []
K = collections.defaultdict(Key)
for s in S:
    k = K[s[2]]; k.run.append(s[9]); k.size = s[10]; k.tables = T[s[4]]; k.ttl = max(k.ttl, s[6]); k.least = s[7]; k.hash.append((s[1], s[11]))
for q in cacheable:
    if q[2] in K: K[q[2]].req.append(q[1] - q[7])
changes = collections.defaultdict(list)
followed = cfg.get("invalidation", {}).get("enabled")
for r in C:
    if r[0] == "c": changes[N[r[2]]].append(r[1])
everything = changes.get("*", [])


# What a hit takes, and what a miss takes besides the database, as measured.
HIT = quant([q[7] for q in hits], .5); MORE = quant([q[7] - q[8] for q in miss], .5)


def replay(works=WORKS, ttl=1.0, least=None, room=None, on_change=False, on_expiry=True):
    """on_change: refresh a popular result as soon as its data has changed. room: bytes, None = no limit."""
    ev, st, wait, db, n_hit, n_all, wasted, stale = [], {}, 0, 0, 0, 0, 0, 0
    ttls = {}
    for k, v in K.items():
        if not v.req: continue
        ch = sorted(x for t in v.tables for x in changes.get(N[t], [])) + everything if followed else []
        ttls[k] = (v.ttl * 1000 * ttl, (v.least * 1000 if least is None else least * 1000), sorted(ch), sum(v.run) / len(v.run))
        ev += [(t, 1, k) for t in v.req]
    heapq.heapify(ev)
    order, used = collections.OrderedDict(), 0
    def put(k, t, how):
        nonlocal used
        life, mn, ch, run = ttls[k]
        i = bisect.bisect_right(ch, t)
        # It ends with the TTL, or with the first change, but not before the minimum.
        end = min(t + life, max(ch[i], t + mn)) if i < len(ch) else t + life
        st[k] = [t, end, 0, how, i < len(ch) and end < t + life, run]
        if room is not None:
            if k not in order: used += K[k].size
            order[k] = 1; order.move_to_end(k)
            while used > room and len(order) > 1: o, _ = order.popitem(last=False); used -= K[o].size; drop(o)
        lead = max(3 * run, (end - t) / 10)
        if st[k][4]:
            if mn and end == t + mn and on_expiry: heapq.heappush(ev, (max(t, end - lead), 0, k, t))
            elif on_change: heapq.heappush(ev, (end, 0, k, t))
        elif on_expiry: heapq.heappush(ev, (max(t, end - min(lead, (end - t) / 2)), 0, k, t))
    def drop(k):
        nonlocal wasted
        e = st.pop(k)
        if e[3] and e[2] == 0: wasted += e[5]
    while ev:
        x = heapq.heappop(ev); t, kind, k = x[:3]
        life, mn, ch, run = ttls[k]
        e = st.get(k)
        if kind == 0:
            # The same rule as today: used twice since it was stored.
            if e and e[0] == x[3] and e[2] >= 2 and (hash((k, x[3])) & 1023) < works * 1024:
                drop(k); db += run
                if room is not None: used -= K[k].size; order.pop(k, None)
                put(k, t + run, True)
            continue
        n_all += 1
        if e and t < e[1]:
            n_hit += 1; e[2] += 1; wait += HIT + max(0, e[0] - t)
            if room is not None: order.move_to_end(k)
            i = bisect.bisect_right(ch, e[0]); stale += i < len(ch) and ch[i] < t
        else:
            if e:
                drop(k)
                if room is not None: used -= K[k].size; order.pop(k, None)
            wait += run + MORE; db += run; put(k, t + run, False)
    return {"hit_pct": round(100 * n_hit / max(1, n_all), 1), "waited_ms": round(wait / 1000), "database_ms": round(db / 1000), "refreshes_unused_ms": round(wasted / 1000), "older_than_a_change_pct": round(100 * stale / max(1, n_all), 1)}


if K and cacheable:
    room = cfg.get("local_bytes", 0) / sample or None
    real_db = sum(q[8] for q in miss) + sum(s[9] for s in ref)
    rows = [("what really happened", {"hit_pct": out["hit_pct_of_cacheable"], "waited_ms": round(sum(q[7] for q in cacheable) / 1000), "database_ms": round(real_db / 1000)}),
            ("model of the present behaviour", replay(room=room)), ("every popular result refreshed in time", replay(works=1, room=room)), ("no refreshes at all", replay(room=room, on_expiry=False)), ("no limit of memory", replay()), ("twice the TTL", replay(ttl=2, room=room)), ("ten times the TTL", replay(ttl=10, room=room))]
    if followed:
        rows += [("refresh popular results when data changes", replay(room=room, on_change=True))] + [(f"minimum TTL of {x / 1000:g} s", replay(room=room, least=x)) for x in (1000, 5000)]
    head("Replayed with other settings, for queries that may be cached")
    say(f"  {'':<42}{'from cache':>11}{'clients waited':>16}{'database time':>15}{'in vain':>10}{'older than a change':>21}")
    for n, r in rows:
        g = lambda k, u: f"{r[k]}{u}" if k in r else ""
        say(f"  {n:<42}{g('hit_pct', '%'):>11}{g('waited_ms', ' ms'):>16}{g('database_ms', ' ms'):>15}{g('refreshes_unused_ms', ' ms'):>10}{g('older_than_a_change_pct', '%'):>21}")
    out["replay"] = dict(rows)
    if not followed: say("  Changes are not followed, so it is not known which answers were outdated.")
print(json.dumps(out, indent=1) if A.json else "\n".join(text))
