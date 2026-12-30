#!/usr/bin/env python3
"""left.py CONTROL... -- RUN: the differences in RUN that no control run has shown for the same statement. Directories of run.sh."""
import glob, sys

def read(d):
    for f in sorted(glob.glob(d + "/diff*.tsv")):
        for l in open(f, errors="replace"):
            yield l.rstrip("\n").split("\t")

i = sys.argv.index("--")
known = {(x[0], x[1]) for d in sys.argv[1:i] for x in read(d)}
seen, n = {}, 0
for x in read(sys.argv[i + 1]):
    if x[2] == "late": continue  # right after a moment
    n += 1
    if (x[0], x[1]) not in known: seen.setdefault((x[0], x[1]), []).append(x)
for k, v in seen.items(): print(*v[0], sep="\t") if len(v) == 1 else print(*v[0][:2], f"{v[0][2]} ({len(v)} times)", *v[0][3:], sep="\t")
print(f"{n} differences, {n - sum(map(len, seen.values()))} at statements that differ between two servers too, {len(seen)} other statements", file=sys.stderr)
