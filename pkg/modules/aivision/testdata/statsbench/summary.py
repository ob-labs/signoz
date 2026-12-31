"""Summarize TestCompareStatistics output from stdin."""
import collections
import math
import sys

groups = collections.defaultdict(list)
for line in sys.stdin:
    if line.startswith("SAMPLE "):
        _, n, phase, r, old, total, stage, queries, writes = line.split()
        if int(r) >= 0:
            groups[int(n), int(phase), old].append((float(total), float(stage), int(queries), int(writes)))

def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]

assert len(groups) == 16
for (n, phase, old), rows in sorted(groups.items()):
    total, stage, queries, writes = zip(*rows)
    assert len(rows) == 5 and len(set(queries)) == len(set(writes)) == 1
    print("|", n, "|", ["first", "update"][phase], "|", {"true":"original", "false":"batch"}[old],
          "|", queries[0], "|", writes[0], "|",
          " | ".join(f"{percentile(values, p):.1f}" for values in (total, stage) for p in (.5, .95)),
          "|", round(n * len(rows) * 1000 / sum(total), 1), "|")
