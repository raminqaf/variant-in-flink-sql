"""Checks that every setup returns the same rows and prints best-of-N timings per query.

Usage: summarize.py <results-dir>
Each file in the directory is one setup's run.sh output (TIME and ROW lines).
The total covers the JSONBench queries Q1 to Q5. Extra reads such as R1 follow it, with - for setups that skip them.
"""

import collections
import os
import re
import sys

ORDER = [
    "2.3-string", "2.3-variant-detour", "2.4-string", "2.4-variant-cast", "2.4-variant-detour",
    "framed-string", "framed-variant-cast", "framed-stored-variant",
    "kafka-string", "kafka-variant-cast", "kafka-format-variant", "kafka-stored-variant",
]


def load(path):
    times = collections.defaultdict(list)
    rows = collections.defaultdict(list)
    for line in open(path, encoding="utf-8"):
        m = re.match(r"TIME ([QR]\d) try=(\d+) ms=(\d+)", line)
        if m:
            times[m.group(1)].append(int(m.group(3)))
            continue
        m = re.match(r"ROW ([QR]\d) (.*)", line.rstrip("\n"))
        if m:
            rows[m.group(1)].append(m.group(2))
    return times, rows


def main(results_dir):
    setups = {}
    for name in ORDER:
        path = os.path.join(results_dir, name + ".txt")
        if os.path.exists(path):
            setups[name] = load(path)
    queries = sorted({q for times, _ in setups.values() for q in times})

    # ORDER BY leaves rows with equal keys in any order, so the same rows in another order still match.
    reference = setups[next(iter(setups))][1]
    for name, (_, rows) in setups.items():
        for q in queries:
            if sorted(rows[q]) != sorted(reference[q]):
                print(f"MISMATCH {name} {q}: {rows[q][:3]} vs {reference[q][:3]}")
            elif rows[q] != reference[q]:
                print(f"same rows, ties in another order: {name} {q}")
    print("answers identical across setups:", all(sorted(setups[n][1][q]) == sorted(reference[q]) for n in setups for q in queries))

    def best(n, q):
        return f"{min(setups[n][0][q]) / 1000:.2f} s" if setups[n][0].get(q) else "-"

    jsonbench = [q for q in queries if q.startswith("Q")]
    header = ["Query"] + list(setups)
    table = [header]
    for q in jsonbench:
        table.append([q] + [best(n, q) for n in setups])
    table.append(["Total"] + [f"{sum(min(setups[n][0][q]) for q in jsonbench) / 1000:.2f} s" for n in setups])
    for q in queries:
        if q not in jsonbench:
            table.append([q] + [best(n, q) for n in setups])
    widths = [max(len(r[i]) for r in table) for i in range(len(header))]
    for i, r in enumerate(table):
        print("| " + " | ".join(c.ljust(w) for c, w in zip(r, widths)) + " |")
        if i == 0:
            print("|" + "|".join("-" * (w + 2) for w in widths) + "|")
    print()
    for n in setups:
        print(n, {q: setups[n][0][q] for q in queries})


if __name__ == "__main__":
    main(sys.argv[1])
