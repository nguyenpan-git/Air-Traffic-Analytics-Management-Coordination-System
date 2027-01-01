"""Hadoop Streaming reducer, also used as combiner: adds up flights and delay per airport. Input is sorted by key."""
import sys
from itertools import groupby

for key, rows in groupby((line.rstrip("\n").split("\t") for line in sys.stdin), key=lambda r: r[0]):
    n = total = 0
    for _, a, b in rows:
        n, total = n + int(a), total + int(b)
    print(f"{key}\t{n}\t{total}")
