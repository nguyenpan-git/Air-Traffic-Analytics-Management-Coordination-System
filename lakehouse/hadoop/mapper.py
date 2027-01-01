"""Hadoop Streaming mapper: flight CSV line -> origin airport, 1 flight, arrival delay in minutes."""
import sys

for line in sys.stdin:
    f = line.rstrip("\n").split(",")
    if f[8]:  # cancelled flights have no delay
        print(f"{f[5]}\t1\t{f[8]}")
