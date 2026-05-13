#!/usr/bin/env python3
import sys

counts = {}

for line in sys.stdin:
    try:
        key, value = line.strip().split("\t")
        value = int(value)
        counts[key] = counts.get(key, 0) + value
    except:
        continue

for key, count in sorted(counts.items(), key=lambda x: x[1], reverse=True):
    print(f"{key}\t{count}")
