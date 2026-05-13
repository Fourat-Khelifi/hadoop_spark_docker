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

for key, count in sorted(counts.items(), key=lambda x: int(x[0]) if x[0].isdigit() else x[0]):
    passenger_label = "passenger" if key == "1" else "passengers"
    print(f"{key} {passenger_label}\t{count}")
