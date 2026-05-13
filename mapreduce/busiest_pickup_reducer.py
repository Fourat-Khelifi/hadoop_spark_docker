#!/usr/bin/env python3
import sys

counts = {}

# 1. read reducer input
for line in sys.stdin:
    try:
        hour, value = line.strip().split("\t")
        value = int(value)

        if hour in counts:
            counts[hour] += value
        else:
            counts[hour] = value
    except:
        continue

sorted_hours = sorted(counts.items(), key=lambda x: x[1], reverse=True)

for hour, count in sorted_hours[:5]:
    print(f"Hour {int(hour):02d}\t{count}")
