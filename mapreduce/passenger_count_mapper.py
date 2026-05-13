#!/usr/bin/env python3
import sys

for line in sys.stdin:
    parts = line.strip().split(",")
    try:
        pc = parts[3]
        if pc == "" or pc.lower() == "passenger_count":
            continue
        pc = pc.strip()
        print(f"{pc}\t1")
    except:
        continue
