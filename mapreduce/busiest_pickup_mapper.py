#!/usr/bin/env python3
import sys
from datetime import datetime

for line in sys.stdin:
    parts = line.strip().split(",")

    try:
        pickup_time = parts[1]
        dt = datetime.strptime(pickup_time, "%Y-%m-%d %H:%M:%S")
        hour = dt.hour

        print(f"{hour}\t1")
    except:
        continue
