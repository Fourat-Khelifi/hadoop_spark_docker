#!/usr/bin/env python3
import sys

PAYMENT_TYPES = {
    "1": "Credit card",
    "2": "Cash",
    "3": "No charge",
    "4": "Dispute",
    "5": "Unknown",
    "6": "Voided trip",
}

for line in sys.stdin:
    parts = line.strip().split(",")
    try:
        pt = parts[11]
        if pt == "" or pt.lower() == "payment_type":
            continue
        pt = pt.strip()
        label = PAYMENT_TYPES.get(pt, f"Other ({pt})")
        print(f"{label}\t1")
    except:
        continue
