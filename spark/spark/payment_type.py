#!/usr/bin/env python3
import sys

from pyspark.sql import SparkSession


PAYMENT_TYPES = {
    "1": "Credit card",
    "2": "Cash",
    "3": "No charge",
    "4": "Dispute",
    "5": "Unknown",
    "6": "Voided trip",
}


def parse_line(line):
    parts = line.strip().split(",")
    if len(parts) < 12:
        return None

    payment_type = parts[11].strip()
    if not payment_type or payment_type.lower() == "payment_type":
        return None

    label = PAYMENT_TYPES.get(payment_type, f"Other ({payment_type})")
    return label, 1


def main():
    if len(sys.argv) < 3:
        print("Usage: spark-submit payment_type.py <input_path> <output_path>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]
    spark = SparkSession.builder.appName("PaymentTypeCount").getOrCreate()

    try:
        results = (
            spark.sparkContext.textFile(input_path)
            .map(parse_line)
            .filter(lambda item: item is not None)
            .reduceByKey(lambda left, right: left + right)
            .sortBy(lambda item: (-item[1], item[0]))
            .collect()
        )

        output_lines = [f"{label}\t{count}" for label, count in results]
        spark.sparkContext.parallelize(output_lines, 1).saveAsTextFile(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()