#!/usr/bin/env python3
import sys

from pyspark.sql import SparkSession


def parse_line(line):
    parts = line.strip().split(",")
    if len(parts) < 4:
        return None

    passenger_count = parts[3].strip()
    if not passenger_count or passenger_count.lower() == "passenger_count":
        return None

    return passenger_count, 1


def sort_key(item):
    key = item[0]
    if key.isdigit():
        return 0, int(key)
    return 1, key


def main():
    if len(sys.argv) < 3:
        print("Usage: spark-submit passenger_count.py <input_path> <output_path>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]
    spark = SparkSession.builder.appName("PassengerCount").getOrCreate()

    try:
        results = (
            spark.sparkContext.textFile(input_path)
            .map(parse_line)
            .filter(lambda item: item is not None)
            .reduceByKey(lambda left, right: left + right)
            .collect()
        )

        output_lines = []
        for passenger_count, count in sorted(results, key=sort_key):
            passenger_label = "passenger" if passenger_count == "1" else "passengers"
            output_lines.append(f"{passenger_count} {passenger_label}\t{count}")

        spark.sparkContext.parallelize(output_lines, 1).saveAsTextFile(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()