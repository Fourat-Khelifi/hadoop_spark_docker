#!/usr/bin/env python3
import sys
from datetime import datetime

from pyspark.sql import SparkSession


def parse_line(line):
    parts = line.strip().split(",")
    if len(parts) < 2:
        return None

    pickup_time = parts[1].strip()
    if not pickup_time or pickup_time.lower() == "tpep_pickup_datetime":
        return None

    try:
        hour = datetime.strptime(pickup_time, "%Y-%m-%d %H:%M:%S").hour
    except ValueError:
        return None

    return str(hour), 1


def main():
    if len(sys.argv) < 3:
        print("Usage: spark-submit busiest_pickup_hour.py <input_path> <output_path>", file=sys.stderr)
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]
    spark = SparkSession.builder.appName("BusiestPickupHour").getOrCreate()

    try:
        results = (
            spark.sparkContext.textFile(input_path)
            .map(parse_line)
            .filter(lambda item: item is not None)
            .reduceByKey(lambda left, right: left + right)
            .sortBy(lambda item: (-item[1], int(item[0])))
            .take(5)
        )

        output_lines = [f"Hour {int(hour):02d}\t{count}" for hour, count in results]
        spark.sparkContext.parallelize(output_lines, 1).saveAsTextFile(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()