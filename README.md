# 🚕 Big Data Platform — Hadoop MapReduce & Apache Spark

> NYC Yellow Taxi Trip Data analysis using Hadoop 3.3.6 and Apache Spark 3.5.3 on a fully containerized Docker cluster.

**Author:** Fourat Khelifi | **Date:** May 2026 | **Version:** 1.0

---

## 📋 Table of Contents

- [Overview](#overview)
- [Dataset](#dataset)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [MapReduce Jobs](#mapreduce-jobs)
- [Spark Jobs](#spark-jobs)
- [Results](#results)
- [Performance Comparison](#performance-comparison)
- [Future Improvements](#future-improvements)

---

## Overview

This project implements a Big Data processing platform using **Hadoop** and **Apache Spark** in a containerized Docker environment. It demonstrates two complementary approaches to large-scale data analysis:

- **Hadoop MapReduce** — classic distributed batch processing via Python streaming
- **Apache Spark (PySpark)** — high-performance in-memory distributed processing

Three analyses are implemented with both frameworks and their results and performance are compared.

---

## Dataset

| Property | Details |
|----------|---------|
| **Name** | NYC Yellow Taxi Trip Data — Part 1 |
| **Source** | [Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data) |
| **Size** | ~2 GB |
| **Format** | CSV |

Key columns used:

| Column | Index | Type | Description |
|--------|-------|------|-------------|
| `tpep_pickup_datetime` | [1] | TIMESTAMP | Pickup date and time |
| `passenger_count` | [3] | INTEGER | Number of passengers |
| `payment_type` | [11] | INTEGER | Payment method (card, cash…) |

---

## Architecture

The cluster is orchestrated with **Docker Compose** and simulates a distributed Hadoop/Spark environment with the following containers:

| Container | Role | Port | Responsibility |
|-----------|------|------|---------------|
| `namenode` | HDFS Master | 9870 / 9000 | HDFS metadata management |
| `datanode` / `datanode2` | HDFS Workers | — | Physical block storage (replication: 1) |
| `resourcemanager` | YARN Master | 8088 | CPU/memory allocation for MR jobs |
| `nodemanager` | YARN Worker | — | Map & Reduce task execution (2 GB RAM) |
| `historyserver` | MR History | 19888 | MapReduce job history & logs |
| `spark-master` | Spark Master | 8080 / 7077 | Spark job scheduling & Web UI |
| `spark-worker-1/2` | Spark Workers | — | Distributed Spark task execution |

---

## Technologies

| Technology | Version | Role |
|------------|---------|------|
| Hadoop | 3.3.6 | HDFS, MapReduce, YARN |
| Apache Spark | 3.5.3 | In-memory distributed processing |
| Java / OpenJDK | 11 | JVM runtime for Hadoop & Spark |
| Python | 3.x | Mapper/Reducer scripts & PySpark jobs |
| Docker | Latest | Containerization |
| Docker Compose | 3.8 | Multi-container orchestration |
| Ubuntu | 22.04 | Base image for all containers |

---

## Project Structure

```
BIG_DATA/
├── config/
│   ├── core-site.xml
│   ├── hdfs-site.xml
│   ├── yarn-site.xml
│   └── mapred-site.xml
├── mapreduce/
│   ├── busiest_pickup_mapper.py
│   ├── busiest_pickup_reducer.py
│   ├── passenger_count_mapper.py
│   ├── passenger_count_reducer.py
│   ├── payment_type_mapper.py
│   └── payment_type_reducer.py
├── spark/
│   ├── busiest_pickup_hour.py
│   ├── passenger_count.py
│   └── payment_type.py
├── Dockerfile
├── entrypoint.sh
├── docker-compose.yml
└── README.md
```

---

## Getting Started

### Prerequisites

- Docker & Docker Compose installed
- ~2 GB CSV dataset downloaded from [Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data)

### 1. Start the cluster

```bash
docker compose up -d
```

All 10 containers should start (namenode, datanodes, resourcemanager, nodemanager, historyserver, spark-master, spark-workers).

### 2. Upload dataset to HDFS

```bash
# Copy dataset into the namenode container
docker cp /path/to/tripdata.csv namenode:/tmp/tripdata.csv

# Create HDFS input directory and upload
docker exec namenode hdfs dfs -mkdir -p /user/root/input
docker exec namenode hdfs dfs -put /tmp/tripdata.csv /user/root/input
```

### 3. Verify the cluster

| Interface | URL |
|-----------|-----|
| HDFS NameNode UI | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master UI | http://localhost:8080 |
| MapReduce History | http://localhost:19888 |

---

## MapReduce Jobs

MapReduce uses Python streaming via `stdin/stdout`:

```
CSV (HDFS) ──▶ Mapper ──▶ Shuffle & Sort ──▶ Reducer ──▶ Results (HDFS)
```

### Copy scripts to namenode

```bash
docker cp mapreduce/ namenode:/tmp/mapreduce/
```

### Job 1 — Busiest Pickup Hour

Identifies the **Top 5 hours** of the day with the most taxi trips.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/busiest_pickup_mr \
    -mapper 'python3 /tmp/mapreduce/busiest_pickup_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/busiest_pickup_reducer.py'"
```

### Job 2 — Passenger Count

Counts trips by number of passengers.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/passenger_count_mr \
    -mapper 'python3 /tmp/mapreduce/passenger_count_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/passenger_count_reducer.py'"
```

### Job 3 — Payment Type

Analyzes the distribution of payment methods.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/payment_type_mr \
    -mapper 'python3 /tmp/mapreduce/payment_type_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/payment_type_reducer.py'"
```

### Read MapReduce results

```bash
docker exec namenode hdfs dfs -cat /user/root/output/busiest_pickup_mr/part-*
docker exec namenode hdfs dfs -cat /user/root/output/passenger_count_mr/part-*
docker exec namenode hdfs dfs -cat /user/root/output/payment_type_mr/part-*
```

---

## Spark Jobs

Spark runs in **Standalone mode** (spark-master + 2 workers) reading data directly from HDFS.

### Copy jobs to spark-master

```bash
docker cp spark/ spark-master:/opt/spark-jobs/
docker exec -it spark-master bash
```

### Job 1 — Busiest Pickup Hour

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/busiest_pickup_hour.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/busiest_pickup_hour
```

### Job 2 — Passenger Count

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/passenger_count.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/passenger_count
```

### Job 3 — Payment Type

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/payment_type.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/payment_type
```

### Read Spark results

```bash
docker exec namenode hdfs dfs -cat /user/root/output/busiest_pickup_hour/part-*
docker exec namenode hdfs dfs -cat /user/root/output/passenger_count/part-*
docker exec namenode hdfs dfs -cat /user/root/output/payment_type/part-*
```

---

## Results

### Busiest Pickup Hour (Top 5)

| Hour | Trip Count |
|------|-----------|
| Hour 19 | 805,230 |
| Hour 18 | 799,587 |
| Hour 20 | 733,952 |
| Hour 21 | 711,579 |
| Hour 22 | 686,959 |

### Passenger Count

| Passengers | Trip Count |
|------------|-----------|
| 1 passenger | 8,993,870 |
| 2 passengers | 1,814,594 |
| 3 passengers | 528,486 |
| 4 passengers | 253,228 |
| 5 passengers | 697,645 |
| 6 passengers | 454,568 |

### Payment Type

| Payment Method | Count |
|---------------|-------|
| Credit card | 7,881,388 |
| Cash | 4,816,992 |
| No charge | 38,632 |
| Dispute | 11,972 |
| Unknown | 2 |

> ✅ Both MapReduce and Spark implementations produce identical results across all three analyses.

---

## Performance Comparison

Measured on ~2 GB dataset with the Docker configuration described above.

| Job | MapReduce | Spark | Speedup |
|-----|-----------|-------|---------|
| Busiest Pickup Hour | ~48s | ~13s | **~3.7x** |
| Passenger Count | ~45s | ~12s | **~3.75x** |
| Payment Type | ~52s | ~14s | **~3.7x** |

### Why Spark is faster

- **No intermediate disk writes** — Spark keeps data in memory between stages (RDD caching), while MapReduce writes intermediate results to disk between Map and Reduce.
- **Fewer I/O operations** — drastically reduces disk overhead on large datasets.

### Current dev limitations

- HDFS replication factor is set to `1` — increase to `3` in production for resilience.
- NodeManager limited to `2 GB RAM` — increase `yarn.nodemanager.resource.memory-mb` in production.
- Spark workers share the JVM on the same host — no true physical parallelism in this dev setup.

---

## Future Improvements

| Area | Description |
|------|-------------|
| High Availability | Add an active Secondary NameNode to eliminate SPOF |
| Monitoring | Integrate Prometheus + Grafana for real-time metrics |
| Orchestration | Use Apache Airflow to schedule and chain jobs |
| SQL Analytics | Add Apache Hive or Spark SQL for ad hoc HDFS queries |
| Machine Learning | Use Spark MLlib for taxi demand prediction |
| Streaming | Spark Streaming + Kafka for real-time trip analysis |
| Security | Kerberos + TLS for authentication and encryption |

---

## References

- [Hadoop 3.3.6 Documentation](https://hadoop.apache.org/docs/r3.3.6/)
- [Apache Spark 3.5.3 Documentation](https://spark.apache.org/docs/3.5.3/)
- [NYC TLC Open Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Docker Documentation](https://docs.docker.com/)
- [Dataset on Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data)
