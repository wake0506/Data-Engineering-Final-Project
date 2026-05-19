# Batch Analytics & Performance Report

This document interprets the batch analytical tasks executed in `src/analytics.py` and exported to the `outputs/analytics/` directory.

## 1. Top Anomaly Windows (Task 1)
By aggregating the Gold Consumption Zone, we successfully identified the specific 5-minute intervals that experienced the highest volume of hardware anomalies. This query is extremely fast because the anomalies are already pre-calculated by the Spark Streaming engine; the batch job merely aggregates the pre-computed counts.

## 2. Global Statistics & Temperature Evolution (Tasks 2 & 3)
The batch script scanned the Silver zone to produce global minimum, maximum, and mean values per sensor type. We also extracted the historical evolution of the Temperature sensor. Because the Silver zone is partitioned by `sensor_type`, Task 3 completed in milliseconds by entirely ignoring humidity and pressure datasets.

## 3. Partition Pruning Proof (Task 4)
This is the most critical optimization of the Data Lake.
* **Scenario A (Partitioned Search):** When querying `WHERE sensor_type = 'temperature'`, the Spark execution plan (`explain()`) shows `PartitionFilters: [isnotnull(sensor_type#...)]`. Spark directly navigates to `/sensor_type=temperature/` and only reads those Parquet files.
* **Scenario B (Unpartitioned Search):** When querying `WHERE unit = 'C'`, Spark is forced to perform a full directory scan across all sensor folders because `unit` is not part of the physical directory tree. 

**Conclusion:** Partitioning the Silver zone by the most frequently queried dimension (`sensor_type`) reduces disk I/O exponentially from $O(N)$ to $O(M)$ where $M$ is the subset of relevant files. Furthermore, Parquet's internal row-group statistics enable Predicate Pushdown to skip irrelevant blocks within the targeted files.