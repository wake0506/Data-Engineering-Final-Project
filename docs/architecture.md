# Architectural Design & Medallion Data Lake

## 1. System Topology Overview
The system implements an Event-Driven Architecture (EDA) decoupled via Apache Kafka, paired with a Medallion Data Lake pattern driven by Spark Structured Streaming. This completely isolates the high-throughput ingestion workloads from the analytical read workloads.

## 2. Medallion Data Lake Justification

### 2.1 Bronze / Raw Zone
* **Format:** JSON
* **Partitioning:** `year/month/day/hour` (based on processing/ingestion time).
* **Rationale:** The raw zone acts as an immutable append-only log. We keep the raw JSON format to avoid parsing errors dropping data at the edge. Partitioning by processing hour prevents directory bloat (the "Small File Problem" at the directory level) while allowing easy playback of historical streams if the Silver/Gold pipelines need to be recomputed.

### 2.2 Silver / Curated Zone
* **Format:** Snappy-compressed Parquet
* **Partitioning:** `sensor_type/year/month/day` (based on physical event time).
* **Rationale:** Data is cleansed (physical boundary checks) and enriched (anomaly flags). We chose Parquet because its columnar nature provides aggressive compression and extreme read-efficiency for analytical queries. Partitioning by `sensor_type` enables "Partition Pruning", allowing queries specific to one sensor to completely bypass I/O on other sensors' directories.

### 2.3 Gold / Consumption Zone
* **Format:** Parquet
* **Design:** 5-minute Tumbling Windows with a 2-minute Watermark.
* **Rationale:** This layer stores pre-aggregated metrics (mean, min, max, anomaly count) ready for the Flask API. We use `append` mode because we only want to write a window result to disk once we are mathematically certain (due to the watermark) that no more late data will arrive for that window. This guarantees idempotent storage.

## 3. Serving Layer Decoupling
By using a separate Flask API (`app.py`) acting as a proxy to read the Gold zone Parquet files, we avoid sending concurrent user HTTP requests directly to the Spark execution engine. This microservice separation ensures API traffic spikes do not crash the stream processing pipeline.