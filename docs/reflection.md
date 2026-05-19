# Reflection & Future Scalability

Based on the technical constraints of the current implementation, here are reflections on how to scale the system to enterprise-level demands.

## Q1: How to scale the system for 10,000+ simultaneous sensors?
1. **Kafka Layer:** Increase the number of partitions for the `sensor-events` topic from 3 to 100+. Partitions are the unit of parallelism in Kafka.
2. **Spark Layer:** Deploy the PySpark job on a managed cluster (e.g., Databricks or AWS EMR). With 100 Kafka partitions, we can provision 100 Spark Executor cores, allowing 100 parallel threads to process the stream concurrently.

## Q2: How to achieve pure "Exactly-Once" semantics?
Currently, the system achieves "At-Least-Once". To upgrade to Exactly-Once:
1. **Producer:** Enable `enable.idempotence=true` to prevent duplicate network retries from creating duplicate logs in Kafka.
2. **Storage Sink:** Switch from raw Parquet to an ACID-compliant table format like **Delta Lake** or **Apache Iceberg**. These formats use transactional commit logs to ensure that if a Spark batch crashes mid-write, the partial files are ignored, and duplicates are mathematically prevented on restart.

## Q3: How to manage Schema Evolution?
Hardcoding a `StructType` in Spark is brittle. In production, I would deploy an **Apache Kafka Schema Registry**. The edge devices would serialize payloads in **Avro** format, referencing a schema ID. Spark would pull the schema from the registry dynamically, allowing for backward and forward compatible schema evolution without code changes.

## Q4: Why use Stream Processing instead of pure Batch Processing?
Batch processing (running a script every hour) introduces high latency. Anomalies (e.g., an engine overheating) require sub-second detection. Spark Structured Streaming allows us to detect the anomaly and flag it in near real-time, while simultaneously updating historical aggregations for the API.

## Q5: API Authentication and Security
Currently, the Flask API is exposed openly. In production, I would:
1. Implement **OAuth2 / JWT** token validation on all endpoints.
2. Put the Flask app behind a reverse proxy/load balancer (e.g., NGINX) for SSL/TLS termination and rate-limiting to prevent DDoS attacks against the Data Lake.