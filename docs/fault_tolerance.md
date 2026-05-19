# Fault Tolerance & Reliability Analysis

Designing a resilient system requires eliminating Single Points of Failure (SPOF) across the pipeline. Here is how fault tolerance is achieved at each layer.

## 1. Edge / Ingestion Resiliency (Producer)
* **Delivery Semantics:** The producer is configured with `acks='all'`. This means it will block until the partition Leader and all In-Sync Replicas (ISRs) confirm the write.
* **Transient Network Drops:** `retries=5` ensures that temporary network disconnects or broker leader elections do not result in dropped telemetry.

## 2. Distributed Backbone Resiliency (Kafka)
* **Replication Factor (RF = 3):** Every partition of the `sensor-events` topic is replicated across 3 distinct brokers.
* **Failure Scenario:** If `kafka2` experiences a hardware crash, ZooKeeper/KRaft will instantly detect the failure and promote a replica on `kafka1` or `kafka3` to Leader. Because of `acks=all`, no acknowledged data is lost. The cluster continues to serve reads/writes with $N-1$ brokers.

## 3. Stream Processing Resiliency (Spark)
* **Checkpointing:** Spark Structured Streaming writes its state (offsets read, internal aggregation state) to the `/tmp/datalake-ckpt/` directory. 
* **Failure Scenario:** If the Spark application crashes due to an Out-Of-Memory (OOM) error, upon restart, it reads the checkpoint directory, identifies the exact Kafka offset it left off at, and resumes processing exactly where it stopped. This provides **At-Least-Once** processing guarantees.

## 4. Late Data Handling
* **Watermarking:** By applying `withWatermark("event_time", "2 minutes")`, the system gracefully handles delayed telemetry packets caused by edge network latency. Data arriving up to 2 minutes late is dynamically integrated into the correct historical window. Data arriving extremely late is dropped to protect Spark's state memory from unbounded growth.