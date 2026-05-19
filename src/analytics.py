import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, min, max, count, desc

def main():
    # Initialize a batch Spark session
    spark = SparkSession.builder \
        .appName("AeroSense_Batch_Analytics") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    # Paths defined as per requirements
    LAKE_ROOT = "/tmp/datalake"
    OUTPUT_DIR = "outputs/analytics"
    
    # Ensure local output directory exists
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print("[INFO] Loading datasets from Silver (Curated) and Gold (Consumption) zones...")
    
    curated_path = f"{LAKE_ROOT}/curated/domain=iot"
    consumption_path = f"{LAKE_ROOT}/consumption/use_case=sensor_averages"

    if not os.path.exists(curated_path) or not os.path.exists(consumption_path):
        print("[ERROR] Data lake directories missing. Please run the streaming pipeline first to populate data.")
        sys.exit(1)

    df_curated = spark.read.parquet(curated_path)
    df_consumption = spark.read.parquet(consumption_path)

    # =========================================================================
    # TASK 1: Top 5 Time Windows with Highest Number of Anomalies
    # =========================================================================
    print("\n--- Running Task 1: Top 5 Anomaly Windows ---")
    task1_df = df_consumption \
        .groupBy("window_start", "window_end") \
        .sum("anomaly_count") \
        .withColumnRenamed("sum(anomaly_count)", "total_anomalies") \
        .orderBy(desc("total_anomalies")) \
        .limit(5)
    
    task1_df.show(truncate=False)
    task1_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/top_anomaly_windows")

    # =========================================================================
    # TASK 2: Global Statistics Per Sensor Type
    # =========================================================================
    print("\n--- Running Task 2: Global Statistics Per Sensor Type ---")
    task2_df = df_curated \
        .groupBy("sensor_type") \
        .agg(
            avg("value").alias("global_mean"),
            min("value").alias("global_min"),
            max("value").alias("global_max"),
            count("*").alias("total_observations")
        )
    
    task2_df.show(truncate=False)
    task2_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/global_sensor_stats")

    # =========================================================================
    # TASK 3: Historical Evolution of Temperature Sensor Over Time
    # =========================================================================
    print("\n--- Running Task 3: Temperature Sensor Timeline Evolution ---")
    task3_df = df_consumption \
        .filter(col("sensor_type") == "temperature") \
        .select("window_start", "mean_value", "min_value", "max_value", "observation_count") \
        .orderBy("window_start")
    
    task3_df.show(10, truncate=False)
    task3_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTPUT_DIR}/temperature_evolution")

    # =========================================================================
    # TASK 4: Quantifiable Proof of Partition Pruning Optimization
    # =========================================================================
    print("\n--- Running Task 4: Verifying Partition Pruning Optimization ---")
    
    print("[LOG] Scenario A: Query with partition filter (sensor_type = 'temperature')")
    partitioned_query = df_curated.filter(col("sensor_type") == "temperature")
    
    print("[LOG] Scenario B: Query without partition filter (filtering by unpartitioned 'unit' field)")
    unpartitioned_query = df_curated.filter(col("unit") == "C")

    print("\n[EXPLAIN PLAN - SCENARIO A (Partition Pruning Active)]")
    # Capture and display that Spark only targets specific directory paths
    partitioned_query.explain()

    print("\n[EXPLAIN PLAN - SCENARIO B (Full Scan Active)]")
    unpartitioned_query.explain()

    # Generate a small text log to save the proof in outputs/analytics/
    with open(f"{OUTPUT_DIR}/partition_pruning_proof.txt", "w") as f:
        f.write("PARTITION PRUNING VERIFICATION LOG\n")
        f.write("==================================\n")
        f.write("Scenario A (Partitioned by sensor_type) optimizes physical file scans by isolation.\n")
        f.write("Scenario B forces full directory scans because 'unit' is not a physical directory boundary.\n")
        f.write("Please check terminal console execution plan outputs for full physical comparison.\n")

    print(f"\n[SUCCESS] Batch analytics completed. CSV reports successfully exported to ./{OUTPUT_DIR}/")
    spark.stop()

if __name__ == "__main__":
    main()