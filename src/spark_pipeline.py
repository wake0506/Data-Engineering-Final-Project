from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, current_timestamp, 
    year, month, dayofmonth, hour, when, window, avg, min, max, count, sum
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType

def main():
    spark = SparkSession.builder \
        .appName("AeroSense_Pipeline") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
        .config("spark.sql.shuffle.partitions", "3") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # STRICT REQUIREMENT: No absolute user paths. Use standard /tmp/ paths.
    LAKE_ROOT = "/tmp/datalake"
    CKPT_ROOT = "/tmp/datalake-ckpt"

    # 1. Kafka Read
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092,localhost:9094,localhost:9096") \
        .option("subscribe", "sensor-events") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # ==========================================
    # ZONE 1: RAW ZONE (Bronze)
    # ==========================================
    raw_df = raw_stream.select(
        col("value").cast("string").alias("raw_payload"),
        current_timestamp().alias("ingest_time")
    ).withColumn("year", year("ingest_time")) \
     .withColumn("month", month("ingest_time")) \
     .withColumn("day", dayofmonth("ingest_time")) \
     .withColumn("hour", hour("ingest_time"))

    query_raw = raw_df.writeStream \
        .outputMode("append") \
        .format("json") \
        .option("path", f"{LAKE_ROOT}/raw/source=kafka/topic=sensor-events") \
        .option("checkpointLocation", f"{CKPT_ROOT}/raw") \
        .partitionBy("year", "month", "day", "hour") \
        .start()

    # ==========================================
    # ZONE 2: CURATED ZONE (Silver)
    # ==========================================
    sensor_schema = StructType([
        StructField("sensor", StringType(), False),
        StructField("value", DoubleType(), False),
        StructField("unit", StringType(), True),
        StructField("timestamp", LongType(), False),
        StructField("source", StringType(), True),
        StructField("anomaly", BooleanType(), True)
    ])

    parsed_df = raw_stream.select(
        from_json(col("value").cast("string"), sensor_schema).alias("data")
    ).select("data.*") \
     .withColumn("event_time", to_timestamp(col("timestamp") / 1000))

    # Validation: filter outlier values (physical plausibility ranges)
    validated_df = parsed_df.filter(
        ((col("sensor") == "temperature") & col("value").between(-50.0, 100.0)) |
        ((col("sensor") == "humidity") & col("value").between(0.0, 100.0)) |
        ((col("sensor") == "pressure") & col("value").between(800.0, 1200.0))
    )

    # Anomaly detection: apply the exact rules specified in the exam
    enriched_df = validated_df.withColumn("is_anomaly",
        when((col("sensor") == "temperature") & (col("value") > 35.0), True)
        .when((col("sensor") == "humidity") & (col("value") > 90.0), True)
        .when((col("sensor") == "pressure") & ((col("value") < 990.0) | (col("value") > 1030.0)), True)
        .otherwise(False)
    )

    curated_df = enriched_df \
        .withColumn("sensor_type", col("sensor")) \
        .withColumn("year", year("event_time")) \
        .withColumn("month", month("event_time")) \
        .withColumn("day", dayofmonth("event_time"))

    query_curated = curated_df.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("path", f"{LAKE_ROOT}/curated/domain=iot") \
        .option("checkpointLocation", f"{CKPT_ROOT}/curated") \
        .partitionBy("sensor_type", "year", "month", "day") \
        .start()

    # ==========================================
    # ZONE 3: CONSUMPTION ZONE (Gold)
    # ==========================================
    # Watermark: 2 minutes on event_time
    watermarked_df = curated_df.withWatermark("event_time", "2 minutes")

    # Windowed aggregation: per 5-minute window and per sensor_type
    agg_df = watermarked_df.groupBy(
        window("event_time", "5 minutes"),
        "sensor_type"
    ).agg(
        avg("value").alias("mean_value"),
        min("value").alias("min_value"),
        max("value").alias("max_value"),
        count("*").alias("observation_count"),
        sum(col("is_anomaly").cast("int")).alias("anomaly_count")
    )

    consumption_df = agg_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "sensor_type",
        "mean_value",
        "min_value",
        "max_value",
        "observation_count",
        "anomaly_count"
    ).withColumn("year", year("window_start")) \
     .withColumn("month", month("window_start"))

    query_consumption = consumption_df.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", f"{LAKE_ROOT}/consumption/use_case=sensor_averages") \
        .option("checkpointLocation", f"{CKPT_ROOT}/consumption") \
        .partitionBy("sensor_type", "year", "month") \
        .start()

    print("[INFO] Spark Pipeline initialized. Writing to Raw, Curated, and Consumption zones...")
    print("[INFO] Awaiting termination. Press Ctrl+C to stop.")
    
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()