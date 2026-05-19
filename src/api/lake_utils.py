import os
import glob
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc

class LakeReader:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("AeroSense_API_Reader") \
            .master("local[1]") \
            .getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")
        self.LAKE_ROOT = "/tmp/datalake"

    def get_unique_sensors(self):
        curated_path = f"{self.LAKE_ROOT}/curated/domain=iot"
        if not os.path.exists(curated_path):
            return []
        df = self.spark.read.parquet(curated_path)
        distinct_sensors = df.select("sensor_type").distinct().collect()
        return [row["sensor_type"] for row in distinct_sensors]

    def get_latest_reading(self, sensor_type):
        # Read matching partitioned folder directly for maximum speed
        sensor_path = f"{self.LAKE_ROOT}/curated/domain=iot/sensor_type={sensor_type}"
        if not os.path.exists(sensor_path):
            return None
        
        df = self.spark.read.parquet(sensor_path)
        latest_row = df.orderBy(desc("timestamp")).limit(1).collect()
        
        if not latest_row:
            return None
        
        res = latest_row[0].asDict()
        res["sensor_type"] = sensor_type  # Re-inject partition column
        return res

    def get_sensor_stats(self, sensor_type):
        consumption_path = f"{self.LAKE_ROOT}/consumption/use_case=sensor_averages/sensor_type={sensor_type}"
        if not os.path.exists(consumption_path):
            return []
        
        df = self.spark.read.parquet(consumption_path)
        stats_rows = df.orderBy(desc("window_start")).collect()
        
        return [row.asDict() for row in stats_rows]

    def get_all_anomalies(self):
        curated_path = f"{self.LAKE_ROOT}/curated/domain=iot"
        if not os.path.exists(curated_path):
            return []
        
        df = self.spark.read.parquet(curated_path)
        anomaly_rows = df.filter(col("is_anomaly") == True).orderBy(desc("timestamp")).limit(100).collect()
        
        # Format event_time timestamp string for web conversion safely
        result = []
        for row in anomaly_rows:
            d = row.asDict()
            if "event_time" in d and d["event_time"] is not None:
                d["event_time"] = d["event_time"].isoformat()
            result.append(d)
        return result