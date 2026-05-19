"""
Exercise 5: Spark Streaming Aggregates
Computes windowed aggregations on transformed weather data
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def compute_aggregates():
    """
    Computes sliding window aggregations on weather_transformed
    """
    
    spark = SparkSession.builder \
        .appName("WeatherAggregates") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "weather_transformed") \
            .option("startingOffsets", "latest") \
            .load()
        
        schema = StructType([
            StructField("event_time", TimestampType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("temperature", DoubleType()),
            StructField("windspeed", DoubleType()),
            StructField("wind_alert_level", StringType()),
            StructField("heat_alert_level", StringType())
        ])
        
        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data"),
            col("timestamp").cast(TimestampType()).alias("processing_time")
        ).select("data.*", "processing_time")
        
        windowed_df = parsed_df.groupBy(
            window(col("event_time"), "5 minutes", "1 minute")
        ).agg(
            count("*").alias("count"),
            sum(when(col("wind_alert_level") == "level_1", 1).otherwise(0)).alias("wind_level_1_count"),
            sum(when(col("wind_alert_level") == "level_2", 1).otherwise(0)).alias("wind_level_2_count"),
            avg("temperature").alias("avg_temperature"),
            min("temperature").alias("min_temperature"),
            max("temperature").alias("max_temperature"),
            avg("windspeed").alias("avg_windspeed"),
            min("windspeed").alias("min_windspeed"),
            max("windspeed").alias("max_windspeed")
        )
        
        output_df = windowed_df.select(
            to_json(struct("*")).alias("value")
        )
        
        query = output_df.writeStream \
            .format("console") \
            .option("truncate", False) \
            .start()
        
        print("\n[Spark Aggregates] Windowed aggregations active...")
        print("Window: 5 minutes sliding, 1 minute slide")
        print("Metrics: Count, Alert levels, Avg/Min/Max temperature and windspeed\n")
        
        query.awaitTermination()
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        spark.stop()

if __name__ == '__main__':
    compute_aggregates()
