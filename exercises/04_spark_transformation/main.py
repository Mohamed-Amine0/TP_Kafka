"""
Exercise 4: Spark Streaming Transformation
Processes weather_stream in real-time and produces weather_transformed with alert levels
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def process_weather_stream():
    """
    Processes weather_stream with Spark
    Produces wind and heat alert levels
    """
    
    spark = SparkSession.builder \
        .appName("WeatherTransformation") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "weather_stream") \
            .option("startingOffsets", "latest") \
            .load()
        
        schema = StructType([
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("temperature", DoubleType()),
            StructField("windspeed", DoubleType()),
            StructField("weathercode", IntegerType()),
            StructField("timestamp", StringType()),
            StructField("timezone", StringType())
        ])
        
        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data"),
            col("timestamp").cast(TimestampType()).alias("event_time")
        ).select("data.*", "event_time")
        
        transformed_df = parsed_df.withColumn(
            "wind_alert_level",
            when(col("windspeed") < 10, "level_0")
                .when(col("windspeed") < 20, "level_1")
                .otherwise("level_2")
        ).withColumn(
            "heat_alert_level",
            when(col("temperature") < 25, "level_0")
                .when(col("temperature") < 35, "level_1")
                .otherwise("level_2")
        )
        
        output_df = transformed_df.select(
            to_json(struct("*")).alias("value")
        )
        
        query = output_df.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("topic", "weather_transformed") \
            .option("checkpointLocation", "/tmp/checkpoint_transformed") \
            .start()
        
        print("\n[Spark Streaming] Weather stream transformation active...")
        print("Output topic: weather_transformed")
        print("Wind alert levels: level_0 (<10 m/s), level_1 (10-20 m/s), level_2 (>20 m/s)")
        print("Heat alert levels: level_0 (<25C), level_1 (25-35C), level_2 (>35C)\n")
        
        query.awaitTermination()
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        spark.stop()

if __name__ == '__main__':
    process_weather_stream()
