#!/usr/bin/env python3
"""
Exercice 5: Agrégats en temps réel avec Spark
Calcule des statistiques sur des fenêtres glissantes du flux weather_transformed
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json

def compute_aggregates():
    """
    Calcule des agrégats en temps réel sur le flux weather_transformed
    Utilise des sliding windows (1 ou 5 minutes)
    """
    
    spark = SparkSession.builder \
        .appName("WeatherAggregates") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        # Lire le flux Kafka
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "weather_transformed") \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parser le JSON
        schema = StructType([
            StructField("event_time", StringType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("temperature", DoubleType()),
            StructField("windspeed", DoubleType()),
            StructField("weathercode", IntegerType()),
            StructField("timezone", StringType()),
            StructField("wind_alert_level", StringType()),
            StructField("heat_alert_level", StringType())
        ])
        
        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data"),
            col("timestamp").cast(TimestampType()).alias("kafka_time")
        ).select("data.*", "kafka_time").drop("event_time").withColumnRenamed("kafka_time", "event_time")
        
        # Fenêtre glissante de 5 minutes
        window_duration = "5 minutes"
        slide_duration = "1 minute"
        
        # Agrégats par fenêtre
        aggregates = parsed_df.groupBy(
            window(col("event_time"), window_duration, slide_duration)
        ).agg(
            # Alertes de vent
            count(when(col("wind_alert_level") == "level_1", 1)).alias("wind_level_1_count"),
            count(when(col("wind_alert_level") == "level_2", 1)).alias("wind_level_2_count"),
            
            # Alertes de chaleur
            count(when(col("heat_alert_level") == "level_1", 1)).alias("heat_level_1_count"),
            count(when(col("heat_alert_level") == "level_2", 1)).alias("heat_level_2_count"),
            
            # Statistiques température
            avg(col("temperature")).alias("avg_temperature"),
            min(col("temperature")).alias("min_temperature"),
            max(col("temperature")).alias("max_temperature"),
            
            # Statistiques vent
            avg(col("windspeed")).alias("avg_windspeed"),
            min(col("windspeed")).alias("min_windspeed"),
            max(col("windspeed")).alias("max_windspeed"),
            
            # Compte total d'alertes
            count(when((col("wind_alert_level") == "level_1") | (col("wind_alert_level") == "level_2"), 1)).alias("total_wind_alerts"),
            count(when((col("heat_alert_level") == "level_1") | (col("heat_alert_level") == "level_2"), 1)).alias("total_heat_alerts"),
            
            # Nombre total de messages
            count("*").alias("message_count")
        ).select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("*")
        ).drop("window")
        
        # Afficher les résultats en console\n        output_query = aggregates \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", 100) \
            .start()
        
        print(f"\n[Spark Aggregates] Fenêtre glissante: {window_duration}, Slide: {slide_duration}")
        print("Calcul des agrégats: Nombre d'alertes, Moyenne/Min/Max température et vent\n")
        
        output_query.awaitTermination()
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
        raise

if __name__ == '__main__':
    compute_aggregates()
