#!/usr/bin/env python3
"""
Exercice 4: Transformation des données et détection d'alertes
Traite le flux weather_stream en temps réel avec Spark et produit weather_transformed
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json

def create_alert_level(value, thresholds):
    """Crée les niveaux d'alerte basés sur les seuils"""
    if value < thresholds[0]:
        return "level_0"
    elif value < thresholds[1]:
        return "level_1"
    else:
        return "level_2"

def process_weather_stream():
    """
    Traite le flux weather_stream avec Spark
    Produit des alertes de vent et de chaleur
    """
    
    # Créer la session Spark
    spark = SparkSession.builder \
        .appName("WeatherTransformation") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        # Lire le flux Kafka
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "weather_stream") \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parser le JSON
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
        
        # Ajouter les colonnes de transformation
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
        ).select(
            "event_time",
            "latitude",
            "longitude",
            "temperature",
            "windspeed",
            "weathercode",
            "timezone",
            "wind_alert_level",
            "heat_alert_level"
        )
        
        # Convertir en JSON et écrire dans le topic weather_transformed
        output_df = transformed_df.select(
            to_json(struct("*")).alias("value")
        )
        
        query = output_df.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("topic", "weather_transformed") \
            .option("checkpointLocation", "/tmp/checkpoint_transformed") \
            .start()
        
        print("\n[Spark Streaming] Traitement des données weather_stream active...")
        print("Production vers le topic: weather_transformed")
        print("Niveaux d'alerte vent: level_0 (<10 m/s), level_1 (10-20 m/s), level_2 (>20 m/s)")
        print("Niveaux d'alerte chaleur: level_0 (<25°C), level_1 (25-35°C), level_2 (>35°C)\n")
        
        query.awaitTermination()
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
        raise

if __name__ == '__main__':
    process_weather_stream()
