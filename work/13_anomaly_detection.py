#!/usr/bin/env python3
"""
Exercice 13: Détection d'anomalies climatiques (Batch vs Speed)
Joint le flux en temps réel avec les profils historiques pour détecter les anomalies
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from kafka import KafkaProducer
import json
from datetime import datetime

def detect_climate_anomalies():
    \"\"\"
    Détecte les anomalies climatiques en temps réel
    Comparaison entre mesures actuelles et profils saisonniers historiques
    \"\"\"
    
    spark = SparkSession.builder \
        .appName("AnomalyDetection") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        # 1. Charger les profils saisonniers depuis HDFS (Batch)
        print("[Spark] Chargement des profils saisonniers (BATCH)...")
        
        schema_profile = StructType([
            StructField("country", StringType()),
            StructField("city", StringType()),
            StructField("month", IntegerType()),
            StructField("month_name", StringType()),
            StructField("avg_temperature", DoubleType()),
            StructField("avg_windspeed", DoubleType()),
            StructField("alert_probability", DoubleType()),
            StructField("temp_std", DoubleType()),
            StructField("wind_std", DoubleType())
        ])
        
        try:
            # Charger les profils (en JSON)
            profiles_df = spark.read.json("/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json", schema=schema_profile)
            
            # Transformer le structure JSON
            profiles_exploded = profiles_df.select(
                explode(col("profiles")).alias("profile_data")
            ).select(
                col("profile_data.*")
            )
            
        except:
            # Fallback: créer des données d'exemple
            print("  Création de profils par défaut...")
            profiles_data = [
                Row(country="France", city="Paris", month=5, month_name="May",
                    avg_temperature=15.0, avg_windspeed=5.0, alert_probability=0.1, temp_std=3.0, wind_std=1.0),
                Row(country="France", city="Paris", month=6, month_name="June",
                    avg_temperature=18.0, avg_windspeed=4.0, alert_probability=0.05, temp_std=2.0, wind_std=0.8),
                Row(country="France", city="Paris", month=7, month_name="July",
                    avg_temperature=21.0, avg_windspeed=4.5, alert_probability=0.1, temp_std=2.5, wind_std=0.9),
            ]
            profiles_exploded = spark.createDataFrame(profiles_data)
        
        # 2. Lire le flux en temps réel (Speed)
        print("[Spark] Lecture du flux en temps réel (SPEED)...")
        
        df_stream = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "weather_transformed") \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parser le JSON
        schema_transformed = StructType([
            StructField("event_time", StringType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("temperature", DoubleType()),
            StructField("windspeed", DoubleType()),
            StructField("city", StringType()),
            StructField("country", StringType()),
            StructField("wind_alert_level", StringType()),
            StructField("heat_alert_level", StringType())
        ])
        
        parsed_stream = df_stream.select(
            from_json(col("value").cast("string"), schema_transformed).alias("data"),
            col("timestamp").cast(TimestampType()).alias("kafka_time")
        ).select("data.*", "kafka_time").drop("event_time").withColumnRenamed("kafka_time", "event_time")
        
        # 3. Jointure Batch vs Speed
        print("[Spark] Jointure Batch-Speed sur (country, city, month)...")
        
        parsed_with_month = parsed_stream.withColumn(
            "month",
            month(col("event_time"))
        )
        
        # Jointure
        joined = parsed_with_month.join(
            profiles_exploded,
            on=[(parsed_with_month.country == profiles_exploded.country),
                (parsed_with_month.city == profiles_exploded.city),
                (parsed_with_month.month == profiles_exploded.month)],
            how="left"
        )
        
        # 4. Calcul des seuils d'anomalie
        anomalies = joined.withColumn(
            "is_anomaly",
            ((abs(col("temperature") - col("avg_temperature")) > 5.0) |
             ((col("windspeed") - col("avg_windspeed")) / (col("wind_std") + 0.1) > 2.0))
        ).withColumn(
            "anomaly_type",
            when(abs(col("temperature") - col("avg_temperature")) > 5.0, "temperature")
                .when((col("windspeed") - col("avg_windspeed")) / (col("wind_std") + 0.1) > 2.0, "windspeed")
                .otherwise("none")
        ).withColumn(
            "temp_deviation",
            col("temperature") - col("avg_temperature")
        ).withColumn(
            "wind_deviation",
            col("windspeed") - col("avg_windspeed")
        ).select(
            col("event_time"),
            col("city"),
            col("country"),
            col("temperature"),
            col("avg_temperature"),
            col("temp_deviation"),
            col("windspeed"),
            col("avg_windspeed"),
            col("wind_deviation"),
            col("is_anomaly"),
            col("anomaly_type"),
            col("heat_alert_level"),
            col("wind_alert_level")
        )
        
        # 5. Filtrer les anomalies
        anomalies_filtered = anomalies.filter(col("is_anomaly") == True)
        
        # 6. Convertir en JSON pour Kafka
        anomalies_json = anomalies_filtered.select(
            to_json(struct("*")).alias("value")
        )
        
        # 7. Produire dans Kafka
        output_query = anomalies_json.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("topic", "weather_anomalies") \
            .option("checkpointLocation", "/tmp/checkpoint_anomalies") \
            .start()
        
        print("\n[Détection d'Anomalies] Streaming actif")
        print("  Seuils d'anomalie:")
        print("    - Température: ±5°C de la moyenne saisonnière")
        print("    - Vent: > 2 écarts-types de la moyenne")
        print("  Production vers le topic: weather_anomalies\n")
        
        output_query.awaitTermination()
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
        raise

if __name__ == '__main__':
    detect_climate_anomalies()
