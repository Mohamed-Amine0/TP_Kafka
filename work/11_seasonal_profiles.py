#!/usr/bin/env python3
"""
Exercice 11: Climatologie urbaine (profils saisonniers)
Calcule les profils saisonniers (température moyenne par mois, vent, probabilité d'alerte)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json
from datetime import datetime
from hdfs import InsecureClient

def compute_seasonal_profiles():
    """
    Calcule les profils climatiques saisonniers à partir des données historiques
    Stocke les résultats dans HDFS
    """
    
    spark = SparkSession.builder \
        .appName("SeasonalProfiles") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        print("[Spark] Calcul des profils saisonniers...")
        
        schema = StructType([
            StructField("city", StringType()),
            StructField("country", StringType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("date", StringType()),
            StructField("temp_max", DoubleType()),
            StructField("temp_min", DoubleType()),
            StructField("precipitation", DoubleType()),
            StructField("windspeed_max", DoubleType()),
            StructField("timezone", StringType())
        ])
        
        # Charger les données
        try:
            df = spark.read.json("/hdfs-data/*/*/weather_history_raw", schema=schema)
            
            # Extraire le mois
            df_with_month = df.withColumn(
                "month", 
                month(to_date("date"))
            ).withColumn(
                "month_name",
                when(col("month") == 1, "January")
                    .when(col("month") == 2, "February")
                    .when(col("month") == 3, "March")
                    .when(col("month") == 4, "April")
                    .when(col("month") == 5, "May")
                    .when(col("month") == 6, "June")
                    .when(col("month") == 7, "July")
                    .when(col("month") == 8, "August")
                    .when(col("month") == 9, "September")
                    .when(col("month") == 10, "October")
                    .when(col("month") == 11, "November")
                    .otherwise("December")
            )
            
            # Calculer les profils par mois et localité
            seasonal_profiles = df_with_month.groupBy("country", "city", "month", "month_name") \
                .agg(
                    avg("temp_max").alias("avg_temp_max"),
                    avg("temp_min").alias("avg_temp_min"),
                    (avg("temp_max") + avg("temp_min")) / 2).alias("avg_temperature"),
                    avg("windspeed_max").alias("avg_windspeed"),
                    avg("precipitation").alias("avg_precipitation"),
                    
                    # Probabilité d'alerte (basée sur les seuils)
                    (sum(when((col("temp_max") > 35) | (col("temp_min") < -5), 1)).cast("double") / count("*")).alias("alert_probability"),
                    
                    # Compte des jours avec alertes
                    count(when((col("temp_max") > 35) | (col("windspeed_max") > 20), 1)).alias("alert_days")
                ) \
                .orderBy("country", "city", "month")
            
            # Sauvegarder dans HDFS par ville/pays
            print("Sauvegarde des profils saisonniers...\n")
            
            client = InsecureClient('http://localhost:9870', user='root')
            
            # Parcourir les résultats et les sauvegarder
            for row in seasonal_profiles.collect():
                country = row['country']
                city = row['city']
                month = row['month']
                month_name = row['month_name']
                
                profile = {
                    "country": country,
                    "city": city,
                    "month": int(month),
                    "month_name": month_name,
                    "avg_temperature": float(row['avg_temperature']),
                    "avg_temp_max": float(row['avg_temp_max']),
                    "avg_temp_min": float(row['avg_temp_min']),
                    "avg_windspeed": float(row['avg_windspeed']),
                    "avg_precipitation": float(row['avg_precipitation']),
                    "alert_probability": float(row['alert_probability']),
                    "alert_days": int(row['alert_days']),
                    "timestamp": datetime.now().isoformat()
                }
                
                # Chemin HDFS
                hdfs_dir = f"/hdfs-data/{country}/{city}/seasonal_profile"
                hdfs_file = f"{hdfs_dir}/{month_name.lower()}_profile.json"
                
                try:
                    # Créer le répertoire
                    try:
                        client.status(hdfs_dir)
                    except:
                        client.makedirs(hdfs_dir)
                    
                    # Sauvegarder le profil
                    with client.write(hdfs_file, overwrite=True) as writer:
                        writer.write(json.dumps(profile, indent=2).encode('utf-8'))
                    
                    print(f"✓ {city}, {country} - {month_name}: Temp moy={profile['avg_temperature']:.1f}°C, Vent={profile['avg_windspeed']:.1f} m/s, Alerte prob={profile['alert_probability']:.2%}")
                    
                except Exception as e:
                    print(f"✗ Erreur sauvegarde {hdfs_file}: {e}")
            
            print("\n✓ Profils saisonniers calculés et sauvegardés")
            
        except Exception as e:
            print(f"✗ Erreur lecture données: {e}")
            print("Assurez-vous que les données historiques sont disponibles dans HDFS")
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
    finally:
        spark.stop()

if __name__ == '__main__':
    compute_seasonal_profiles()
