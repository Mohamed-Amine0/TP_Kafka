#!/usr/bin/env python3
"""
Exercice 10: Détection des records climatiques locaux
Analyse les données historiques pour trouver:
- Le jour le plus chaud et le plus froid de la décennie
- La rafale de vent la plus forte
- La période la plus pluvieuse
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from kafka import KafkaProducer
import json
from datetime import datetime
from hdfs import InsecureClient

def detect_climate_records():
    \"\"\"
    Analyse les données historiques et détecte les records climatiques
    Produit les résultats dans Kafka et les sauvegarde dans HDFS
    \"\"\"
    
    spark = SparkSession.builder \
        .appName("ClimateRecordsDetection") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    try:
        # Lire les données historiques depuis HDFS
        print("[Spark] Lecture des données historiques depuis HDFS...")
        
        # Créer un DataFrame à partir des données HDFS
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
        
        # Charger les données (exemple avec glob pattern)
        try:
            df = spark.read \
                .option("inferSchema", "false") \
                .option("multiline", "true") \
                .json("/hdfs-data/*/*/weather_history_raw", schema=schema)
            
            # Détection des records
            
            # 1. Jour le plus chaud et le plus froid
            hottest = df.orderBy(desc("temp_max")).first()
            coldest = df.orderBy(asc("temp_min")).first()
            
            # 2. Rafale de vent la plus forte
            windiest = df.orderBy(desc("windspeed_max")).first()
            
            # 3. Période la plus pluvieuse (par mois/pays/ville)
            df_with_month = df.withColumn("year_month", date_trunc("month", to_date("date")))
            rainiest_period = df_with_month.groupBy("country", "city", "year_month") \
                .agg(sum("precipitation").alias("total_precipitation")) \
                .orderBy(desc("total_precipitation")).first()
            
            # Créer les records
            records = {
                "hottest_day": {
                    "city": hottest["city"],
                    "country": hottest["country"],
                    "date": hottest["date"],
                    "temp_max": float(hottest["temp_max"])
                },
                "coldest_day": {
                    "city": coldest["city"],
                    "country": coldest["country"],
                    "date": coldest["date"],
                    "temp_min": float(coldest["temp_min"])
                },
                "windiest_day": {
                    "city": windiest["city"],
                    "country": windiest["country"],
                    "date": windiest["date"],
                    "windspeed_max": float(windiest["windspeed_max"])
                },
                "rainiest_period": {
                    "country": rainiest_period["country"],
                    "city": rainiest_period["city"],
                    "year_month": str(rainiest_period["year_month"]),
                    "total_precipitation": float(rainiest_period["total_precipitation"])
                },
                "detection_timestamp": datetime.now().isoformat()
            }
            
            print("\n[Records Climatiques Détectés]")
            print(f"  Jour le plus chaud: {records['hottest_day']['city']}, {records['hottest_day']['country']}")
            print(f"    Date: {records['hottest_day']['date']}, Temp: {records['hottest_day']['temp_max']}°C")
            print(f"\n  Jour le plus froid: {records['coldest_day']['city']}, {records['coldest_day']['country']}")
            print(f"    Date: {records['coldest_day']['date']}, Temp: {records['coldest_day']['temp_min']}°C")
            print(f"\n  Rafale la plus forte: {records['windiest_day']['city']}, {records['windiest_day']['country']}")
            print(f"    Date: {records['windiest_day']['date']}, Vent: {records['windiest_day']['windspeed_max']} m/s")
            print(f"\n  Période la plus pluvieuse: {records['rainiest_period']['city']}, {records['rainiest_period']['country']}")
            print(f"    Période: {records['rainiest_period']['year_month']}, Précip: {records['rainiest_period']['total_precipitation']} mm\n")
            
            # Produire dans Kafka
            producer = KafkaProducer(
                bootstrap_servers=['kafka:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            
            producer.send('weather_records', value=records)
            producer.flush()
            producer.close()
            
            print("✓ Records publiés dans le topic 'weather_records'")
            
            # Sauvegarder dans HDFS
            try:
                client = InsecureClient('http://localhost:9870', user='root')
                country = records['hottest_day']['country']
                city = records['hottest_day']['city']
                
                hdfs_dir = f"/hdfs-data/{country}/{city}"
                hdfs_file = f"{hdfs_dir}/weather_records"
                
                try:
                    client.status(hdfs_dir)
                except:
                    client.makedirs(hdfs_dir)
                
                with client.write(hdfs_file, overwrite=True) as writer:
                    writer.write(json.dumps(records, indent=2).encode('utf-8'))
                
                print(f"✓ Records sauvegardés dans HDFS: {hdfs_file}")
            except Exception as e:
                print(f"  Avertissement HDFS: {e}")
            
        except Exception as e:
            print(f"✗ Erreur lors de la lecture des données: {e}")
            print("Assurez-vous que les données historiques sont sauvegardées dans HDFS")
            
    except Exception as e:
        print(f"✗ Erreur: {e}")
    finally:
        spark.stop()

if __name__ == '__main__':
    detect_climate_records()
