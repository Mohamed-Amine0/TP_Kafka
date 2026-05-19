#!/usr/bin/env python3
"""
Exercice 9: Récupération de séries historiques longues
Télécharge 10 ans de données météo via l'API archive open-meteo
"""

from kafka import KafkaProducer
import json
import requests
import sys
from datetime import datetime, timedelta
from hdfs import InsecureClient

def fetch_historical_weather(latitude, longitude, city, country, years=10):
    """
    Récupère 10 ans de données météo historiques
    Utilise l'API archive open-meteo
    """
    try:
        # Calculer les dates (10 dernières années)
        end_date = datetime.now()
        start_date = end_date - timedelta(days=365*years)
        
        url = "https://archive-api.open-meteo.com/v1/archive"
        params = {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start_date.strftime('%Y-%m-%d'),
            "end_date": end_date.strftime('%Y-%m-%d'),
            "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,windspeed_10m_max",
            "timezone": "auto"
        }
        
        print(f"Téléchargement de données de {start_date.date()} à {end_date.date()}...")
        
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        daily = data.get('daily', {})
        
        # Reformater les données
        historical_data = []
        times = daily.get('time', [])
        temps_max = daily.get('temperature_2m_max', [])
        temps_min = daily.get('temperature_2m_min', [])
        precip = daily.get('precipitation_sum', [])
        wind = daily.get('windspeed_10m_max', [])
        
        for i, timestamp in enumerate(times):
            historical_data.append({
                "city": city,
                "country": country,
                "latitude": latitude,
                "longitude": longitude,
                "date": timestamp,
                "temp_max": temps_max[i] if i < len(temps_max) else None,
                "temp_min": temps_min[i] if i < len(temps_min) else None,
                "precipitation": precip[i] if i < len(precip) else None,
                "windspeed_max": wind[i] if i < len(wind) else None,
                "timezone": data.get('timezone')
            })
        
        return historical_data
        
    except Exception as e:
        print(f"✗ Erreur téléchargement: {e}")
        return None

def produce_and_store_history(latitude, longitude, city, country):
    """
    Produit les données historiques dans Kafka et les sauvegarde dans HDFS
    """
    try:
        # Récupérer les données historiques
        historical_data = fetch_historical_weather(latitude, longitude, city, country, years=10)
        
        if not historical_data:
            return
        
        print(f"✓ {len(historical_data)} jours de données historiques téléchargées\n")
        
        # Producteur Kafka
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        topic = 'weather_history'
        
        print(f"Envoi des données dans le topic '{topic}'...\n")
        
        for i, data in enumerate(historical_data):
            try:
                future = producer.send(topic, value=data)
                record_metadata = future.get(timeout=10)
                
                if (i + 1) % 365 == 0:  # Afficher tous les ans
                    print(f"  {i + 1}/{len(historical_data)} messages envoyés")
                    
            except Exception as e:
                print(f"✗ Erreur envoi: {e}\n")
                break
        
        producer.flush()
        producer.close()
        
        print(f"\n✓ {len(historical_data)} messages envoyés au topic '{topic}'")
        
        # Sauvegarder dans HDFS
        try:
            client = InsecureClient('http://localhost:9870', user='root')
            hdfs_dir = f"/hdfs-data/{country}/{city}"
            hdfs_file = f"{hdfs_dir}/weather_history_raw"
            
            # Créer le répertoire
            try:
                client.status(hdfs_dir)
            except:
                client.makedirs(hdfs_dir)
            
            # Sauvegarder les données
            with client.write(hdfs_file, overwrite=True) as writer:
                for data in historical_data:
                    writer.write((json.dumps(data) + '\n').encode('utf-8'))
            
            print(f"✓ Données historiques sauvegardées dans HDFS: {hdfs_file}")
            
        except Exception as e:
            print(f"  Avertissement HDFS: {e}")
        
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    if len(sys.argv) < 5:
        print("Usage: python3 09_historical_data.py <latitude> <longitude> <city> <country>")
        print("Exemple: python3 09_historical_data.py 48.8566 2.3522 Paris France")
        sys.exit(1)
    
    latitude = float(sys.argv[1])
    longitude = float(sys.argv[2])
    city = sys.argv[3]
    country = sys.argv[4]
    
    produce_and_store_history(latitude, longitude, city, country)
