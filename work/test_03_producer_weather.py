#!/usr/bin/env python3
"""
Exercice 3: Producteur de données météo en direct
Version pour tests depuis le HOST Windows
"""

from kafka import KafkaProducer
import json
import requests
import time
import sys
from datetime import datetime

def fetch_weather_data(latitude, longitude):
    """Récupère les données météo actuelles via l'API Open-Meteo"""
    try:
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": latitude,
            "longitude": longitude,
            "current": "temperature_2m,windspeed_10m,weathercode",
            "timezone": "auto"
        }
        
        response = requests.get(url, params=params, timeout=5)
        response.raise_for_status()
        
        data = response.json()
        current = data.get('current', {})
        
        return {
            "latitude": latitude,
            "longitude": longitude,
            "temperature": current.get('temperature_2m'),
            "windspeed": current.get('windspeed_10m'),
            "weathercode": current.get('weathercode'),
            "timestamp": current.get('time'),
            "timezone": data.get('timezone')
        }
    except Exception as e:
        print(f"✗ Erreur lors de la récupération des données météo: {e}")
        return None

def produce_weather_data(latitude, longitude, interval=10, count=None):
    """
    Producteur de données météo
    
    Args:
        latitude: Latitude du lieu
        longitude: Longitude du lieu
        interval: Intervalle en secondes entre chaque récupération (défaut: 10s)
        count: Nombre de messages à envoyer (None = infini)
    """
    try:
        # Connexion localhost pour HOST Windows
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        topic = 'weather_stream'
        counter = 0
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Producteur météo démarré")
        print(f"Coordonnées: {latitude}, {longitude}")
        print(f"Intervalle: {interval}s\n")
        
        while True:
            if count and counter >= count:
                break
                
            weather_data = fetch_weather_data(latitude, longitude)
            
            if weather_data:
                counter += 1
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                
                try:
                    future = producer.send(topic, value=weather_data)
                    record_metadata = future.get(timeout=10)
                    
                    print(f"[{timestamp}] Message {counter} envoyé")
                    print(f"  Temp: {weather_data['temperature']}°C | Vent: {weather_data['windspeed']} m/s")
                    print(f"  Offset: {record_metadata.offset}\n")
                except Exception as e:
                    print(f"✗ Erreur lors de l'envoi: {e}\n")
            
            time.sleep(interval)
        
        producer.flush()
        producer.close()
        
    except KeyboardInterrupt:
        print("\n\nProducteur arrêté par l'utilisateur")
        producer.flush()
        producer.close()
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    # Valeurs par défaut: Paris (48.8566, 2.3522)
    latitude = float(sys.argv[1]) if len(sys.argv) > 1 else 48.8566
    longitude = float(sys.argv[2]) if len(sys.argv) > 2 else 2.3522
    interval = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    count = int(sys.argv[4]) if len(sys.argv) > 4 else None
    
    produce_weather_data(latitude, longitude, interval, count)
