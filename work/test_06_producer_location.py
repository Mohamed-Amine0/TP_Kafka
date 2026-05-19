#!/usr/bin/env python3
"""
Exercice 6: Extension du producteur
Accepte ville et pays comme arguments, récupère les coordonnées via l'API géocodage
Version pour tests depuis le HOST Windows
"""

from kafka import KafkaProducer
import json
import requests
import time
import sys
from datetime import datetime

def geocode_city(city, country):
    """
    Récupère les coordonnées (latitude, longitude) pour une ville et un pays
    Utilise l'API Open-Meteo Geocoding
    """
    try:
        url = "https://geocoding-api.open-meteo.com/v1/search"
        params = {
            "name": city,
            "country": country,
            "count": 1,
            "language": "fr"
        }
        
        response = requests.get(url, params=params, timeout=5)
        response.raise_for_status()
        
        data = response.json()
        results = data.get('results', [])
        
        if results:
            result = results[0]
            return {
                "latitude": result.get('latitude'),
                "longitude": result.get('longitude'),
                "city": result.get('name'),
                "country": result.get('country'),
                "timezone": result.get('timezone')
            }
        else:
            print(f"✗ Ville '{city}' not found in '{country}'")
            return None
            
    except Exception as e:
        print(f"✗ Erreur géocodage: {e}")
        return None

def fetch_weather_data(latitude, longitude, city, country):
    """Récupère les données météo actuelles"""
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
            "city": city,
            "country": country,
            "latitude": latitude,
            "longitude": longitude,
            "temperature": current.get('temperature_2m'),
            "windspeed": current.get('windspeed_10m'),
            "weathercode": current.get('weathercode'),
            "timestamp": datetime.now().isoformat(),
            "timezone": data.get('timezone')
        }
    except Exception as e:
        print(f"✗ Erreur météo: {e}")
        return None

def produce_weather_by_location(city, country, interval=10, count=None):
    """
    Producteur de données météo avec ville/pays
    
    Args:
        city: Nom de la ville
        country: Nom du pays
        interval: Intervalle en secondes
        count: Nombre de messages à envoyer
    """
    try:
        # Géocodage
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Géocodage de {city}, {country}...")
        geo_info = geocode_city(city, country)
        
        if not geo_info:
            return
        
        print(f"✓ Coordonnées trouvées: {geo_info['latitude']}, {geo_info['longitude']}\n")
        
        # Producteur Kafka (localhost pour HOST Windows)
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        topic = 'weather_stream'
        counter = 0
        
        print(f"Producteur météo démarré pour {geo_info['city']}, {geo_info['country']}")
        print(f"Intervalle: {interval}s\n")
        
        while True:
            if count and counter >= count:
                break
                
            weather_data = fetch_weather_data(
                geo_info['latitude'],
                geo_info['longitude'],
                geo_info['city'],
                geo_info['country']
            )
            
            if weather_data:
                counter += 1
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                
                try:
                    future = producer.send(topic, value=weather_data)
                    record_metadata = future.get(timeout=10)
                    
                    print(f"[{timestamp}] Message {counter}")
                    print(f"  Lieu: {weather_data['city']}, {weather_data['country']}")
                    print(f"  Temp: {weather_data['temperature']}°C | Vent: {weather_data['windspeed']} m/s")
                    print(f"  Offset: {record_metadata.offset}\n")
                except Exception as e:
                    print(f"✗ Erreur: {e}\n")
            
            time.sleep(interval)
        
        producer.flush()
        producer.close()
        
    except KeyboardInterrupt:
        print("\n\nProducteur arrêté")
        producer.flush()
        producer.close()

if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Usage: python3 test_06_producer_location.py <city> <country> [interval] [count]")
        print("Exemple: python3 test_06_producer_location.py Paris France 10")
        sys.exit(1)
    
    city = sys.argv[1]
    country = sys.argv[2]
    interval = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    count = int(sys.argv[4]) if len(sys.argv) > 4 else None
    
    produce_weather_by_location(city, country, interval, count)
