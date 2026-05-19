"""
Exercise 3: Weather Data Producer using Open-Meteo API
Fetches real-time weather data and sends it to Kafka
"""

from kafka import KafkaProducer
import json
import requests
import time
import sys
from datetime import datetime

def fetch_weather_data(latitude, longitude):
    """Fetches current weather data from Open-Meteo API"""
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
        print(f"Error fetching weather data: {e}")
        return None

def produce_weather_data(latitude, longitude, interval=10, count=None):
    """
    Produces weather data from API
    
    Args:
        latitude: Latitude of location
        longitude: Longitude of location
        interval: Interval in seconds between fetches (default: 10s)
        count: Number of messages to send (None = infinite)
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        topic = 'weather_stream'
        counter = 0
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Weather data producer started")
        print(f"Coordinates: {latitude}, {longitude}")
        print(f"Interval: {interval}s\n")
        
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
                    
                    print(f"[{timestamp}] Message {counter} sent")
                    print(f"  Temp: {weather_data['temperature']}C | Wind: {weather_data['windspeed']} m/s")
                    print(f"  Offset: {record_metadata.offset}\n")
                except Exception as e:
                    print(f"Error sending message: {e}\n")
            
            time.sleep(interval)
        
        producer.flush()
        producer.close()
        
    except KeyboardInterrupt:
        print("\n\nProducer stopped by user")
        producer.flush()
        producer.close()
    except Exception as e:
        print(f"Error: {e}")

if __name__ == '__main__':
    # Default: Paris (48.8566, 2.3522)
    latitude = float(sys.argv[1]) if len(sys.argv) > 1 else 48.8566
    longitude = float(sys.argv[2]) if len(sys.argv) > 2 else 2.3522
    interval = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    count = int(sys.argv[4]) if len(sys.argv) > 4 else None
    
    produce_weather_data(latitude, longitude, interval, count)
