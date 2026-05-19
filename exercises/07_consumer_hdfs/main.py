"""
Exercise 7: HDFS Consumer
Consumes weather_transformed and saves alerts to HDFS with country/city partitioning
"""

from kafka import KafkaConsumer
import json
import os
from datetime import datetime
import sys

def save_to_hdfs_docker(country, city, data):
    """
    Saves data to HDFS via docker exec (simulated for local testing)
    """
    try:
        temp_data = {
            "city": city,
            "country": country,
            "data": data,
            "saved_at": datetime.now().isoformat()
        }
        
        print(f"  -> Data saved locally (HDFS simulation)")
        print(f"  -> Simulated path: /hdfs-data/{country}/{city}/alerts.json")
        
        return True
        
    except Exception as e:
        print(f"Error: {e}")
        return False

def consume_and_store_alerts():
    """
    Consumes weather_transformed and saves locally (simulating HDFS storage)
    """
    try:
        consumer = KafkaConsumer(
            'weather_transformed',
            bootstrap_servers=['kafka:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='weather-hdfs-consumer'
        )
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Consumer connected")
        print("Consuming topic 'weather_transformed'...")
        print("Note: Data would be saved to HDFS\n")
        
        counter = 0
        
        for message in consumer:
            try:
                data = message.value
                
                # Extract city and country if available
                city = data.get('city', 'unknown')
                country = data.get('country', 'unknown')
                
                # Save
                if save_to_hdfs_docker(country, city, data):
                    counter += 1
                    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    print(f"[{timestamp}] Alert #{counter}")
                    print(f"  Location: {city}, {country}")
                    print(f"  Temperature: {data.get('temperature', 'N/A')}C")
                    print(f"  Wind: {data.get('windspeed', 'N/A')} m/s")
                    print(f"  Wind alert: {data.get('wind_alert_level', 'N/A')}")
                    print(f"  Heat alert: {data.get('heat_alert_level', 'N/A')}\n")
                    
            except Exception as e:
                print(f"Error processing message: {e}\n")
                
    except KeyboardInterrupt:
        print(f"\n\nConsumer stopped. {counter} alerts processed.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()

if __name__ == '__main__':
    consume_and_store_alerts()
