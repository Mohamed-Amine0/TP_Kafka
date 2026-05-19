"""
Exercise 1: Simple Kafka Producer
Sends a single test message to Kafka
"""

from kafka import KafkaProducer
import json
from datetime import datetime

def main():
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        message = {"msg": "Hello Kafka"}
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Sending message to topic 'weather_stream'...")
        
        future = producer.send('weather_stream', value=message)
        record_metadata = future.get(timeout=10)
        
        print("Message sent successfully")
        print(f"  Topic: {record_metadata.topic}")
        print(f"  Partition: {record_metadata.partition}")
        print(f"  Offset: {record_metadata.offset}")
        
        producer.flush()
        producer.close()
        
    except Exception as e:
        print(f"Error: {e}")

if __name__ == '__main__':
    main()
