"""
Exercise 2: Kafka Consumer
Reads messages from a Kafka topic and displays them in real-time
"""

from kafka import KafkaConsumer
import json
import sys
from datetime import datetime

def consume_messages(topic_name):
    """Consumes and displays messages from a Kafka topic"""
    try:
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=['kafka:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='weather-consumer-group'
        )
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Consumer connected to topic '{topic_name}'")
        print("Waiting for messages... (Ctrl+C to stop)\n")
        
        for message in consumer:
            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            print(f"[{timestamp}] {message.topic}[{message.partition}:{message.offset}]")
            print(f"  Content: {json.dumps(message.value, indent=2)}\n")
            
    except KeyboardInterrupt:
        print("\n\nConsumer stopped by user")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: python3 main.py <topic_name>")
        print("Example: python3 main.py weather_stream")
        sys.exit(1)
    
    topic = sys.argv[1]
    consume_messages(topic)
