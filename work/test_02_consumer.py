#!/usr/bin/env python3
"""
Exercice 2: Consommateur Kafka
Version pour tests depuis le HOST Windows
"""

from kafka import KafkaConsumer
import json
import sys
from datetime import datetime

def consume_messages(topic_name):
    """Consomme et affiche les messages d'un topic Kafka"""
    try:
        # Connexion au broker Kafka (localhost pour HOST Windows)
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='weather-consumer-group'
        )
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Consommateur connecté au topic '{topic_name}'")
        print("En attente de messages... (Ctrl+C pour arrêter)\n")
        
        for message in consumer:
            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            print(f"[{timestamp}] {message.topic}[{message.partition}:{message.offset}]")
            print(f"  Contenu: {json.dumps(message.value, indent=2)}\n")
            
    except KeyboardInterrupt:
        print("\n\nConsommateur arrêté par l'utilisateur")
    except Exception as e:
        print(f"✗ Erreur: {e}")
    finally:
        consumer.close()

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: python3 test_02_consumer.py <topic_name>")
        print("Exemple: python3 test_02_consumer.py weather_stream")
        sys.exit(1)
    
    topic = sys.argv[1]
    consume_messages(topic)
