#!/usr/bin/env python3
"""
Exercice 1: Producteur Kafka simple
Version pour tests depuis le HOST Windows
"""

from kafka import KafkaProducer
import json
import time

def create_simple_producer():
    """Crée un producteur Kafka et envoie un message de test"""
    try:
        # Connexion au broker Kafka
        # Utiliser localhost:9092 pour les tests depuis le host
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            request_timeout_ms=5000
        )
        
        # Topic à créer
        topic = 'weather_stream'
        
        # Message de test
        message = {"msg": "Hello Kafka"}
        
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Envoi d'un message au topic '{topic}'...")
        
        # Envoi du message
        future = producer.send(topic, value=message)
        record_metadata = future.get(timeout=10)
        
        print(f"✓ Message envoyé avec succès")
        print(f"  Topic: {record_metadata.topic}")
        print(f"  Partition: {record_metadata.partition}")
        print(f"  Offset: {record_metadata.offset}")
        
        producer.flush()
        producer.close()
        
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    create_simple_producer()
