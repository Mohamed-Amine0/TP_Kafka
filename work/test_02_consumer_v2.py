#!/usr/bin/env python3
"""
Exercice 2: Consommateur Kafka Amélioré
Version pour tests depuis le HOST Windows avec gestion du groupe améliorée
"""

from kafka import KafkaConsumer, errors
import json
import sys
from datetime import datetime
import uuid

def consume_messages(topic_name, group_id=None):
    """Consomme et affiche les messages d'un topic Kafka"""
    
    # Générer un groupe unique si non fourni
    if group_id is None:
        group_id = f"weather-consumer-{uuid.uuid4().hex[:8]}"
    
    try:
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Création du consommateur")
        print(f"  Topic: {topic_name}")
        print(f"  Groupe: {group_id}")
        print()
        
        # Connexion au broker Kafka (localhost pour HOST Windows)
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
            group_id=group_id,
            max_poll_records=1,
            session_timeout_ms=30000
        )
        
        print(f"✓ Consommateur connecté au topic '{topic_name}'")
        print("En attente de messages... (Ctrl+C pour arrêter)\n")
        
        message_count = 0
        
        for message in consumer:
            try:
                if message.value:
                    message_count += 1
                    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    
                    print(f"[{timestamp}] Message #{message_count}")
                    print(f"  Topic: {message.topic}[Partition: {message.partition}, Offset: {message.offset}]")
                    
                    value = message.value
                    
                    # Affichage détaillé selon le type de données
                    if isinstance(value, dict):
                        for key, val in value.items():
                            if isinstance(val, (int, float)):
                                print(f"    {key}: {val}")
                            else:
                                print(f"    {key}: {val}")
                    else:
                        print(f"    Contenu: {value}")
                    
                    print()
                    
            except Exception as e:
                print(f"  ✗ Erreur traitement: {e}\n")
            
    except KeyboardInterrupt:
        print(f"\n✓ Consommateur arrêté. {message_count} messages traités.")
        consumer.close()
    except errors.KafkaError as e:
        print(f"✗ Erreur Kafka: {e}")
        consumer.close()
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: python3 test_02_consumer.py <topic_name> [group_id]")
        print("Exemple: python3 test_02_consumer.py weather_stream")
        print("        python3 test_02_consumer.py weather_stream my-group")
        sys.exit(1)
    
    topic = sys.argv[1]
    group = sys.argv[2] if len(sys.argv) > 2 else None
    
    consume_messages(topic, group)
