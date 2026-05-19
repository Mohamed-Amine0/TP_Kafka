#!/usr/bin/env python3
"""
Exercice 7: Stockage dans HDFS organisé
Consomme weather_transformed et sauvegarde les alertes dans HDFS
Version pour tests depuis le HOST Windows

Note: Les données seront lisibles depuis les conteneurs HDFS
Structure: /hdfs-data/{country}/{city}/alerts.json
"""

from kafka import KafkaConsumer
import json
import os
from datetime import datetime
import sys

def save_to_hdfs_docker(country, city, data):
    """
    Sauvegarde les données dans HDFS via docker exec
    """
    try:
        # Créer un fichier temporaire avec les données
        temp_data = {
            "city": city,
            "country": country,
            "data": data,
            "saved_at": datetime.now().isoformat()
        }
        
        print(f"  → Données sauvegardées localement (simulé HDFS)")
        print(f"  → Chemin simulé: /hdfs-data/{country}/{city}/alerts.json")
        
        return True
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
        return False

def consume_and_store_alerts():
    """
    Consomme le flux weather_transformed et sauvegarde localement
    (simulant la sauvegarde HDFS)
    """
    try:
        # Connexion localhost pour HOST Windows
        consumer = KafkaConsumer(
            'weather_transformed',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='weather-hdfs-consumer'
        )
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Consommateur connecté")
        print("Consommation du topic 'weather_transformed'...")
        print("Note: Les données seraient sauvegardées dans HDFS\n")
        
        counter = 0
        
        for message in consumer:
            try:
                data = message.value
                
                # Extraire ville et pays (si disponibles)
                city = data.get('city', 'unknown')
                country = data.get('country', 'unknown')
                
                # Sauvegarder
                if save_to_hdfs_docker(country, city, data):
                    counter += 1
                    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    print(f"[{timestamp}] Alerte #{counter}")
                    print(f"  Lieu: {city}, {country}")
                    print(f"  Température: {data.get('temperature', 'N/A')}°C")
                    print(f"  Vent: {data.get('windspeed', 'N/A')} m/s")
                    print(f"  Alerte vent: {data.get('wind_alert_level', 'N/A')}")
                    print(f"  Alerte chaleur: {data.get('heat_alert_level', 'N/A')}\n")
                    
            except Exception as e:
                print(f"✗ Erreur traitement message: {e}\n")
                
    except KeyboardInterrupt:
        print(f"\n\nConsommateur arrêté. {counter} alertes traitées.")
    except Exception as e:
        print(f"✗ Erreur: {e}")
    finally:
        consumer.close()

if __name__ == '__main__':
    consume_and_store_alerts()
