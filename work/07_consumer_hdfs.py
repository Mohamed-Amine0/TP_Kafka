#!/usr/bin/env python3
"""
Exercice 7: Stockage dans HDFS organisé
Consomme weather_transformed et sauvegarde les alertes dans HDFS
Structure: /hdfs-data/{country}/{city}/alerts.json
"""

from kafka import KafkaConsumer
import json
import os
from datetime import datetime
from hdfs import InsecureClient
import sys

def save_to_hdfs(country, city, data):
    """
    Sauvegarde les données dans HDFS
    Structure: /hdfs-data/{country}/{city}/alerts.json
    """
    try:
        # Connexion HDFS
        client = InsecureClient('http://localhost:9870', user='root')
        
        # Créer les répertoires
        hdfs_dir = f"/hdfs-data/{country}/{city}"
        hdfs_file = f"{hdfs_dir}/alerts.json"
        
        # Vérifier si le répertoire existe, sinon le créer
        try:
            client.status(hdfs_dir)
        except:
            # Créer le répertoire
            client.makedirs(hdfs_dir)
        
        # Lire le contenu existant ou initialiser
        try:
            with client.read(hdfs_file) as reader:
                existing_data = json.loads(reader.read().decode('utf-8'))
                if not isinstance(existing_data, list):
                    existing_data = [existing_data]
        except:
            existing_data = []
        
        # Ajouter les nouvelles données
        existing_data.append(data)
        
        # Sauvegarder
        with client.write(hdfs_file, overwrite=True) as writer:
            writer.write(json.dumps(existing_data, indent=2).encode('utf-8'))
        
        return True
        
    except Exception as e:
        print(f"✗ Erreur HDFS: {e}")
        return False

def consume_and_store_alerts():
    """
    Consomme le flux weather_transformed et sauvegarde dans HDFS
    """
    try:
        consumer = KafkaConsumer(
            'weather_transformed',
            bootstrap_servers=['kafka:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='weather-hdfs-consumer'
        )
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Consommateur HDFS connecté")
        print("Sauvegarde des alertes dans HDFS...\n")
        
        counter = 0
        
        for message in consumer:
            try:
                data = message.value
                
                # Extraire ville et pays (si disponibles)
                city = data.get('city', 'unknown')
                country = data.get('country', 'unknown')
                
                # Sauvegarder dans HDFS
                if save_to_hdfs(country, city, data):
                    counter += 1
                    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    print(f"[{timestamp}] Alerte #{counter} sauvegardée")
                    print(f"  Lieu: {city}, {country}")
                    print(f"  Chemin: /hdfs-data/{country}/{city}/alerts.json")
                    print(f"  Alerte vent: {data.get('wind_alert_level')}, Alerte chaleur: {data.get('heat_alert_level')}\n")
                    
            except Exception as e:
                print(f"✗ Erreur traitement message: {e}\n")
                
    except KeyboardInterrupt:
        print(f"\n\nConsommateur arrêté. {counter} alertes sauvegardées.")
    except Exception as e:
        print(f"✗ Erreur: {e}")
    finally:
        consumer.close()

if __name__ == '__main__':
    # Vérifier que HDFS est accessible
    try:
        from hdfs import InsecureClient
        client = InsecureClient('http://localhost:9870', user='root')
        print("✓ Connexion HDFS établie\n")
    except Exception as e:
        print(f"✗ Impossible de se connecter à HDFS: {e}")
        print("Assurez-vous que HDFS est démarré (namenode:9870)\n")
        sys.exit(1)
    
    consume_and_store_alerts()
