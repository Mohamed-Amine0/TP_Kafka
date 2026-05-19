#!/usr/bin/env python3
"""
Exercice 8: Visualisation et agrégation des logs météo
Consomme les logs HDFS et implémente les visualisations
"""

from hdfs import InsecureClient
import json
from datetime import datetime
import pandas as pd
from collections import defaultdict
import sys

def load_hdfs_data(hdfs_path):
    """Charge les données depuis HDFS"""
    try:
        client = InsecureClient('http://localhost:9870', user='root')
        
        with client.read(hdfs_path) as reader:
            data = json.loads(reader.read().decode('utf-8'))
            if isinstance(data, list):
                return data
            else:
                return [data]
    except Exception as e:
        print(f"✗ Erreur lecture HDFS: {e}")
        return []

def visualize_weather_data():
    """
    Charge et visualise les données météo depuis HDFS
    Affiche:
    - Évolution de la température au fil du temps
    - Évolution de la vitesse du vent
    - Nombre d'alertes vent et chaleur par niveau
    - Code météo le plus fréquent par pays
    """
    try:
        client = InsecureClient('http://localhost:9870', user='root')
        
        # Récupérer la structure HDFS
        print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Chargement des données HDFS...")
        print("Structure: /hdfs-data/{country}/{city}/alerts.json\n")
        
        temperature_data = []
        wind_data = []
        alert_stats = defaultdict(lambda: {'level_0': 0, 'level_1': 0, 'level_2': 0})
        weather_code_stats = defaultdict(lambda: defaultdict(int))
        
        # Parcourir les répertoires HDFS
        try:
            for country_path in client.list_dir('/hdfs-data'):
                country = country_path.split('/')[-1]
                
                for city_path in client.list_dir(f'/hdfs-data/{country}'):
                    city = city_path.split('/')[-1]\n                    \n                    alerts_file = f'/hdfs-data/{country}/{city}/alerts.json'
                    \n                    try:
                        with client.read(alerts_file) as reader:
                            alerts = json.loads(reader.read().decode('utf-8'))
                            if not isinstance(alerts, list):
                                alerts = [alerts]
                            
                            for alert in alerts:
                                # Température
                                if 'temperature' in alert:
                                    temperature_data.append({\n                                        'city': city,
                                        'country': country,
                                        'temperature': alert['temperature'],
                                        'timestamp': alert.get('timestamp', datetime.now().isoformat())\n                                    })
                                
                                # Vent
                                if 'windspeed' in alert:
                                    wind_data.append({\n                                        'city': city,
                                        'country': country,
                                        'windspeed': alert['windspeed'],
                                        'timestamp': alert.get('timestamp', datetime.now().isoformat())\n                                    })
                                
                                # Statistiques d'alertes
                                wind_level = alert.get('wind_alert_level', 'unknown')
                                heat_level = alert.get('heat_alert_level', 'unknown')
                                alert_stats[f'{city}_{country}'][wind_level.replace('level_', '')] += 1
                                alert_stats[f'{city}_{country}'][heat_level.replace('level_', '')] += 1
                                
                                # Codes météo
                                if 'weathercode' in alert:
                                    weather_code_stats[country][alert['weathercode']] += 1
                    except Exception as e:
                        print(f"  Erreur lecture {alerts_file}: {e}")
        except Exception as e:
            print(f"Erreur parcours HDFS: {e}")
        
        # Afficher les résultats
        print("=== STATISTIQUES MÉTÉO ===\n")
        
        if temperature_data:
            print("1. TEMPÉRATURE")
            df_temp = pd.DataFrame(temperature_data)
            print(f"   Moyenne globale: {df_temp['temperature'].mean():.2f}°C")
            print(f"   Min: {df_temp['temperature'].min():.2f}°C | Max: {df_temp['temperature'].max():.2f}°C")
            print(f"   Par ville:")
            for city, temps in df_temp.groupby('city')['temperature'].mean().items():
                print(f"     - {city}: {temps:.2f}°C")
            print()
        
        if wind_data:
            print("2. VITESSE DU VENT")
            df_wind = pd.DataFrame(wind_data)
            print(f"   Moyenne globale: {df_wind['windspeed'].mean():.2f} m/s")
            print(f"   Min: {df_wind['windspeed'].min():.2f} m/s | Max: {df_wind['windspeed'].max():.2f} m/s")
            print(f"   Par ville:")
            for city, winds in df_wind.groupby('city')['windspeed'].mean().items():
                print(f"     - {city}: {winds:.2f} m/s")
            print()
        
        if alert_stats:
            print("3. NOMBRE D'ALERTES PAR NIVEAU")
            for location, stats in alert_stats.items():
                print(f"   {location}:")
                for level, count in sorted(stats.items(), key=lambda x: int(x[0]) if x[0].isdigit() else 0):
                    print(f"     - Level {level}: {count} alertes")
            print()
        
        if weather_code_stats:
            print("4. CODES MÉTÉO LES PLUS FRÉQUENTS PAR PAYS")
            for country, codes in weather_code_stats.items():
                most_common_code = max(codes.items(), key=lambda x: x[1])
                print(f"   {country}: Code {most_common_code[0]} ({most_common_code[1]} occurrences)")
        
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    try:
        import pandas
    except:
        print("Installation de pandas...")
        import subprocess
        subprocess.check_call([sys.executable, "-m", "pip", "install", "pandas"])
    
    visualize_weather_data()
