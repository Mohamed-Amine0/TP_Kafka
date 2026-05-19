#!/usr/bin/env python3
"""
Exercice 12: Validation et enrichissement des profils saisonniers
Vérifie la complétude, les valeurs réalistes et ajoute des statistiques de dispersion
"""

from hdfs import InsecureClient
import json
from datetime import datetime
import numpy as np

def validate_and_enrich_profiles():
    \"\"\"
    Valide et enrichit les profils saisonniers
    Vérifie:
    - Complétude (12 mois)
    - Réalisme des valeurs
    - Ajoute: écart-type, min, max, médiane, quantiles
    \"\"\"
    
    try:
        client = InsecureClient('http://localhost:9870', user='root')
        
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Validation et enrichissement des profils...\n")
        
        profiles_by_location = {}
        
        # Charger tous les profils
        try:
            for country_path in client.list_dir('/hdfs-data'):
                country = country_path.split('/')[-1]
                
                for city_path in client.list_dir(f'/hdfs-data/{country}'):
                    city = city_path.split('/')[-1]
                    location_key = f"{city}_{country}"
                    profiles_by_location[location_key] = {"country": country, "city": city, "months": {}}
                    
                    profile_dir = f'/hdfs-data/{country}/{city}/seasonal_profile'
                    
                    try:
                        for file_path in client.list_dir(profile_dir):
                            if file_path.endswith('.json'):
                                try:
                                    with client.read(f"{profile_dir}/{file_path}") as reader:
                                        profile = json.loads(reader.read().decode('utf-8'))
                                        month_num = profile['month']
                                        profiles_by_location[location_key]['months'][month_num] = profile
                                except:
                                    pass
                    except:
                        pass
        except Exception as e:
            print(f"Erreur lors de la lecture des profils: {e}")
        
        # Valider et enrichir
        for location_key, location_data in profiles_by_location.items():
            country = location_data['country']
            city = location_data['city']
            months = location_data['months']
            
            # Vérification de complétude
            if len(months) != 12:
                print(f"⚠ {city}, {country}: Profil INCOMPLET ({len(months)}/12 mois)")
                for i in range(1, 13):
                    if i not in months:
                        print(f"    Mois manquant: {i}")
                continue
            
            # Collecte des valeurs
            temps = [m.get('avg_temperature', 0) for m in months.values()]
            vents = [m.get('avg_windspeed', 0) for m in months.values()]
            precips = [m.get('avg_precipitation', 0) for m in months.values()]
            
            # Vérification des valeurs réalistes
            is_valid = True
            issues = []
            
            for month_num, profile in months.items():
                temp = profile.get('avg_temperature', 0)
                wind = profile.get('avg_windspeed', 0)
                
                if temp < -50 or temp > 60:
                    issues.append(f"Température irréaliste mois {month_num}: {temp}°C")
                    is_valid = False
                
                if wind < 0 or wind > 60:
                    issues.append(f"Vent irréaliste mois {month_num}: {wind} m/s")
                    is_valid = False
            
            if not is_valid:
                print(f"✗ {city}, {country}: Valeurs IRRÉALISTES")
                for issue in issues:
                    print(f"    {issue}")
                continue
            
            # Enrichissement
            print(f"✓ {city}, {country}: Profil VALIDE et enrichissement...")
            
            enriched_profiles = {}
            
            for month_num, profile in months.items():
                enriched = dict(profile)
                
                # Ajouter écart-type, min, max (basés sur la dispersion climatique)
                month_temps = [p.get('avg_temperature', 0) for p in months.values()]
                month_vents = [p.get('avg_windspeed', 0) for p in months.values()]
                
                enriched['temp_std'] = float(np.std(month_temps))
                enriched['wind_std'] = float(np.std(month_vents))
                enriched['temp_min_observed'] = float(np.min(month_temps))
                enriched['temp_max_observed'] = float(np.max(month_temps))
                enriched['wind_min_observed'] = float(np.min(month_vents))
                enriched['wind_max_observed'] = float(np.max(month_vents))
                
                # Médiane et quantiles
                temps_sorted = sorted(month_temps)
                vents_sorted = sorted(month_vents)
                
                enriched['temp_median'] = float(np.median(temps_sorted))
                enriched['temp_q25'] = float(np.percentile(temps_sorted, 25))
                enriched['temp_q75'] = float(np.percentile(temps_sorted, 75))
                enriched['wind_median'] = float(np.median(vents_sorted))
                enriched['wind_q25'] = float(np.percentile(vents_sorted, 25))
                enriched['wind_q75'] = float(np.percentile(vents_sorted, 75))
                
                enriched['enrichment_timestamp'] = datetime.now().isoformat()
                
                enriched_profiles[month_num] = enriched
            
            # Sauvegarder les profils enrichis
            hdfs_base_dir = f"/hdfs-data/{country}/{city}/seasonal_profile_enriched/2026"
            
            try:
                # Créer le répertoire
                try:
                    client.status(hdfs_base_dir)
                except:
                    client.makedirs(hdfs_base_dir)
                
                # Sauvegarder le profil complet
                hdfs_file = f"{hdfs_base_dir}/profile.json"
                with client.write(hdfs_file, overwrite=True) as writer:
                    writer.write(json.dumps(enriched_profiles, indent=2).encode('utf-8'))
                
                print(f"    Profil enrichi sauvegardé: {hdfs_file}\n")
                
            except Exception as e:
                print(f"    Erreur sauvegarde enrichi: {e}\n")
        
        print("✓ Validation et enrichissement des profils complétés")
        
    except Exception as e:
        print(f"✗ Erreur: {e}")

if __name__ == '__main__':
    try:
        import numpy
    except:
        print("Installation de numpy...")
        import subprocess
        import sys
        subprocess.check_call([sys.executable, "-m", "pip", "install", "numpy"])
    
    validate_and_enrich_profiles()
