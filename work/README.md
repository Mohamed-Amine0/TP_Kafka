Kafka Weather Analytics TP - Guide d'Exécution

=== ARCHITECTURE ===

Ce projet implémente un pipeline complet d'analytics météo avec:
- Kafka pour la streaming de données
- Spark pour le traitement temps réel et batch
- HDFS pour le stockage persistant
- Hadoop/Yarn pour l'orchestration

Topics Kafka utilisés:
  • weather_stream: Données météo brutes (producteurs)
  • weather_transformed: Données transformées avec alertes
  • weather_history: Données historiques (10 ans)
  • weather_records: Records climatiques détectés
  • weather_anomalies: Anomalies détectées

Répertoires HDFS:
  /hdfs-data/{country}/{city}/
    ├── alerts.json
    ├── weather_history_raw
    ├── seasonal_profile/
    ├── seasonal_profile_enriched/2026/
    └── anomalies/{year}/{month}/

=== PRÉ-REQUIS ===

Services Docker en cours d'exécution:
  • Kafka + Zookeeper
  • HDFS (namenode, datanode)
  • Yarn (resourcemanager, nodemanager)
  • Spark Master
  • Jupyter Notebook

Vérifier:
  docker compose ps

=== EXERCICES ===

1. EXERCICE 1 - Producteur simple
   Crée le topic weather_stream et envoie un message de test

   $ python3 01_producer_simple.py
   
   Résultat: Message "Hello Kafka" envoyé au topic weather_stream

---

2. EXERCICE 2 - Consommateur Kafka
   Lit et affiche les messages d'un topic en temps réel

   $ python3 02_consumer.py weather_stream
   
   Usage: python3 02_consumer.py <topic_name>
   Exemple: python3 02_consumer.py weather_transformed

---

3. EXERCICE 3 - Producteur météo
   Interroge l'API Open-Meteo et envoie les données dans Kafka
   
   Valeurs par défaut: Paris (48.8566°N, 2.3522°E), intervalle 10s

   $ python3 03_producer_weather.py [latitude] [longitude] [interval] [count]
   $ python3 03_producer_weather.py 48.8566 2.3522 10   # Paris, 10s
   $ python3 03_producer_weather.py 51.5074 -0.1278 5 100  # Londres, 5s, 100 messages

   Envoie dans: weather_stream

---

4. EXERCICE 4 - Transformation Spark
   Traite le flux weather_stream en temps réel
   Ajoute les alertes de vent et chaleur

   $ spark-submit 04_spark_transformation.py

   Alertes vent: level_0 (<10), level_1 (10-20), level_2 (>20) m/s
   Alertes chaleur: level_0 (<25), level_1 (25-35), level_2 (>35) °C
   
   Produit dans: weather_transformed

---

5. EXERCICE 5 - Agrégats en temps réel
   Calcule des fenêtres glissantes (5 min) sur weather_transformed
   Statistiques: count alertes, moyenne/min/max température et vent

   $ spark-submit 05_spark_aggregates.py

---

6. EXERCICE 6 - Producteur avec localisation
   Producteur amélioré qui géocode la ville/pays

   $ python3 06_producer_location.py <city> <country> [interval] [count]
   $ python3 06_producer_location.py Paris France 10
   $ python3 06_producer_location.py "New York" "United States" 5 50

   Les messages incluent: city, country, latitude, longitude
   Envoie dans: weather_stream

---

7. EXERCICE 7 - Stockage HDFS
   Consomme weather_transformed et sauvegarde dans HDFS

   $ python3 07_consumer_hdfs.py

   Structure HDFS créée:
   /hdfs-data/{country}/{city}/alerts.json

---

8. EXERCICE 8 - Visualisation
   Charge et affiche les statistiques des données HDFS

   $ python3 08_visualization.py

   Affiche:
   - Température moyenne par ville
   - Vitesse vent moyenne par ville
   - Compte d'alertes par niveau
   - Codes météo les plus fréquents

---

9. EXERCICE 9 - Données historiques
   Télécharge 10 ans de données météo via l'API archive

   $ python3 09_historical_data.py <lat> <lon> <city> <country>
   $ python3 09_historical_data.py 48.8566 2.3522 Paris France

   Sauvegarde:
   - Kafka topic: weather_history
   - HDFS: /hdfs-data/{country}/{city}/weather_history_raw

---

10. EXERCICE 10 - Records climatiques
    Détecte les records sur 10 ans d'historique

    $ spark-submit 10_climate_records.py

    Records détectés:
    - Jour le plus chaud/froid
    - Rafale de vent la plus forte
    - Période la plus pluvieuse

    Produit dans: weather_records
    Sauvegarde: /hdfs-data/{country}/{city}/weather_records

---

11. EXERCICE 11 - Profils saisonniers
    Calcule les profils climatiques mensuels

    $ spark-submit 11_seasonal_profiles.py

    Profils par mois:
    - Température moyenne
    - Vitesse vent moyenne
    - Probabilité d'alerte

    Sauvegarde: /hdfs-data/{country}/{city}/seasonal_profile/

---

12. EXERCICE 12 - Enrichissement profils
    Valide et enrichit les profils saisonniers

    $ python3 12_profile_enrichment.py

    Validations:
    - Complétude (12 mois)
    - Valeurs réalistes (temp -50 à +60°C, vent 0 à 60 m/s)

    Enrichissements:
    - Écart-type (std)
    - Min/Max observés
    - Médiane et quantiles (Q25, Q75)

    Sauvegarde: /hdfs-data/{country}/{city}/seasonal_profile_enriched/2026/

---

13. EXERCICE 13 - Détection d'anomalies
    Joint flux temps réel (Speed) avec profils historiques (Batch)

    $ spark-submit 13_anomaly_detection.py

    Jointure sur: (country, city, month)

    Seuils d'anomalie:
    - Température: ±5°C de la moyenne saisonnière
    - Vent: > 2 écarts-types de la moyenne

    Produit dans: weather_anomalies
    Sauvegarde: /hdfs-data/{country}/{city}/anomalies/{year}/{month}/

---

=== FLUX D'EXÉCUTION RECOMMANDÉ ===

Étape 1: Démarrage (déjà fait)
  ✓ docker compose up -d
  ✓ Vérifier les services: docker compose ps

Étape 2: Tests basiques
  Terminal 1: python3 01_producer_simple.py
  Terminal 2: python3 02_consumer.py weather_stream

Étape 3: Producteur météo
  Terminal 1: python3 03_producer_weather.py 48.8566 2.3522 5
  Terminal 2: python3 02_consumer.py weather_stream

Étape 4: Transformation Spark (Tmux/2e terminal)
  spark-submit 04_spark_transformation.py

Étape 5: Consommateur HDFS (3e terminal)
  python3 07_consumer_hdfs.py

Étape 6: Producteur par localisation (4e terminal)
  python3 06_producer_location.py Paris France 10 50
  python3 06_producer_location.py "London" "United Kingdom" 10 50

Étape 7: Données historiques
  python3 09_historical_data.py 48.8566 2.3522 Paris France
  python3 09_historical_data.py 51.5074 -0.1278 London "United Kingdom"

Étape 8: Profils saisonniers
  spark-submit 11_seasonal_profiles.py

Étape 9: Enrichissement
  python3 12_profile_enrichment.py

Étape 10: Records climatiques
  spark-submit 10_climate_records.py

Étape 11: Détection d'anomalies
  spark-submit 13_anomaly_detection.py

Étape 12: Visualisations
  python3 08_visualization.py

---

=== DÉPANNAGE ===

Port déjà utilisé:
  docker ps
  docker kill <container_id>
  docker compose up -d

HDFS non accessible:
  docker exec namenode hdfs dfs -ls /
  docker logs namenode

Kafka non accessible:
  docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

Erreur Spark:
  spark-submit --conf spark.driver.memory=2g script.py

Vérifier les logs:
  docker compose logs -f <service>

---

=== NOTES ===

- Les données historiques prennent du temps à télécharger (API open-meteo)
- Les profils saisonniers necessitent les données historiques
- Les anomalies necessitent les profils saisonniers enrichis
- Les fichiers HDFS peuvent être volumineux - laisser du temps pour le traitement

