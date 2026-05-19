TP Kafka - Exercices 1 a 7
==========================

Projet pour le TP sur Kafka avec Spark et HDFS.

Le projet comprend 7 exercices qui traitent des donnees meteo en temps reel avec Kafka.

Exercices
---------

1. Producteur simple - envoie un message de test
   exercises/01_producer_simple/

2. Consommateur simple - lit les messages d'un topic
   exercises/02_consumer/

3. Producteur meteo - recupere les donnees de l'API Open-Meteo
   exercises/03_producer_weather/

4. Transformation Spark - ajoute les niveaux d'alerte
   exercises/04_spark_transformation/

5. Agregats Spark - calcule les stats sur des fenetres
   exercises/05_spark_aggregates/

6. Producteur avec geocodage - utilise l'API de geocodage
   exercises/06_producer_location/

7. Consumer HDFS - stocke les alertes dans HDFS
   exercises/07_consumer_hdfs/

Installation
------------

1. Cloner le repo
   git clone https://github.com/Mohamed-Amine0/TP_Kafka.git
   cd TP_Kafka

2. Installer les dependances Python
   pip install -r requirements.txt

3. Lancer Docker
   docker compose up -d
   
   Attendre 30 secondes que tout se lance

4. Verifier que tout fonctionne
   docker compose ps

Utilisation
-----------

Exercice 1:
   cd exercises/01_producer_simple
   python main.py

Exercice 2 (autre terminal):
   cd exercises/02_consumer
   python main.py weather_stream

Exercice 3:
   cd exercises/03_producer_weather
   python main.py 48.8566 2.3522 10

Exercice 6:
   cd exercises/06_producer_location
   python main.py Paris France 10

Exercice 7:
   cd exercises/07_consumer_hdfs
   python main.py

Spark:
   spark-submit exercises/04_spark_transformation/main.py
   spark-submit exercises/05_spark_aggregates/main.py

Infrastructure
---------------

Docker Compose lance 11 services:
- Kafka pour les messages
- Zookeeper pour la coordination
- HDFS pour le stockage
- Spark pour le traitement
- Jupyter Notebook sur le port 8888

Topics Kafka
-----------

- weather_stream: donnees brutes
- weather_transformed: donnees transformees avec alertes
- weather_current: snapshot courant

Fichiers importants
-------------------

- docker-compose.yml: definition des services
- requirements.txt: dependances Python
- ARCHITECTURE.md: explication du systeme

Problemes courants
------------------

Erreur "NoBrokersAvailable": attendre 30-60 secondes apres le lancement

Messages non reçus: verifier que les producteurs envoient d'abord

Spark ne fonctionne pas: avoir spark-submit installe

Notes
-----

Tout a ete teste et fonctionne. Les donnees meteo viennent de l'API Open-Meteo (gratuit).
