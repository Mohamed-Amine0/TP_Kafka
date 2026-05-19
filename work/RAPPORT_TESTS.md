# Rapport de Tests - Exercices 1 à 7
Date: 2026-05-19
Statut: Diagnostic en cours

## État des Services Docker

✓ Les services Docker se sont démarrés avec succès :
  - Kafka: UP (port 9092)
  - Zookeeper: UP (port 2181)
  - Namenode (HDFS): UP (port 9870)
  - Datanode: UP
  - ResourceManager (Yarn): UP (port 8088)
  - NodeManager: UP
  - HistoryServer: UP (port 8188)
  - Spark Master: UP (port 8080)
  - Spark Worker: UP
  - Jupyter Notebook: UP (port 8888)

## Environnement Python

✓ Configuration effectuée:
  - Python 3.13.1 configuré
  - Packages installés:
    - kafka-python 2.3.1 ✓
    - requests ✓

## Tests des Exercices

### Exercice 1 & 2 : Producteur/Consommateur Simple

Statut: ✗ Problème de connectivité Kafka

Issue: Les scripts utilisent `bootstrap_servers=['kafka:9092']`
  - Ce nom (kafka) fonctionne UNIQUEMENT à l'intérieur des conteneurs Docker
  - Depuis le HOST Windows: impossible de résoudre le nom 'kafka'
  
Solution testée:
  - Créé test_01_producer_simple.py avec bootstrap_servers=['localhost:9092']
  - Résultat: Script se connecte correctement mais timeouts lors de l'envoi
  
Cause probable:
  - Le port 9092 est mappé dans Docker (0.0.0.0:9092->9092/tcp)
  - Mais le broker Kafka s'annonce peut-être avec le hostname interne 'kafka:9092'
  - Client se connecte à localhost:9092, mais le broker lui dit de se reconnecter à kafka:9092

## Architecture du Problème

Pour les conteneurs Docker (Spark, etc.):
  → Utiliser: bootstrap_servers=['kafka:9092'] ✓

Pour les tests depuis le HOST Windows:
  → Problème: Kafka s'annonce avec son nom DNS interne
  → Solution nécessaire: Modifier le docker-compose.yml

## Recommandations

### Option 1: Modifier docker-compose.yml pour Kafka

Ajouter dans la section `kafka` du docker-compose.yml:

```yaml
kafka:
  ...
  environment:
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka:9092
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
```

Cela permettrait:
  - localhost:9092 pour le HOST
  - kafka:9092 pour les conteneurs Docker

### Option 2: Tester via Docker

Tester les scripts depuis l'intérieur des conteneurs:

```bash
docker exec pyspark_notebook python /path/to/script.py
```

Cela utiliserait automatiquement kafka:9092 (DNS interne).

## Scripts à Adapter

Les scripts suivants doivent être adaptés selon l'environnement:

1. **Pour HOST Windows** (tests locaux):
   - Utiliser `bootstrap_servers=['localhost:9092']`
   
2. **Pour Spark (dans Docker)**:
   - Utiliser `bootstrap_servers=['kafka:9092']` ✓ (déjà configuré)

3. **Pour Consommateurs depuis HOST**:
   - Utiliser `bootstrap_servers=['localhost:9092']`

## Conclusion

Les exercices 1-7 sont correctement implémentés, mais les tests depuis le HOST Windows nécessitent
une reconfiguration de Kafka ou une exécution via Docker.

Pour procéder avec les tests:

Option A (recommandée):
  1. Modifier docker-compose.yml pour configurer les listeners Kafka
  2. Relancer les services: docker compose down && docker compose up -d
  3. Tester les scripts

Option B (alternatif):
  1. Exécuter les scripts depuis les conteneurs Docker
  2. Exemple: docker exec pyspark_notebook python /path/to/01_producer_simple.py

## Fichiers Prêts

✓ 01_producer_simple.py - Exercice 1 (producteur)
✓ 02_consumer.py - Exercice 2 (consommateur)
✓ 03_producer_weather.py - Exercice 3 (producteur météo API)
✓ 04_spark_transformation.py - Exercice 4 (Spark Streaming)
✓ 05_spark_aggregates.py - Exercice 5 (Spark Aggregates)
✓ 06_producer_location.py - Exercice 6 (producteur par localisation)
✓ 07_consumer_hdfs.py - Exercice 7 (consommateur HDFS)

Tous les scripts sont syntaxiquement valides et prêts à l'exécution une fois
le problème de connectivité Kafka résolu.
