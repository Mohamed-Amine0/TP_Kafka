# 🚀 COMMANDES RAPIDES - TESTS EXERCICES 1-7

## ⚡ Démarrage Rapide

```powershell
# 1. Vérifier que Docker est lancé
docker compose ps

# 2. Si pas lancé, démarrer l'infrastructure
docker compose up -d

# 3. Attendre 30s que Kafka soit prêt
Start-Sleep -Seconds 30

# 4. Vérifier Kafka
docker compose ps
```

---

## 📋 TEST EXERCICE 1: Producteur Simple

```bash
cd work
python test_01_producer_simple.py
```

**Résultat attendu:**
```
✓ Message envoyé avec succès
  Topic: weather_stream
  Partition: 0
  Offset: X
```

---

## 📋 TEST EXERCICE 2: Consommateur Simple

**Dans un autre terminal:**
```bash
cd work
python test_02_consumer_v2.py weather_stream
```

**Résultat attendu:**
```
✓ Consommateur connecté au topic 'weather_stream'
En attente de messages... (Ctrl+C pour arrêter)

[TIMESTAMP] Message #1
  Topic: weather_stream[Partition: 0, Offset: 0]
    msg: Hello Kafka
```

---

## 📋 TEST EXERCICE 3: Producteur Météo

```bash
cd work
python test_03_producer_weather.py 48.8566 2.3522 5 3
```

**Format:** `python test_03_producer_weather.py <latitude> <longitude> <intervalle_sec> <nombre_messages>`

**Paramètres courants:**
- Paris: `48.8566 2.3522`
- London: `51.5074 -0.1278`
- Tokyo: `35.6762 139.6503`

**Résultat attendu:**
```
[TIMESTAMP] Producteur météo démarré
Coordonnées: 48.8566, 2.3522
Intervalle: 5s

[TIMESTAMP] Message 1 envoyé
  Temp: 15.2°C | Vent: 14.2 m/s
  Offset: 3
```

---

## 📋 TEST EXERCICE 6: Producteur avec Géocodage

```bash
cd work
python test_06_producer_location.py Paris France 5 3
```

**Format:** `python test_06_producer_location.py <city> <country> <intervalle_sec> <nombre_messages>`

**Exemples:**
```bash
python test_06_producer_location.py Paris France 5 3
python test_06_producer_location.py London "United Kingdom" 5 3
python test_06_producer_location.py Tokyo Japan 5 3
python test_06_producer_location.py "New York" "United States" 5 3
```

**Résultat attendu:**
```
[TIMESTAMP] Géocodage de Paris, France...
✓ Coordonnées trouvées: 48.85341, 2.3488

Producteur météo démarré pour Paris, France
Intervalle: 5s

[TIMESTAMP] Message 1
  Lieu: Paris, France
  Temp: 15.0°C | Vent: 13.6 m/s
  Offset: 9
```

---

## 📋 TEST EXERCICE 7: Consumer HDFS

```bash
cd work
python test_07_consumer_hdfs.py
```

**Résultat attendu:**
```
[TIMESTAMP] Consommateur connecté
Consommation du topic 'weather_transformed'...
Note: Les données seraient sauvegardées dans HDFS

[TIMESTAMP] Alerte #1
  Lieu: Paris, France
  Température: 15.0°C
  Vent: 13.6 m/s
  Alerte vent: level_0
  Alerte chaleur: level_0
```

---

## 📋 TEST EXERCICES 4 & 5: Spark Streaming

### ⚠️ Prérequis

Spark doit être installé sur le HOST. Vérifiez:
```bash
spark-submit --version
```

Si non installé, utilisez les alternatives ci-dessous.

### Option A: Spark Submit depuis HOST

```bash
cd work

# Terminal 1: Producteur
python test_03_producer_weather.py 48.8566 2.3522 10

# Terminal 2: Spark Transformation
spark-submit 04_spark_transformation.py

# Terminal 3: Spark Aggregates
spark-submit 05_spark_aggregates.py
```

### Option B: Via Docker (si Spark non disponible sur HOST)

```bash
# Installer PySpark dans le conteneur
docker exec pyspark_notebook pip install pyspark -q

# Exécuter les scripts
docker exec pyspark_notebook python /home/jovyan/work/04_spark_transformation.py
docker exec pyspark_notebook python /home/jovyan/work/05_spark_aggregates.py
```

---

## 🔄 PIPELINE COMPLET (Tous les Exercices)

```bash
cd work

# Terminal 1: Producteur météo continu
python test_03_producer_weather.py 48.8566 2.3522 10

# Terminal 2: Producteur géocodé (après 30s)
python test_06_producer_location.py Paris France 10 100

# Terminal 3: Consommateur weather_stream
python test_02_consumer_v2.py weather_stream

# Terminal 4: Spark Transformation
spark-submit 04_spark_transformation.py

# Terminal 5: Spark Aggregates (après 10s)
spark-submit 05_spark_aggregates.py

# Terminal 6: Consumer HDFS
python test_07_consumer_hdfs.py

# Terminal 7: Consommateur weather_transformed (vérification)
python test_02_consumer_v2.py weather_transformed
```

---

## 🛠️ UTILITAIRES

### Vérifier les Topics Kafka

```bash
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Vérifier les messages d'un topic

```bash
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic weather_stream \
  --from-beginning \
  --max-messages 5
```

### Réinitialiser un groupe de consommateurs

```bash
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group weather-consumer-group \
  --reset-offsets \
  --to-earliest \
  --execute
```

### Vérifier les logs de Kafka

```bash
docker logs kafka 2>&1 | Select-Object -Last 50
```

### Arrêter et redémarrer l'infrastructure

```bash
docker compose down
docker compose up -d
Start-Sleep -Seconds 30
```

---

## ✅ CHECKLIST DE VÉRIFICATION

- [ ] Docker compose up -d lancé
- [ ] Attendre 30s
- [ ] docker compose ps montre 11 services
- [ ] Exercice 1: Producteur simple = OK
- [ ] Exercice 2: Consommateur reçoit = OK
- [ ] Exercice 3: Producteur météo = OK
- [ ] Exercice 6: Géocodage = OK
- [ ] Exercice 7: Consumer HDFS = OK
- [ ] Exercice 4-5: Spark (si spark-submit disponible) = OK

---

## 🆘 DÉPANNAGE

| Problème | Solution |
|----------|----------|
| "NoBrokersAvailable" | Attendre 30s supplémentaires |
| Consommateur n'affiche rien | Utiliser test_02_consumer_v2.py |
| Spark not found | Installer Spark ou utiliser docker exec |
| API Open-Meteo timeout | Vérifier connexion internet |
| Kafka container crashed | `docker logs kafka` pour voir erreur |

---

**TOUS LES TESTS SONT MAINTENANT PRÊTS À ÊTRE EXÉCUTÉS! ✅**

