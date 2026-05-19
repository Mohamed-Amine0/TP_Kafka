# GUIDE COMPLET DE TESTS - Exercices 1 à 7

## 🚀 DÉMARRAGE RAPIDE

### Étape 1 : Vérifier que les services Docker sont arrêtés
```powershell
docker compose down
```

### Étape 2 : Lancer les services
```powershell
docker compose up -d
```

### Étape 3 : Attendre 20-30 secondes

Kafka doit être complètement démarré avant de lancer les tests.

```powershell
Start-Sleep -Seconds 30 ; docker compose ps
```

Vous devez voir tous les services en "Up", notamment **kafka** avec le port **9092**.

---

## ✅ TESTS DES EXERCICES 1-7

### EXERCICE 1 & 2 : Test Producteur/Consommateur Simple

**Terminal 1 - Démarrer le producteur:**
```powershell
cd work
c:/python313/python.exe test_01_producer_simple.py
```

Résultat attendu:
```
[2026-05-19 12:55:30] Envoi d'un message au topic 'weather_stream'...
✓ Message envoyé avec succès
  Topic: weather_stream
  Partition: 0
  Offset: 0
```

**Terminal 2 - Démarrer le consommateur:**
```powershell
cd work
c:/python313/python.exe test_02_consumer.py weather_stream
```

Résultat attendu:
```
[2026-05-19 12:55:35] Consommateur connecté au topic 'weather_stream'
En attente de messages...

[2026-05-19 12:55:40] weather_stream[0:0]
  Contenu: {
    "msg": "Hello Kafka"
  }
```

✓ **TEST RÉUSSI** : Si vous voyez le message du producteur dans le consommateur

---

### EXERCICE 3 : Test Producteur Météo (API Open-Meteo)

**Terminal 3 - Producteur météo:**
```powershell
cd work
c:/python313/python.exe test_03_producer_weather.py 48.8566 2.3522 5  # Paris, intervalle 5s
```

Résultat attendu:
```
[2026-05-19 12:56:00] Producteur météo démarré
Coordonnées: 48.8566, 2.3522
Intervalle: 5s

[2026-05-19 12:56:05] Message 1 envoyé
  Temp: 15.2°C | Vent: 4.5 m/s
  Offset: 1

[2026-05-19 12:56:10] Message 2 envoyé
  Temp: 15.3°C | Vent: 4.6 m/s
  Offset: 2
```

✓ **TEST RÉUSSI** : Si vous voyez les messages de température et vent envoyés

---

### EXERCICE 4 : Test Transformation Spark

**Prérequis** : Avoir le producteur de l'exercice 3 en cours d'exécution

**Terminal 4 - Spark Transformation:**
```powershell
spark-submit 04_spark_transformation.py
```

Résultat attendu:
```
[Spark Streaming] Traitement des données weather_stream active...
Production vers le topic: weather_transformed
Niveaux d'alerte vent: level_0 (<10 m/s), level_1 (10-20 m/s), level_2 (>20 m/s)
Niveaux d'alerte chaleur: level_0 (<25°C), level_1 (25-35°C), level_2 (>35°C)
```

Le script s'exécute en continu et transforme les messages.

✓ **TEST RÉUSSI** : Si le script démarre sans erreur

---

### EXERCICE 5 : Test Agrégats Spark

**Prérequis** : Avoir l'exercice 4 en cours d'exécution

**Terminal 5 - Spark Aggregates:**
```powershell
spark-submit 05_spark_aggregates.py
```

Résultat attendu:
```
[Spark Aggregates] Fenêtre glissante: 5 minutes, Slide: 1 minute
Calcul des agrégats: Nombre d'alertes, Moyenne/Min/Max température et vent
```

Le script affiche des statistiques toutes les minutes.

✓ **TEST RÉUSSI** : Si le script démarre et affiche des agrégats

---

### EXERCICE 6 : Test Producteur par Localisation

**Terminal 6 - Producteur Paris:**
```powershell
cd work
c:/python313/python.exe test_06_producer_location.py Paris France 10
```

Résultat attendu:
```
[2026-05-19 12:57:00] Géocodage de Paris, France...
✓ Coordonnées trouvées: 48.8566, 2.3522

Producteur météo démarré pour Paris, France
Intervalle: 10s

[2026-05-19 12:57:05] Message 1
  Lieu: Paris, France
  Temp: 14.5°C | Vent: 3.2 m/s
  Offset: 15
```

**Optionnel - Un autre producteur:**
```powershell
c:/python313/python.exe test_06_producer_location.py London "United Kingdom" 10
```

✓ **TEST RÉUSSI** : Si le géocodage réussit et les données sont envoyées

---

### EXERCICE 7 : Test Consommateur HDFS

**Prérequis** : Avoir l'exercice 4 en cours d'exécution

**Terminal 7 - Consommateur HDFS:**
```powershell
cd work
c:/python313/python.exe test_07_consumer_hdfs.py
```

Résultat attendu:
```
[2026-05-19 12:58:00] Consommateur connecté
Consommation du topic 'weather_transformed'...
Note: Les données seraient sauvegardées dans HDFS

[2026-05-19 12:58:05] Alerte #1
  Lieu: Paris, France
  Température: 15.2°C
  Vent: 4.5 m/s
  Alerte vent: level_0
  Alerte chaleur: level_0
```

✓ **TEST RÉUSSI** : Si le consommateur reçoit les données transformées

---

## 📋 RÉSUMÉ DES CONNEXIONS

### Architecture Kafka

```
Exercice 1 (Producteur Simple)
   ↓
Topic: weather_stream
   ↓
├→ Exercice 2 (Consommateur)
├→ Exercice 3 (Producteur Météo)
├→ Exercice 4 (Spark Transform) → weather_transformed
│                                    ↓
│                              ├→ Exercice 5 (Spark Aggregates)
│                              ├→ Exercice 7 (Consumer HDFS)
│
└→ Exercice 6 (Producteur Localisation)
```

---

## 🔧 DÉPANNAGE

### Erreur: "NoBrokersAvailable"
**Cause** : Kafka n'est pas encore prêt
**Solution** : Attendre 30-60 secondes supplémentaires et réessayer

### Erreur: "Connection refused"
**Cause** : Les services ne sont pas lancés
**Solution** : 
```powershell
docker compose ps  # Vérifier que kafka est "Up"
docker compose restart kafka
```

### Erreur: "Topic not found"
**Cause** : Le topic n'a pas encore été créé
**Solution** : Lancer d'abord l'exercice 1 pour créer le topic

### Kafka démarre mais puis arrête
**Cause** : Configuration incorrecte
**Solution** :
```powershell
docker logs kafka 2>&1 | Select-Object -Last 20
# Vérifier les erreurs
```

---

## 📊 RÉSULTATS ATTENDUS

| Exercice | Fonction | Status |
|----------|----------|--------|
| 1 | Producteur simple | ✓ Message envoyé |
| 2 | Consommateur | ✓ Message reçu |
| 3 | Producteur météo | ✓ Données API intégrées |
| 4 | Spark Transform | ✓ Alertes créées |
| 5 | Spark Aggregates | ✓ Statistiques calculées |
| 6 | Géocodage | ✓ Localisation trouvée |
| 7 | Consumer HDFS | ✓ Données lues |

---

## 📝 NOTES IMPORTANTES

1. **Kafka doit être complètement démarré** avant de lancer les tests
   - Attendre au moins 20-30 secondes après `docker compose up -d`

2. **Chaque exercice peut s'exécuter indépendamment**
   - Mais les exercices 4-5 et 7 dépendent des exercices précédents

3. **Les tests utilisent `localhost:9092`** pour la connexion depuis le HOST Windows
   - Les conteneurs Docker utilisent `kafka:9092` (résolution DNS interne)

4. **Spark nécessite le package Kafka**
   - Déjà configuré dans le docker-compose (PYSPARK_SUBMIT_ARGS)

5. **Les données sont en temps réel**
   - Les producteurs continuent à envoyer des données jusqu'à Ctrl+C

---

## 🎯 PROCHAINES ÉTAPES

Une fois les tests 1-7 réussis, vous pouvez procéder aux exercices 8-13:
- Exercice 8: Visualisation (Python + pandas)
- Exercice 9: Données historiques (10 ans)
- Exercice 10: Records climatiques
- Exercice 11: Profils saisonniers
- Exercice 12: Enrichissement des profils
- Exercice 13: Détection d'anomalies

