# Projet Final Efrei - Streaming E-Commerce

Pipeline Kafka + Flink en Event Time avec detection d'anomalies:
- ingestion JSON depuis Kafka (`ecommerce-events`)
- timestamps explicites + watermarks
- fenetres temporelles de 1 minute par `user_id`
- alerte si `clicks > 50` dans la fenetre

## Structure
- `scripts/producer.py`: genere un flux continu d'evenements normaux
- `scripts/anomaly_simulator.py`: simule un comportement anormal
- `scripts/pipeline.py`: job PyFlink (Event Time, watermarks, fenetres, anomalies)
- `scripts/pipeline_utils.py`: fonctions de validation et normalisation testables
- `tests/test_countmin.py`: tests unitaires de parsing/normalisation/regle anomalie
- `RAPPORT.md`: base de rapport a completer

## Prerequis
- Docker + Docker Compose
- Python 3.10+ sur la machine hote

## 1) Demarrer l'infrastructure
```bash
docker compose up -d
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Services:
- Kafka: `localhost:9092`
- Flink UI: http://localhost:8081

## 2) Installer les dependances Python (machine hote)
```bash
pip install -r requirements.txt
```

## 3) Lancer le producteur d'evenements (terminal A)
```bash
python scripts/producer.py
```
Laisser tourner pendant toute la session.

## 4) Lancer le job Flink (terminal B)
Copier les scripts dans le conteneur:
```bash
docker cp scripts/pipeline.py flink-jobmanager:/opt/flink/usrlib/pipeline.py
docker cp scripts/pipeline_utils.py flink-jobmanager:/opt/flink/usrlib/pipeline_utils.py
```

Executer le job:
```bash
docker exec -it flink-jobmanager bash -lc "flink run -py /opt/flink/usrlib/pipeline.py"
```

Notes:
- Le pipeline ajoute le connecteur Kafka via:
  - `KAFKA_CONNECTOR_JAR=https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.2/flink-connector-kafka-1.17.2.jar`
- Si votre environnement bloque le telechargement sortant, copiez manuellement le JAR dans `/opt/flink/lib` sur `flink-jobmanager` et `flink-taskmanager`.

## 5) Simuler une anomalie (terminal C)
```bash
python scripts/anomaly_simulator.py
```

## 6) Validation attendue
- Le job est `RUNNING` dans l'UI Flink
- Les logs de job affichent des lignes:
```text
[ANOMALY] user_id=1 clicks=... window_start=... window_end=... threshold=50
```
- Sans simulateur, peu ou pas d'alertes
- Avec simulateur, alertes regulieres pour `user_id=1`

## 7) Tests unitaires (machine hote)
```bash
pytest -q
```

## 8) Erreurs frequentes et correctifs
- `Connection refused localhost:9092`: verifier `docker compose up -d` et `docker ps`
- `No module named pyflink` dans le conteneur: utiliser l'image `flink:1.17.2` fournie
- `ClassNotFound kafka connector`: verifier `KAFKA_CONNECTOR_JAR` ou copier le JAR dans `/opt/flink/lib`
- Pas d'anomalie visible: verifier que `anomaly_simulator.py` tourne en parallele

## 9) Livrables
- code source (ce dossier)
- rapport (base: `RAPPORT.md`, conversion PDF max 10 pages)
- preuves d'execution (captures + logs)
