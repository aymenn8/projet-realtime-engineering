# Rapport Projet Final - Systeme de recommandation e-commerce en temps reel

Auteur: [Ton Nom]  
Date: [Date]  
Cours: Ingenierie des Donnees Avancee et Streaming  

## 1. Resume et objectifs
Ce projet implemente un pipeline de streaming e-commerce qui:
- ingere des evenements JSON via Kafka (`ecommerce-events`)
- traite les donnees en Event Time dans Flink
- applique des fenetres temporelles de 1 minute par utilisateur
- detecte une anomalie quand `clicks > 50` sur la fenetre

Objectif d'examen atteint: pipeline fonctionnel, reproductible, et documente avec preuves d'execution.

## 2. Architecture implementee
Architecture de bout en bout:
1. `scripts/producer.py` envoie des evenements continus dans Kafka.
2. `scripts/pipeline.py` consomme ces evenements depuis Kafka.
3. Le pipeline valide le JSON, normalise le schema, convertit `timestamp` de secondes UNIX vers millisecondes.
4. Flink assigne timestamps + watermarks et applique une fenetre tumbling de 1 minute par `user_id`.
5. Si le nombre de clics depasse le seuil (`T = 50`), le pipeline emet une ligne `[ANOMALY] ...`.
6. `scripts/anomaly_simulator.py` genere une rafale de clics pour valider la detection.

Technologies utilisees:
- Kafka
- Apache Flink 1.17.2
- Python (`kafka-python`, `pytest`)
- Docker Compose

## 3. Reponses aux questions de l'enonce

### 3.1 Qualite et temporalite des donnees
**Question:** Pourquoi est-il essentiel de disposer d'un champ `timestamp` explicite?  
**Reponse:** Le champ `timestamp` est necessaire pour ordonner les evenements selon leur temps metier reel. Sans ce champ, il est impossible de faire un traitement temporel fiable en presence de delais reseau ou d'arrivees hors ordre.

**Question:** Quelle est la difference entre Event Time et Processing Time?  
**Reponse:** Event Time est base sur la date/heure de l'evenement dans la source metier. Processing Time est base sur l'instant ou l'evenement est traite par le systeme. En streaming reel, Event Time est plus robuste quand des messages arrivent en retard.

**Question:** Quels problemes peuvent apparaitre si les timestamps sont absents ou incorrects?  
**Reponse:** Les fenetres deviennent inexactes, ce qui cree des faux positifs/faux negatifs dans la detection d'anomalies. Les metriques temporelles perdent leur sens, et les decisions basees sur ces metriques deviennent peu fiables.

### 3.2 Logique de detection d'anomalies
**Question:** Quelle definition d'anomalie avez-vous retenue?  
**Reponse:** Une anomalie est detectee si un utilisateur produit strictement plus de 50 clics sur une fenetre de 1 minute (`count > 50`).

**Question:** Pourquoi cette definition est-elle pertinente pour un systeme e-commerce?  
**Reponse:** Ce comportement correspond souvent a du scraping, botting ou usage abuse. Le seuil permet de detecter une intensite anormale de navigation qui n'est pas typique d'un utilisateur normal.

**Question:** Quel role jouent les fenetres temporelles dans cette detection?  
**Reponse:** Les fenetres imposent un contexte temporel clair ("sur 1 minute"). Sans fenetre, le comptage global n'est pas exploitable pour identifier un pic ponctuel.

### 3.3 Architecture et tolerance aux pannes
**Question:** Quel est le role de Kafka dans cette architecture?  
**Reponse:** Kafka sert de couche de transport decouplee et durable entre producteurs et consommateurs. Il absorbe les variations de charge, conserve les messages, et permet la reprise via offsets.

**Question:** Pourquoi Flink est-il adapte a ce type de traitement?  
**Reponse:** Flink est concu pour le traitement streaming faible latence avec Event Time, watermarks, fenetres et etat. Ces primitives sont exactement celles requises par le sujet.

**Question:** Que se passe-t-il si Kafka ou Flink devient temporairement indisponible?  
**Reponse:** Si Kafka est indisponible, les producteurs/consommateurs peuvent etre en erreur temporaire, puis reprendre quand le broker revient. Si Flink tombe, le job s'arrete et doit etre relance; avec une configuration production (checkpointing + restart strategy), il pourrait reprendre automatiquement sans perdre l'etat critique.

### 3.4 Reproductibilite
**Question:** Quel est l'ordre correct d'execution des scripts?  
**Reponse:**
1. `docker compose up -d`
2. `pip install -r requirements.txt`
3. `python scripts/producer.py`
4. lancement du job Flink `scripts/pipeline.py`
5. `python scripts/anomaly_simulator.py` pour forcer une anomalie

**Question:** Comment verifiez-vous que le pipeline fonctionne correctement?  
**Reponse:** Verification via trois preuves: job `RUNNING` dans Flink UI, presence de lignes `[ANOMALY] ...` dans les logs, et execution des tests unitaires (`pytest -q`).

**Question:** Quelles erreurs courantes peuvent apparaitre lors de l'execution?  
**Reponse:** Dependances Python manquantes, connecteur Kafka non charge, broker Kafka indisponible, module auxiliaire non distribue au worker Python, ou mauvaise configuration de l'UI Flink (page blanche).

### 3.5 Analyse critique
**Question:** Quelles sont les limites actuelles de votre pipeline?  
**Reponse:** Regle de detection statique (seuil fixe), signal unique (clics), et observabilite metier limitee.

**Question:** Quelles ameliorations proposeriez-vous (performance, scalabilite, precision)?  
**Reponse:** Seuil dynamique par segment d'utilisateur, enrichissement multi-evenements (click/add_to_cart/purchase), et tuning de parallelisme + checkpoints.

**Question:** Que faudrait-il ajouter pour un deploiement en production?  
**Reponse:** Strategie de restart automatique, checkpointing/snapshot, supervision centralisee, alerting externe (webhook/Slack), gestion de schema, CI/CD et securisation des acces.

## 4. Qualite du code et tests
Tests implementes:
- parsing JSON valide/invalide
- normalisation de champs et conversion `timestamp` sec -> ms
- verification de la regle `count > 50`

Commande:
```bash
pytest -q
```

## 5. Conclusion
Le projet couvre toutes les exigences de l'enonce:
- ingestion streaming Kafka
- Event Time + watermarks + fenetres
- detection d'anomalies
- execution reproductible avec preuves

## 6. Annexes - captures obligatoires
Captures a inserer dans le rapport final:
1. `docker ps` (services Docker up)
2. Flink UI avec job `RUNNING`
3. terminal `python scripts/producer.py` en execution
4. terminal Flink/logs avec lignes `[ANOMALY] ...`
5. terminal `python scripts/anomaly_simulator.py` en execution
6. sortie `pytest -q`
