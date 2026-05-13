# 🚕 Plateforme Big Data — Hadoop MapReduce & Apache Spark

> Analyse des données de courses de taxi jaune de New York avec Hadoop 3.3.6 et Apache Spark 3.5.3 sur un cluster Docker entièrement conteneurisé.

**Auteur :** Fourat Khelifi | **Date :** Mai 2026 

---

## 📋 Table des matières

- [Vue d'ensemble](#vue-densemble)
- [Dataset](#dataset)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Structure du projet](#structure-du-projet)
- [Démarrage](#démarrage)
- [Jobs MapReduce](#jobs-mapreduce)
- [Jobs Spark](#jobs-spark)
- [Résultats](#résultats)
- [Comparaison des performances](#comparaison-des-performances)
- [Améliorations futures](#améliorations-futures)

---

## Vue d'ensemble

Ce projet met en œuvre une plateforme de traitement de données Big Data utilisant **Hadoop** et **Apache Spark** dans un environnement conteneurisé Docker. Il démontre deux approches complémentaires pour l'analyse de données massives :

- **Hadoop MapReduce** — traitement batch distribué classique via Python streaming
- **Apache Spark (PySpark)** — traitement distribué haute performance en mémoire

Trois analyses sont implémentées avec les deux frameworks, et leurs résultats ainsi que leurs performances sont comparés.

---

## Dataset

| Propriété | Détails |
|-----------|---------|
| **Nom** | NYC Yellow Taxi Trip Data — Part 1 |
| **Source** | [Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data) |
| **Taille** | ~2 Go |
| **Format** | CSV |

Colonnes principales utilisées :

| Colonne | Index | Type | Description |
|---------|-------|------|-------------|
| `tpep_pickup_datetime` | [1] | TIMESTAMP | Date/heure de prise en charge |
| `passenger_count` | [3] | INTEGER | Nombre de passagers |
| `payment_type` | [11] | INTEGER | Type de paiement (CB, cash…) |

---

## Architecture

Le cluster est orchestré avec **Docker Compose** et simule un environnement distribué Hadoop/Spark avec les conteneurs suivants :

| Conteneur | Rôle | Port | Responsabilité |
|-----------|------|------|----------------|
| `namenode` | HDFS Master | 9870 / 9000 | Gestion des métadonnées HDFS |
| `datanode` / `datanode2` | HDFS Workers | — | Stockage physique des blocs (réplication : 1) |
| `resourcemanager` | YARN Master | 8088 | Allocation des ressources CPU/mémoire |
| `nodemanager` | YARN Worker | — | Exécution des tâches Map & Reduce (2 Go RAM) |
| `historyserver` | MR History | 19888 | Historique et journalisation des jobs MR |
| `spark-master` | Spark Master | 8080 / 7077 | Ordonnancement des jobs & interface Web |
| `spark-worker-1/2` | Spark Workers | — | Exécution distribuée des tâches Spark |

---

## Technologies

| Technologie | Version | Rôle |
|-------------|---------|------|
| Hadoop | 3.3.6 | HDFS, MapReduce, YARN |
| Apache Spark | 3.5.3 | Traitement distribué en mémoire |
| Java / OpenJDK | 11 | Runtime JVM requis par Hadoop et Spark |
| Python | 3.x | Scripts Mapper/Reducer et jobs PySpark |
| Docker | Latest | Conteneurisation et isolation des services |
| Docker Compose | 3.8 | Orchestration du cluster multi-conteneurs |
| Ubuntu | 22.04 | Image de base pour tous les conteneurs |

---

## Structure du projet

```
BIG_DATA/
├── config/
│   ├── core-site.xml
│   ├── hdfs-site.xml
│   ├── yarn-site.xml
│   └── mapred-site.xml
├── mapreduce/
│   ├── busiest_pickup_mapper.py
│   ├── busiest_pickup_reducer.py
│   ├── passenger_count_mapper.py
│   ├── passenger_count_reducer.py
│   ├── payment_type_mapper.py
│   └── payment_type_reducer.py
├── spark/
│   ├── busiest_pickup_hour.py
│   ├── passenger_count.py
│   └── payment_type.py
├── Dockerfile
├── entrypoint.sh
├── docker-compose.yml
└── README.md
```

---

## Démarrage

### Prérequis

- Docker & Docker Compose installés
- Dataset CSV (~2 Go) téléchargé depuis [Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data)

### 1. Démarrer le cluster

```bash
docker compose up -d
```

Les 10 conteneurs doivent démarrer (namenode, datanodes, resourcemanager, nodemanager, historyserver, spark-master, spark-workers).

### 2. Charger le dataset dans HDFS

```bash
# Copier le dataset dans le conteneur namenode
docker cp /chemin/vers/tripdata.csv namenode:/tmp/tripdata.csv

# Créer le répertoire HDFS et uploader le fichier
docker exec namenode hdfs dfs -mkdir -p /user/root/input
docker exec namenode hdfs dfs -put /tmp/tripdata.csv /user/root/input
```

### 3. Vérifier le cluster

| Interface | URL |
|-----------|-----|
| HDFS NameNode UI | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master UI | http://localhost:8080 |
| MapReduce History | http://localhost:19888 |

---

## Jobs MapReduce

MapReduce utilise le streaming Python via `stdin/stdout` :

```
CSV (HDFS) ──▶ Mapper ──▶ Shuffle & Sort ──▶ Reducer ──▶ Résultats (HDFS)
```

### Copier les scripts dans le namenode

```bash
docker cp mapreduce/ namenode:/tmp/mapreduce/
```

### Job 1 — Heures de pointe (Busiest Pickup Hour)

Identifie les **5 heures de la journée** avec le plus grand nombre de courses.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/busiest_pickup_mr \
    -mapper 'python3 /tmp/mapreduce/busiest_pickup_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/busiest_pickup_reducer.py'"
```

### Job 2 — Répartition par nombre de passagers

Compte le nombre de courses selon le nombre de passagers.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/passenger_count_mr \
    -mapper 'python3 /tmp/mapreduce/passenger_count_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/passenger_count_reducer.py'"
```

### Job 3 — Types de paiement

Analyse la répartition des modes de paiement.

```bash
docker exec namenode bash -c "
  mapred streaming \
    -input /user/root/input/tripdata.csv \
    -output /user/root/output/payment_type_mr \
    -mapper 'python3 /tmp/mapreduce/payment_type_mapper.py' \
    -reducer 'python3 /tmp/mapreduce/payment_type_reducer.py'"
```

### Lire les résultats MapReduce

```bash
docker exec namenode hdfs dfs -cat /user/root/output/busiest_pickup_mr/part-*
docker exec namenode hdfs dfs -cat /user/root/output/passenger_count_mr/part-*
docker exec namenode hdfs dfs -cat /user/root/output/payment_type_mr/part-*
```

---

## Jobs Spark

Spark fonctionne en mode **Standalone** (spark-master + 2 workers) et lit les données directement depuis HDFS.

### Copier les jobs dans le spark-master

```bash
docker cp spark/ spark-master:/opt/spark-jobs/
docker exec -it spark-master bash
```

### Job 1 — Heures de pointe (PySpark)

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/busiest_pickup_hour.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/busiest_pickup_hour
```

### Job 2 — Répartition par nombre de passagers (PySpark)

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/passenger_count.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/passenger_count
```

### Job 3 — Types de paiement (PySpark)

```bash
spark-submit --master spark://spark-master:7077 \
  /opt/spark-jobs/payment_type.py \
  hdfs://namenode:9000/user/root/input/tripdata.csv \
  hdfs://namenode:9000/user/root/output/payment_type
```

### Lire les résultats Spark

```bash
docker exec namenode hdfs dfs -cat /user/root/output/busiest_pickup_hour/part-*
docker exec namenode hdfs dfs -cat /user/root/output/passenger_count/part-*
docker exec namenode hdfs dfs -cat /user/root/output/payment_type/part-*
```

---

## Résultats

### Heures de pointe — Top 5

| Heure | Nombre de courses |
|-------|------------------|
| Heure 19 | 805 230 |
| Heure 18 | 799 587 |
| Heure 20 | 733 952 |
| Heure 21 | 711 579 |
| Heure 22 | 686 959 |

### Répartition par nombre de passagers

| Passagers | Nombre de courses |
|-----------|------------------|
| 1 passager | 8 993 870 |
| 2 passagers | 1 814 594 |
| 3 passagers | 528 486 |
| 4 passagers | 253 228 |
| 5 passagers | 697 645 |
| 6 passagers | 454 568 |

### Types de paiement

| Mode de paiement | Nombre de transactions |
|-----------------|----------------------|
| Carte bancaire | 7 881 388 |
| Espèces | 4 816 992 |
| Sans frais | 38 632 |
| Litige | 11 972 |
| Inconnu | 2 |

> ✅ Les implémentations MapReduce et Spark produisent des résultats **identiques** sur les trois analyses.

---

## Comparaison des performances

Mesures indicatives sur le dataset ~2 Go avec la configuration Docker de ce projet.

| Job | MapReduce | Spark | Accélération |
|-----|-----------|-------|-------------|
| Heures de pointe | ~48s | ~13s | **~3.7x** |
| Nombre de passagers | ~45s | ~12s | **~3.75x** |
| Types de paiement | ~52s | ~14s | **~3.7x** |

### Pourquoi Spark est plus rapide

- **Pas d'écriture disque intermédiaire** — Spark conserve les données en mémoire entre les étapes (cache RDD), tandis que MapReduce écrit les résultats intermédiaires sur disque entre les phases Map et Reduce.
- **Moins d'opérations I/O** — réduit drastiquement la charge disque sur les grands datasets.

### Limites de l'environnement de développement

- Facteur de réplication HDFS = `1` — passer à `3` en production pour la résilience.
- NodeManager limité à `2 Go RAM` — augmenter `yarn.nodemanager.resource.memory-mb` en production.
- Les Spark workers partagent la JVM sur le même hôte — pas de vrai parallélisme physique en dev.

---

## Améliorations futures

| Axe | Description |
|-----|-------------|
| Haute disponibilité | Ajouter un Secondary NameNode actif pour éviter le SPOF |
| Monitoring | Intégrer Prometheus + Grafana pour des métriques en temps réel |
| Orchestration | Utiliser Apache Airflow pour planifier et chaîner les jobs |
| SQL Analytics | Ajouter Apache Hive ou Spark SQL pour des requêtes ad hoc sur HDFS |
| Machine Learning | Utiliser Spark MLlib pour la prédiction de la demande de taxis |
| Streaming | Spark Streaming + Kafka pour l'analyse en temps réel des courses |
| Sécurité | Kerberos + TLS pour l'authentification et le chiffrement |

---

## Références

- [Documentation Hadoop 3.3.6](https://hadoop.apache.org/docs/r3.3.6/)
- [Documentation Apache Spark 3.5.3](https://spark.apache.org/docs/3.5.3/)
- [NYC TLC Open Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Documentation Docker](https://docs.docker.com/)
- [Dataset sur Kaggle](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data)
