# NYC Taxi – Big Data Pipeline

**Dernière mise à jour : 26 novembre 2026**

## 1. Présentation

Projet Big Data basé sur les données officielles NYC TLC Yellow Taxi Trip Records. Le système met en place une infrastructure distribuée Docker avec Kafka, Spark et Hadoop HDFS, ainsi que deux voies d'ingestion : batch et streaming.

## 2. Cas métier et tâche ML

**Cas métier :** estimer le prix d'une course de taxi à New York au moment de la commande.

**Tâche ML unique :** régression supervisée.

- **Cible :** `fare_amount`.
- **Unité :** dollar américain (USD).
- **Variables disponibles au moment de la prédiction :** `PULocationID`, `DOLocationID`, heure de commande, jour de la semaine et `passenger_count`.
- **Variables exclues pour éviter la fuite de données :** durée, vitesse, heure d'arrivée (`tpep_dropoff_datetime`), pourboire (`tip_amount`) et montant total (`total_amount`).

La préparation ML prévue comprend un découpage temporel train/test (entraînement sur la partie chronologiquement antérieure et test sur la partie ultérieure), une baseline fondée sur la médiane du `fare_amount` du jeu d'entraînement, puis la comparaison de trois techniques : régression linéaire, Random Forest Regressor et Gradient Boosting Regressor. Une seule technique sera ensuite réglée par recherche d'hyperparamètres. Les métriques d'évaluation seront MAE et RMSE.


## 3. Source des données

Source officielle TLC : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Lien direct exact du fichier de janvier 2025 :
https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet

Le fichier n'est pas versionné dans GitHub (taille importante). Depuis la racine du projet, le téléchargement reproductible se fait avec :

```bash
python ingestion/download_dataset.py
```

Le fichier est enregistré dans `data/yellow_tripdata_2025-01.parquet`. Le script ne le retélécharge pas s'il existe déjà.

## 4. Versions utilisées

| Élément | Version / image |
|---|---|
| Apache Spark | 3.5.3, construit depuis l'archive officielle dans `infra/spark/Dockerfile` |
| Python dans l'image Spark | 3.11 (image de base `python:3.11-slim-bookworm`) |
| Hadoop HDFS | Image BDE `2.0.0-hadoop3.2.1-java8` (Hadoop 3.2.1) |
| Apache Kafka | `apache/kafka:3.9.1` |
| Docker Engine | 29.1.3 (Docker Desktop 4.55.0) |
| Docker Compose | [À COMPLÉTER : résultat de `docker compose version`] |
| Python hôte (Producer, dashboard) | 3.13.5 |
| PostgreSQL | `postgres:17` |

Le client Hadoop embarqué dans la distribution Spark et le serveur HDFS sont des composants distincts ; la compatibilité doit être confirmée par les tests d'accès HDFS.

## 5. Architecture et services

| Service Compose | Rôle | Nom réel du conteneur |
|---|---|---|
| `namenode` | Métadonnées HDFS | `hdfs-namenode` |
| `datanode1` | Stockage HDFS | `hdfs-datanode1` |
| `datanode2` | Stockage HDFS | `hdfs-datanode2` |
| `spark-master` | Coordination Spark | `spark-master` |
| `spark-worker1` | Exécution Spark | `spark-worker1` |
| `spark-worker2` | Exécution Spark | `spark-worker2` |
| `kafka` | Broker Kafka KRaft | `kafka` |
| `kafka-init` | Création automatique de `taxi-trips` | `kafka-init` |
| `postgres` | Base de restitution des tableaux Spark | `postgres` |

- Spark : 1 Master et 2 Workers.
- HDFS : 1 NameNode et 2 DataNodes.
- Kafka : 1 broker, topic `taxi-trips`, 3 partitions.
- Restitution : PostgreSQL 17 (port hôte 5433), alimenté par Spark via JDBC.
- Réplication HDFS : facteur 2.
- Persistance : volumes distincts `datanode1_data` et `datanode2_data` (noms Docker `config_datanode1_data` et `config_datanode2_data`).

### Interfaces web

- Spark Master : http://localhost:8080
- Spark Worker 1 : http://localhost:8081
- Spark Worker 2 : http://localhost:8082
- HDFS NameNode : http://localhost:9870
- Dashboard Streamlit : http://localhost:8501 (lancé sur l'hôte)

## 6. Flux d'ingestion

### 6.1 Voie froide : fichier brut et archive Kafka -> HDFS -> Spark

Deux jobs Spark complémentaires lisent l'historique dans HDFS. `batch/descriptive_analysis.py` analyse le fichier Parquet brut (20 colonnes, `/taxi/raw`) : qualité, nettoyage, indicateurs et statistiques descriptives. `batch/analytics_batch.py` contrôle l'archive produite par le streaming Kafka (`/taxi/stream/raw`, 12 colonnes par événement). `batch/batch_ingest.py` inspecte le schéma et le nombre de lignes de cette archive. Les résultats sont chargés dans PostgreSQL (`batch/load_to_postgres.py`) puis affichés par le dashboard.

### 6.2 Streaming : Producer → Kafka → Spark Structured Streaming → HDFS

Le Producer Python publie des événements JSON dans `taxi-trips`. Spark Structured Streaming lit Kafka via `kafka:9092`, puis écrit des fichiers Parquet dans `/taxi/stream/raw/`. Le checkpoint est stocké dans `/taxi/stream/checkpoint/`.

Le Producer Windows utilise `localhost:9094`. Les applications dans le réseau Docker utilisent `kafka:9092`.

## 7. Format et sémantique des événements Kafka

Un événement représente **une course Yellow Taxi** du fichier source. Il est sérialisé en JSON UTF-8 et publié dans le topic `taxi-trips`.

- `event_id` : identifiant technique déterministe construit à partir du numéro de ligne d'origine dans le fichier (`yellow-2025-01-000000001`, etc.). Il permet de distinguer les événements du fichier, y compris lorsque plusieurs courses ont des valeurs métier identiques.
- `event_timestamp` : horodatage de l'événement, correspondant à `tpep_pickup_datetime`, au format ISO 8601.
- `source_row_number` : numéro de ligne d'origine (à partir de 1) dans le fichier Parquet.
- `VendorID` : identifiant du fournisseur de technologie.
- `tpep_pickup_datetime` et `tpep_dropoff_datetime` : dates/heures de prise en charge et de dépose.
- `passenger_count` : nombre de passagers déclaré.
- `trip_distance` : distance de la course.
- `PULocationID` et `DOLocationID` : identifiants des zones de prise en charge et de dépose.
- `fare_amount` : montant de la course (USD).
- `total_amount` : montant total facturé (USD).

Les valeurs absentes sont représentées par `null`. Les dates sont sérialisées en ISO 8601. Les événements sont triés par heure de prise en charge avant publication. Les colonnes de trajet conservées dans le flux brut servent à l'ingestion et à l'analyse ; elles ne signifient pas qu'elles seront toutes utilisées comme variables du futur modèle. En particulier, les variables exclues pour la tâche de prédiction restent exclues de l'entraînement : `total_amount` est conservé dans le flux brut uniquement pour l'analyse, jamais comme variable explicative.

## 8. Structure du projet

```text
NYC_Taxi_BigData/
├── docker-compose.yml        # cluster complet + PostgreSQL (docker compose up -d --build)
├── .env.example
├── .gitignore
├── requirements.txt          # dépendances Python de l'hôte (producer, dashboard)
├── README.md
├── infra/
│   ├── spark/Dockerfile      # image Spark 3.5.3 + Python 3.11
│   └── hdfs_test.txt
├── ingestion/                # Producer Kafka, téléchargement des données
│   ├── producer.py
│   └── download_dataset.py   # Parquet TLC + table des zones
├── batch/                    # voie froide : HDFS + Spark
│   ├── common.py             # chemins HDFS, règles de nettoyage et de qualité
│   ├── batch_ingest.py       # inspection de l'archive HDFS
│   ├── descriptive_analysis.py   # ANALYSE DESCRIPTIVE COMPLÈTE (API DataFrame + Spark SQL)
│   ├── analytics_batch.py        # indicateurs sur l'archive Kafka -> HDFS
│   └── load_to_postgres.py       # restitution : tableaux Spark -> PostgreSQL (JDBC)
├── streaming/                # voie chaude : Kafka -> Spark Structured Streaming
│   ├── stream_ingest.py      # archive Kafka -> HDFS (Parquet + checkpoint)
│   └── spark_kafka_test.py
├── dashboard/                # interface d'affichage Streamlit
│   ├── app.py
│   └── export_spark_results.ps1
├── data/                     # données non versionnées
└── docs/                     # architecture, indicateurs, démonstration, captures
```

Dans les conteneurs Spark, `batch/` et `streaming/` sont montés dans `/opt/app/batch` et `/opt/app/streaming`. Le dossier `dashboard/results/` de l'hôte est monté dans le NameNode sous `/dashboard/results` pour exporter les résultats.

## 9. Installation et démarrage

Depuis la racine du dépôt :

```bash
# Windows (invite de commandes)        # Linux / macOS
copy .env.example .env                  cp .env.example .env
```

```bash
python -m pip install -r requirements.txt
python ingestion/download_dataset.py
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

`download_dataset.py` télécharge le Parquet TLC de janvier 2025 et la table des zones (`data/taxi_zone_lookup.csv`). Le premier `--build` télécharge Spark (environ 400 Mo) : prévoir quelques minutes. Si un ancien cluster tourne encore (mêmes noms de conteneurs), l'arrêter **sans supprimer les volumes** :

```bash
docker stop spark-master spark-worker1 spark-worker2 hdfs-namenode hdfs-datanode1 hdfs-datanode2 kafka
docker rm spark-master spark-worker1 spark-worker2 hdfs-namenode hdfs-datanode1 hdfs-datanode2 kafka
```

N'utiliser ni `docker compose down -v` ni `docker volume prune` : ils suppriment les données HDFS et Kafka.

Vérifications : Spark Master http://localhost:8080 (2 workers ALIVE), NameNode http://localhost:9870 (2 DataNodes), PostgreSQL sur `localhost:5433`, et :

```bash
docker exec hdfs-namenode hdfs dfsadmin -report
```

## 10. Chargement du fichier brut et de la table des zones dans HDFS

```bash
docker exec hdfs-namenode hdfs dfs -mkdir -p /taxi/raw /taxi/ref
docker cp data/yellow_tripdata_2025-01.parquet hdfs-namenode:/tmp/yellow_tripdata_2025-01.parquet
docker cp data/taxi_zone_lookup.csv hdfs-namenode:/tmp/taxi_zone_lookup.csv
docker exec hdfs-namenode hdfs dfs -put -f /tmp/yellow_tripdata_2025-01.parquet /taxi/raw/
docker exec hdfs-namenode hdfs dfs -put -f /tmp/taxi_zone_lookup.csv /taxi/ref/
docker exec hdfs-namenode hdfs dfs -ls -R /taxi
docker exec hdfs-namenode hdfs fsck /taxi/raw -files -blocks
```

`fsck` doit indiquer `Status: HEALTHY` et `replication=2`.

## 11. Analyse descriptive complète (Spark SQL et API DataFrame)

Le job `batch/descriptive_analysis.py` lit le fichier brut (20 colonnes) dans `/taxi/raw` sur le cluster :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.memory=1g --conf spark.cores.max=4 /opt/app/batch/descriptive_analysis.py
```

Il combine l'API DataFrame de PySpark (schéma, valeurs manquantes, statistiques, colonnes dérivées, libellés, corrélations) et Spark SQL (règles de qualité, nettoyage, indicateurs, jointures avec les zones). Les 24 tableaux sont affichés dans les logs et écrits en Parquet dans `/taxi/results/descriptive/`. Chaque tableau est décrit dans `docs/INDICATEURS.md`.

Règles de nettoyage (chaque ligne est écartée par la première règle qu'elle viole, les comptes sont donc exclusifs et leur somme est égale au nombre de lignes supprimées) : R1 prise en charge hors de janvier 2025, R2 `fare_amount` hors de ]0 ; 500[, R3 zone hors de 1 à 265, R4 distance nulle ou négative, R5 durée nulle, négative ou supérieure à 24 h. Les courses sans nombre de passagers sont conservées (valeur -1 dans la distribution). Les anomalies sont aussi comptées séparément, règle par règle, dans `data_quality_rules`.

Sans la table des zones dans HDFS, le job fonctionne mais n'affiche que les identifiants de zones.

## 12. Constitution de l'historique : Kafka -> Spark Structured Streaming -> HDFS

Cette voie démontre l'architecture temps réel de la fiche : Kafka est la source du streaming Spark. Pour obtenir des comptes vérifiables (Kafka = HDFS = fichier source), repartir d'un topic et d'une archive vides.

**1. Réinitialiser (si un ancien essai existe).** Arrêter d'abord tout job streaming (Ctrl+C), puis :

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic taxi-trips
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic taxi-trips --partitions 3 --replication-factor 1
docker exec hdfs-namenode hdfs dfs -rm -r -f /taxi/stream
```

**2. Terminal A : démarrer l'archivage (laisser tourner).** Le paramètre final est le nombre maximal de messages par micro-lot de 10 s (100000 pour charger l'historique rapidement ; 5000 par défaut) :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --conf spark.cores.max=2 /opt/app/streaming/stream_ingest.py 100000
```

**3. Terminal B : publier tout le mois dans Kafka** (le Producer lit `data/yellow_tripdata_2025-01.parquet` sur le poste hôte) :

```bash
python ingestion/producer.py --all
```

Le Producer affiche « Publication terminée : N événements envoyés ». Ne présenter l'ingestion comme complète qu'après ce message.

**4. Vérifier les comptes.** La somme des offsets des 3 partitions doit être égale à N :

```bash
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic taxi-trips
docker exec hdfs-namenode hdfs dfs -du -s -h /taxi/stream/raw
docker exec hdfs-namenode hdfs fsck /taxi/stream/raw
```

Quand le Producer a terminé et que la taille de `/taxi/stream/raw` cesse de croître, arrêter le Terminal A (Ctrl+C), puis lancer le contrôle de l'archive :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.memory=1g --conf spark.cores.max=4 /opt/app/batch/analytics_batch.py
```

Sa première ligne affiche « Lignes archivées » : ce nombre doit être égal à N. S'il est inférieur, relancer la commande du Terminal A (le checkpoint reprend là où le job s'est arrêté). Les tableaux sont écrits dans `/taxi/results/indicators/`. Ne pas lancer deux jobs Spark en même temps : les 4 cœurs du cluster seraient occupés.

Test de connectivité Spark-Kafka (optionnel) :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy /opt/app/streaming/spark_kafka_test.py
```

Paramètres du Producer : `--limit N` (défaut 1000), `--all` (tout le mois), `--skip N` (ignorer les N premiers événements chronologiques), `--delay-seconds S` (simuler un flux), `--data`, `--topic`, `--bootstrap-server` (défaut `localhost:9094`).

## 13. Restitution : PostgreSQL et dashboard

**Charger les tableaux Spark dans PostgreSQL** (JDBC ; le pilote est téléchargé au premier lancement) :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.postgresql:postgresql:42.7.4 --conf spark.jars.ivy=/tmp/.ivy --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=2 /opt/app/batch/load_to_postgres.py
```

Les tableaux sont créés sous les noms `desc_<tableau>` (analyse descriptive) et `stream_<tableau>` (archive Kafka). Si `POSTGRES_PASSWORD` a été modifié dans `.env`, ajouter `-e POSTGRES_PASSWORD=...` à `docker exec`. Vérification :

```bash
docker exec postgres psql -U nyc -d nyctaxi -c "\dt"
docker exec postgres psql -U nyc -d nyctaxi -c "SELECT * FROM desc_global_kpis;"
```

**Dashboard Streamlit** (source au choix dans la barre latérale : fichiers exportés ou PostgreSQL) :

```powershell
.\dashboard\export_spark_results.ps1
streamlit run dashboard/app.py
```

Ouvrir http://localhost:8501. Le script d'export copie `/taxi/results/descriptive` et `/taxi/results/indicators` vers `dashboard/results/` (après avoir vidé ce dossier). Pour lire PostgreSQL, il n'y a rien à exporter : choisir « PostgreSQL » dans la barre latérale (`localhost:5433`). Après une mise à jour du `docker-compose.yml`, lancer `docker compose up -d` pour appliquer le montage du NameNode et le service PostgreSQL.

## 14. Commandes de vérification

```bash
docker compose ps -a
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic taxi-trips
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic taxi-trips --from-beginning --max-messages 5
docker exec hdfs-namenode hdfs dfs -ls -R /taxi/results
docker exec hdfs-namenode hdfs fsck /taxi/stream/raw -files -blocks -locations
```

Vérifier que les fichiers ont `replication=2`, `Live_repl=2`, `Status: HEALTHY` et aucun bloc sous-répliqué.

## 15. Reste à réaliser

- Exécuter et valider toute la chaîne sur le cluster, puis ajouter les captures et interpréter les résultats réels.
- Semaines suivantes : modèle ML (baseline, 3 techniques, tuning d'une seule), inférence en streaming sur Kafka, écriture des prédictions en base, vérification de la reprise après arrêt.
- Rapport (20 pages maximum) avec le tableau des contributions, et vidéo de 10 minutes.

## 16. Captures

Les captures déjà disponibles sont dans `docs/captures/`. À ajouter après les tests : historique complet (compte Kafka et HDFS), `fsck`, sortie de `descriptive_analysis.py`, tables PostgreSQL, dashboard.

## 17. Membres du groupe

- EL BAZ HIND
- JDANI FATIMA ZAHRA
- QASSABA OUMAYMA
- BOUHAMIDI MOSTAFA

## 18. Dépôt GitHub

https://github.com/Hind-create/NYC_Taxi_BigData

**Statut de validation :** le code est présent et testé localement sur des données synthétiques, mais les traitements ne doivent être déclarés validés qu'après leur exécution sur le cluster avec le vrai dataset et l'ajout de captures.
