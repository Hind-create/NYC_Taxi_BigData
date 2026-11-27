# État du projet et prochaines étapes (26 novembre 2026)

Document de passation pour le groupe. Périmètre du rendu actuel : cluster, Kafka, HDFS, analyse descriptive, indicateurs, interface d'affichage.

## Faits vérifiés sur la machine de Hind
- **Dataset réel** : `yellow_tripdata_2025-01.parquet`, 3 475 226 lignes, 20 colonnes. `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge` et `Airport_fee` ont chacune 540 149 valeurs manquantes (15,54 %). Aucune valeur manquante dans les dates, les zones et `fare_amount`.
- **Ancien cluster** (lancé depuis l'ancien `config/docker-compose.yml`) : 2 workers Spark ALIVE, 2 DataNodes HDFS actifs, réplication 2 confirmée sur un fichier de test, Safemode off, topic Kafka `taxi-trips` à 3 partitions. Docker Desktop 4.55.0, moteur 29.1.3, 4 CPU et 7,5 Go de RAM.
- **Kafka** contenait 2 521 249 messages (842 057 + 840 876 + 838 316) : le rejeu complet n'avait donc pas abouti.
- HDFS ne contient que `/nyc-taxi/test/hdfs_test.txt`. Les jobs utilisent `/taxi/...`, créé à la première écriture.

## Ce qui n'est PAS encore validé
- Le nouveau `docker-compose.yml` (racine) est valide (`docker compose config --quiet`) mais n'a **jamais été construit ni lancé**. L'image `nyc-taxi-spark:3.5.3-python3.11` n'a pas encore été construite (téléchargement de Spark, environ 400 Mo).
- `batch/analytics_batch.py` a été testé uniquement sur des données synthétiques, pour vérifier que le code s'exécute. **Aucun résultat n'a été produit sur le vrai dataset** : aucun chiffre ne doit être repris dans le rapport avant l'exécution sur le cluster.
- Le rejeu complet par `ingestion/producer.py --all` n'est pas confirmé.
- Le sujet n'est pas encore validé par l'enseignante.

## Contenu de cette version
- Analyse descriptive complète sur le fichier brut : `batch/descriptive_analysis.py` (API DataFrame et Spark SQL, 24 tableaux, noms des zones via la table officielle).
- Contrôle de l'archive Kafka : `batch/analytics_batch.py`.
- Restitution : service PostgreSQL dans le compose, `batch/load_to_postgres.py` (JDBC) et dashboard Streamlit à 7 vues (source fichiers ou PostgreSQL).
- Tests réalisés : exécution locale de `descriptive_analysis.py` et `load_to_postgres.py --dry-run` sur des données synthétiques au schéma réel, et ouverture des 7 vues du dashboard. **Non testés** : le build du cluster, le chargement JDBC réel vers PostgreSQL et toute exécution sur le vrai dataset.

## Prochaines étapes, dans l'ordre (détail des commandes dans le README)
1. Arrêter l'ancien cluster sans supprimer les volumes, puis `docker compose up -d --build` (README, section 9). Vérifier 2 workers ALIVE, 2 DataNodes et PostgreSQL.
2. Charger le Parquet brut et la table des zones dans HDFS, vérifier avec `fsck` (section 10).
3. Lancer `descriptive_analysis.py` sur le cluster, faire les captures, interpréter les vrais chiffres avec `docs/INDICATEURS.md` (section 11).
4. Recréer le topic, lancer `stream_ingest.py 100000` puis `producer.py --all`, comparer Kafka, HDFS et le fichier source, lancer `analytics_batch.py` (section 12).
5. Charger PostgreSQL avec `load_to_postgres.py`, exporter les résultats et ouvrir le dashboard (section 13).
6. Compléter `requirements.txt` (version exacte de kafka-python : `python -m pip show kafka-python`) et la version de Docker Compose dans le README.
7. Plus tard : ML (baseline, 3 techniques, tuning d'une seule), inférence en streaming, prédictions en base, reprise après arrêt, rapport avec le tableau des contributions, vidéo.

## Règles à respecter
- Ne jamais lancer `docker compose down -v` ni `docker volume prune` (suppression des données HDFS et Kafka).
- Ne présenter comme réussi que ce qui a été exécuté et vérifié.
- Un seul langage pour les jobs Spark du groupe : PySpark.
- Tout le travail passe par le dépôt GitHub (commits de chaque membre), pas par des zips.
