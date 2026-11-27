# Guide de démonstration : analyse Spark et dashboard

## Chaîne de traitement

1. Le fichier TLC (`yellow_tripdata_2025-01.parquet`) est chargé dans HDFS (`/taxi/raw`) ; la table des zones va dans `/taxi/ref`.
2. Le producteur Python publie les courses dans le topic Kafka `taxi-trips` ; Spark Structured Streaming les archive dans HDFS (`/taxi/stream/raw`) avec checkpoint.
3. `batch/descriptive_analysis.py` (API DataFrame et Spark SQL) lit le fichier brut, contrôle la qualité, nettoie et calcule les indicateurs dans `/taxi/results/descriptive/`.
4. `batch/analytics_batch.py` contrôle l'archive Kafka dans `/taxi/results/indicators/`.
5. `batch/load_to_postgres.py` charge ces tableaux dans PostgreSQL (`desc_*`, `stream_*`).
6. Streamlit affiche les résultats depuis les fichiers exportés ou depuis PostgreSQL ; il ne recalcule rien.

## Démonstration conseillée (10 minutes)

1. Cas métier et provenance NYC TLC : un événement est une course Yellow Taxi.
2. Interfaces Spark (8080), HDFS (9870, 2 DataNodes), topic Kafka.
3. Qualité des données : valeurs manquantes, anomalies, règles de nettoyage et nombre de lignes écartées.
4. Indicateurs : temporel, tarifs, distances, durées, paiements, zones.
5. Dashboard : choisir PostgreSQL, parcourir les vues, expliquer que Spark a calculé les résultats.
6. Limites annoncées honnêtement (ci-dessous).

## Limites à annoncer

- Les résultats n'existent qu'après l'exécution des jobs sur le cluster : montrer des captures réelles.
- Le dashboard lit des résultats déjà calculés, il n'est pas temps réel.
- La fiche demande aussi un modèle ML (trois techniques, tuning), l'inférence en streaming avec le modèle sauvegardé et l'écriture des prédictions en base ; ces étapes ne font pas partie de ce rendu.
- La présence du code ne prouve pas son exécution.
