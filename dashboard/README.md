# Dashboard Streamlit : résultats Spark

Le dashboard n'effectue aucun calcul : il affiche les tableaux produits par Spark (`batch/descriptive_analysis.py` et `batch/analytics_batch.py`). Deux sources, au choix dans la barre latérale :

- **Fichiers Spark exportés** : `.\dashboard\export_spark_results.ps1` copie les tableaux Parquet de HDFS vers `dashboard/results/` (dossier vidé avant chaque export, pour ne pas mélanger d'anciens fichiers).
- **PostgreSQL** : tables `desc_*` et `stream_*` chargées par `batch/load_to_postgres.py` (connexion `localhost:5433`, utilisateur `nyc`, base `nyctaxi` ; modifiable par `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`).

```powershell
python -m pip install -r requirements.txt
.\dashboard\export_spark_results.ps1
streamlit run dashboard/app.py
```

Ouvrir http://localhost:8501. Sept vues : vue générale, qualité des données, analyse temporelle, tarifs/distances/durées, paiements et pourboires, zones et arrondissements, contrôle du flux Kafka -> HDFS.

Après une mise à jour du `docker-compose.yml`, lancer `docker compose up -d` (montage du NameNode et service PostgreSQL). Les fichiers Parquet exportés ne sont pas versionnés (`*.parquet` est ignoré par git).
