"""Voie froide - analyse descriptive avec Spark SQL.

Lit l'archive Parquet de HDFS (alimentée par Kafka -> Spark Structured Streaming),
documente la qualité des données (valeurs manquantes, anomalies par règle),
nettoie, puis calcule les indicateurs. Tout est affiché et écrit en Parquet
dans HDFS (INDICATORS_PATH), prêt à être chargé dans PostgreSQL.
"""
from pyspark.sql import SparkSession, Row
from common import (HISTORY_PATH, INDICATORS_PATH, COLUMNS, clean_trips, quality_rules)


def save(spark, rows, name, schema):
    """Petit DataFrame de synthèse : affichage + écriture Parquet."""
    df = spark.createDataFrame(rows, schema)
    print(f"\n===== {name} =====")
    df.show(50, truncate=False)
    df.coalesce(1).write.mode("overwrite").parquet(f"{INDICATORS_PATH}/{name}")


def main():
    spark = (SparkSession.builder.appName("NYC-Taxi-Batch-Analytics")
             .config("spark.hadoop.dfs.replication", "2")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ---------- 1. Volume, doublons, période ----------
    raw = spark.read.parquet(HISTORY_PATH)
    dedup = raw.dropDuplicates(["event_id"]).cache()  # Kafka : livraison "au moins une fois"
    n_raw, n_dedup = raw.count(), dedup.count()
    if n_dedup == 0:
        raise RuntimeError(f"Aucune ligne trouvée dans {HISTORY_PATH}. Vérifie que le streaming a bien archivé les événements dans HDFS.")
    dedup.createOrReplaceTempView("raw_trips")
    period = spark.sql("SELECT MIN(tpep_pickup_datetime) AS debut, MAX(tpep_pickup_datetime) AS fin "
                       "FROM raw_trips").first()
    print(f"Lignes archivées : {n_raw} | après dédoublonnage : {n_dedup} | "
          f"période : {period['debut']} -> {period['fin']}")

    # ---------- 2. Qualité : valeurs manquantes par colonne ----------
    exprs = ", ".join(f"SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END) AS {c}" for c in COLUMNS)
    miss = spark.sql(f"SELECT {exprs} FROM raw_trips").first().asDict()
    save(spark, [Row(colonne=c, nb_manquants=int(miss[c] or 0),
                     pct_manquants=round(100.0 * int(miss[c] or 0) / n_dedup, 3)) for c in COLUMNS],
         "data_quality_missing", "colonne string, nb_manquants long, pct_manquants double")

    # ---------- 3. Qualité : anomalies par règle (non exclusives) ----------
    rules = quality_rules()
    exprs = ", ".join(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS {name}" for name, cond in rules)
    cnt = spark.sql(f"SELECT {exprs} FROM raw_trips").first().asDict()
    save(spark, [Row(regle=n, nb_lignes=int(cnt[n] or 0),
                     pct_lignes=round(100.0 * int(cnt[n] or 0) / n_dedup, 3)) for n, _ in rules],
         "data_quality_rules", "regle string, nb_lignes long, pct_lignes double")

    # ---------- 4. Nettoyage (règles R1 à R4 de common.clean_trips) ----------
    trips = clean_trips(dedup).cache()
    n_clean = trips.count()
    trips.createOrReplaceTempView("trips")
    save(spark, [Row(etape="lignes_archivees", nb_lignes=n_raw),
                 Row(etape="apres_dedoublonnage_event_id", nb_lignes=n_dedup),
                 Row(etape="apres_nettoyage_R1_a_R4", nb_lignes=n_clean),
                 Row(etape="lignes_supprimees_par_le_nettoyage", nb_lignes=n_dedup - n_clean)],
         "cleaning_summary", "etape string, nb_lignes long")

    # ---------- 5. Indicateurs sur les données nettoyées ----------
    queries = {
        "global_kpis": """
            SELECT COUNT(*) AS nb_trips,
                   ROUND(MIN(fare_amount),2) AS min_fare, ROUND(MAX(fare_amount),2) AS max_fare,
                   ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(PERCENTILE_APPROX(fare_amount,0.5),2) AS median_fare,
                   ROUND(STDDEV(fare_amount),2) AS std_fare,
                   ROUND(AVG(trip_distance),2) AS avg_distance
            FROM trips""",
        "trips_by_hour": """
            SELECT HOUR(tpep_pickup_datetime) AS hour,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1 ORDER BY 1""",
        "trips_by_weekday": """
            SELECT DATE_FORMAT(tpep_pickup_datetime,'E') AS weekday,
                   DAYOFWEEK(tpep_pickup_datetime) AS dow_num,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1,2 ORDER BY 2""",
        "top_pickup_zones": """
            SELECT PULocationID, COUNT(*) AS nb_trips,
                   ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1 ORDER BY nb_trips DESC LIMIT 15""",
        "top_routes": """
            SELECT PULocationID, DOLocationID, COUNT(*) AS nb_trips,
                   ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1,2 ORDER BY nb_trips DESC LIMIT 15""",
        "fare_by_passenger_count": """
            SELECT COALESCE(CAST(passenger_count AS INT),-1) AS passengers,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1 ORDER BY 1""",
        "distance_distribution": """
            SELECT CASE WHEN trip_distance IS NULL OR trip_distance <= 0 THEN '0_nulle_ou_manquante'
                        WHEN trip_distance < 1  THEN '1_moins_de_1'
                        WHEN trip_distance < 3  THEN '2_1_a_3'
                        WHEN trip_distance < 5  THEN '3_3_a_5'
                        WHEN trip_distance < 10 THEN '4_5_a_10'
                        WHEN trip_distance < 20 THEN '5_10_a_20'
                        ELSE '6_20_et_plus' END AS tranche_miles,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1 ORDER BY 1""",
        "rush_vs_offpeak": """
            SELECT CASE WHEN HOUR(tpep_pickup_datetime) IN (7,8,9,16,17,18,19)
                        THEN 'rush' ELSE 'hors_pointe' END AS periode,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY 1""",
    }
    for name, sql in queries.items():
        print(f"\n===== {name} =====")
        res = spark.sql(sql)
        res.show(30, truncate=False)
        res.coalesce(1).write.mode("overwrite").parquet(f"{INDICATORS_PATH}/{name}")

    print(f"\nIndicateurs écrits dans {INDICATORS_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
