"""Analyse descriptive complète du dataset NYC TLC Yellow Taxi (janvier 2025).

Lit le fichier Parquet brut (20 colonnes) chargé dans HDFS (RAW_PATH) et combine :
  - l'API DataFrame de PySpark : schéma, valeurs manquantes, statistiques, corrélations,
    libellés des codes, agrégations ;
  - Spark SQL : règles de qualité, nettoyage, indicateurs métier, jointures avec les zones.

Chaque tableau est affiché dans les logs et écrit en Parquet dans DESCRIPTIVE_PATH
(un dossier par tableau). Ces fichiers alimentent PostgreSQL et le dashboard.

Remarque : pourboire, montant total et durée servent ici uniquement à DÉCRIRE les courses.
Ils ne seront pas des variables explicatives du modèle de prédiction (fuite de données).
"""
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Row, functions as F
from pyspark.sql.types import DoubleType, FloatType, NumericType

from common import (RAW_PATH, ZONE_LOOKUP_PATH, DESCRIPTIVE_PATH,
                    PERIOD_START, PERIOD_END, ZONE_MIN, ZONE_MAX)

# Libellés du dictionnaire de données TLC (Yellow Taxi)
PAYMENT = {0: "Flex Fare", 1: "Carte bancaire", 2: "Espèces", 3: "Sans paiement",
           4: "Litige", 5: "Inconnu", 6: "Course annulée"}
RATECODE = {1: "Tarif standard", 2: "JFK", 3: "Newark", 4: "Nassau / Westchester",
            5: "Tarif négocié", 6: "Course groupée", 99: "Inconnu"}
VENDOR = {1: "Creative Mobile Technologies", 2: "Curb Mobility",
          6: "Myle Technologies", 7: "Helix"}

OUT_OF_PERIOD = (f"tpep_pickup_datetime < TIMESTAMP '{PERIOD_START}' "
                 f"OR tpep_pickup_datetime >= TIMESTAMP '{PERIOD_END}'")
BAD_ZONE = (f"PULocationID NOT BETWEEN {ZONE_MIN} AND {ZONE_MAX} "
            f"OR DOLocationID NOT BETWEEN {ZONE_MIN} AND {ZONE_MAX}")


def label(col, mapping, default="Autre"):
    """Colonne de libellés à partir d'un code (API DataFrame)."""
    m = F.create_map(*[x for k, v in mapping.items() for x in (F.lit(k), F.lit(v))])
    return (F.when(col.isNull(), F.lit("Manquant"))
             .otherwise(F.coalesce(m[col.cast("int")], F.lit(default))))


def save(df, name, rows=40):
    """Affiche un tableau puis l'écrit en Parquet (un seul fichier par tableau)."""
    print(f"\n===== {name} =====")
    df.show(rows, truncate=False)
    df.coalesce(1).write.mode("overwrite").parquet(f"{DESCRIPTIVE_PATH}/{name}")


def main():
    spark = (SparkSession.builder.appName("NYC-Taxi-Descriptive-Analysis")
             .config("spark.hadoop.dfs.replication", "2")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------------
    # A. API DataFrame : volume, schéma, valeurs manquantes, statistiques
    # ------------------------------------------------------------------
    raw = spark.read.parquet(RAW_PATH)
    n_raw = raw.count()
    print(f"Source : {RAW_PATH} | lignes : {n_raw} | colonnes : {len(raw.columns)}")
    raw.printSchema()

    exprs = []
    for f in raw.schema.fields:
        c = F.col(f.name)
        is_missing = (c.isNull() | F.isnan(c)) if isinstance(f.dataType, (DoubleType, FloatType)) else c.isNull()
        exprs.append(F.sum(is_missing.cast("int")).alias(f.name))
    miss = raw.agg(*exprs).first().asDict()
    save(spark.createDataFrame(
        [Row(colonne=f.name, type=f.dataType.simpleString(), nb_manquants=int(miss[f.name] or 0),
             pct_manquants=round(100.0 * int(miss[f.name] or 0) / n_raw, 3)) for f in raw.schema.fields],
        "colonne string, type string, nb_manquants long, pct_manquants double"),
        "schema_missing", rows=30)

    numeric_cols = [f.name for f in raw.schema.fields if isinstance(f.dataType, NumericType)]
    save(raw.select(*numeric_cols).summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max"),
         "numeric_summary", rows=10)

    # ------------------------------------------------------------------
    # B. Colonnes dérivées (API DataFrame) puis vue SQL
    # ------------------------------------------------------------------
    base = (raw
            .withColumn("duration_min", (F.unix_timestamp("tpep_dropoff_datetime")
                                         - F.unix_timestamp("tpep_pickup_datetime")) / 60.0)
            .withColumn("speed_mph", F.when(F.col("duration_min") > 0,
                                            F.col("trip_distance") / (F.col("duration_min") / 60.0)))
            .withColumn("passengers", F.coalesce(F.col("passenger_count").cast("int"), F.lit(-1)))
            .withColumn("hour", F.hour("tpep_pickup_datetime"))
            .withColumn("weekday", F.date_format("tpep_pickup_datetime", "E"))
            .withColumn("dow_num", F.dayofweek("tpep_pickup_datetime"))
            .withColumn("pickup_date", F.to_date("tpep_pickup_datetime")))
    base.createOrReplaceTempView("base")

    # ------------------------------------------------------------------
    # C. Spark SQL : qualité des données (règles non exclusives)
    # ------------------------------------------------------------------
    rules = [
        ("prise_en_charge_hors_janvier_2025", OUT_OF_PERIOD),
        ("fare_nul_ou_negatif", "fare_amount <= 0"),
        ("fare_superieur_ou_egal_500", "fare_amount >= 500"),
        ("distance_nulle_ou_negative", "trip_distance <= 0"),
        ("distance_superieure_100_miles", "trip_distance > 100"),
        ("duree_nulle_ou_negative", "duration_min <= 0"),
        ("duree_superieure_24h", "duration_min > 1440"),
        ("vitesse_superieure_100_mph", "speed_mph > 100"),
        ("passagers_manquants", "passenger_count IS NULL"),
        ("passagers_zero", "passenger_count = 0"),
        ("passagers_superieur_6", "passenger_count > 6"),
        ("zone_invalide", BAD_ZONE),
        ("pourboire_negatif", "tip_amount < 0"),
        ("total_nul_ou_negatif", "total_amount <= 0"),
    ]
    sel = ", ".join(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS {name}" for name, cond in rules)
    cnt = spark.sql(f"SELECT {sel} FROM base").first().asDict()
    save(spark.createDataFrame(
        [Row(regle=n, nb_lignes=int(cnt[n] or 0), pct_lignes=round(100.0 * int(cnt[n] or 0) / n_raw, 3))
         for n, _ in rules], "regle string, nb_lignes long, pct_lignes double"),
        "data_quality_rules", rows=30)

    # ------------------------------------------------------------------
    # D. Nettoyage : chaque ligne est écartée par la PREMIÈRE règle qu'elle viole
    #    (comptes exclusifs : leur somme est égale au nombre de lignes supprimées)
    # ------------------------------------------------------------------
    removed_case = f"""CASE
        WHEN {OUT_OF_PERIOD} THEN 'R1_hors_janvier_2025'
        WHEN fare_amount <= 0 OR fare_amount >= 500 THEN 'R2_tarif_hors_0_500'
        WHEN {BAD_ZONE} THEN 'R3_zone_invalide'
        WHEN trip_distance <= 0 THEN 'R4_distance_nulle_ou_negative'
        WHEN duration_min <= 0 OR duration_min > 1440 THEN 'R5_duree_invalide'
        ELSE 'conservee' END"""
    cl = spark.sql(f"SELECT {removed_case} AS etape, COUNT(*) AS nb_lignes FROM base GROUP BY 1")
    cl = (cl.withColumn("pct_lignes", F.round(100.0 * F.col("nb_lignes") / F.lit(n_raw), 3))
            .orderBy(F.when(F.col("etape") == "conservee", 1).otherwise(0), "etape"))
    save(cl, "cleaning_summary")

    keep = ("tpep_pickup_datetime >= TIMESTAMP '%s' AND tpep_pickup_datetime < TIMESTAMP '%s' "
            "AND fare_amount > 0 AND fare_amount < 500 AND PULocationID BETWEEN %d AND %d "
            "AND DOLocationID BETWEEN %d AND %d AND trip_distance > 0 "
            "AND duration_min > 0 AND duration_min <= 1440"
            % (PERIOD_START, PERIOD_END, ZONE_MIN, ZONE_MAX, ZONE_MIN, ZONE_MAX))
    trips = (spark.sql(f"""SELECT VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                                  passengers, trip_distance, RatecodeID, payment_type, PULocationID,
                                  DOLocationID, fare_amount, tip_amount, tolls_amount, total_amount,
                                  congestion_surcharge, Airport_fee, cbd_congestion_fee,
                                  duration_min, speed_mph, hour, weekday, dow_num, pickup_date
                           FROM base WHERE {keep}""")
             .persist(StorageLevel.MEMORY_AND_DISK))
    n_clean = trips.count()
    trips.createOrReplaceTempView("trips")
    print(f"Courses conservées après nettoyage : {n_clean} sur {n_raw}")

    # Table officielle des zones (optionnelle : sans elle, seuls les identifiants sont affichés)
    try:
        zones = spark.read.csv(ZONE_LOOKUP_PATH, header=True, inferSchema=True)
        zones = zones.select(F.col("LocationID").cast("int").alias("LocationID"), "Borough", "Zone", "service_zone")
        print(f"Table des zones chargée : {zones.count()} zones")
    except Exception as exc:  # fichier absent dans HDFS
        print(f"ATTENTION : table des zones introuvable ({ZONE_LOOKUP_PATH}) : noms de zones non disponibles.")
        zones = spark.createDataFrame([], "LocationID int, Borough string, Zone string, service_zone string")
    zones.createOrReplaceTempView("zones")

    # ------------------------------------------------------------------
    # E. Indicateurs Spark SQL sur les courses nettoyées
    # ------------------------------------------------------------------
    queries = {
        "global_kpis": """
            SELECT COUNT(*) AS nb_trips,
                   ROUND(MIN(fare_amount),2) AS min_fare, ROUND(MAX(fare_amount),2) AS max_fare,
                   ROUND(AVG(fare_amount),2) AS avg_fare, ROUND(STDDEV(fare_amount),2) AS std_fare,
                   ROUND(PERCENTILE_APPROX(fare_amount,0.25),2) AS p25_fare,
                   ROUND(PERCENTILE_APPROX(fare_amount,0.5),2) AS median_fare,
                   ROUND(PERCENTILE_APPROX(fare_amount,0.75),2) AS p75_fare,
                   ROUND(PERCENTILE_APPROX(fare_amount,0.95),2) AS p95_fare,
                   ROUND(AVG(trip_distance),2) AS avg_distance,
                   ROUND(PERCENTILE_APPROX(trip_distance,0.5),2) AS median_distance,
                   ROUND(AVG(duration_min),2) AS avg_duration_min,
                   ROUND(PERCENTILE_APPROX(duration_min,0.5),2) AS median_duration_min,
                   ROUND(AVG(total_amount),2) AS avg_total, ROUND(AVG(tip_amount),2) AS avg_tip,
                   MIN(tpep_pickup_datetime) AS first_pickup, MAX(tpep_pickup_datetime) AS last_pickup
            FROM trips""",
        "trips_by_hour": """
            SELECT hour, COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(AVG(trip_distance),2) AS avg_distance,
                   ROUND(PERCENTILE_APPROX(speed_mph,0.5),2) AS median_speed_mph
            FROM trips GROUP BY hour ORDER BY hour""",
        "trips_by_weekday": """
            SELECT weekday, dow_num, COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(AVG(trip_distance),2) AS avg_distance
            FROM trips GROUP BY weekday, dow_num ORDER BY dow_num""",
        "trips_by_date": """
            SELECT pickup_date, COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY pickup_date ORDER BY pickup_date""",
        "hour_weekday_matrix": """
            SELECT weekday, dow_num, hour, COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY weekday, dow_num, hour ORDER BY dow_num, hour""",
        "rush_vs_offpeak": """
            SELECT CASE WHEN dow_num IN (1,7) THEN 'week-end'
                        WHEN hour IN (7,8,9,16,17,18,19) THEN 'semaine - heures de pointe'
                        ELSE 'semaine - hors pointe' END AS periode,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(PERCENTILE_APPROX(speed_mph,0.5),2) AS median_speed_mph
            FROM trips GROUP BY 1 ORDER BY 1""",
        "passenger_distribution": """
            SELECT passengers, COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare
            FROM trips GROUP BY passengers ORDER BY passengers""",
        "fare_distribution": """
            SELECT CASE WHEN fare_amount < 10 THEN '1_moins_de_10'
                        WHEN fare_amount < 20 THEN '2_10_a_20'
                        WHEN fare_amount < 30 THEN '3_20_a_30'
                        WHEN fare_amount < 50 THEN '4_30_a_50'
                        WHEN fare_amount < 100 THEN '5_50_a_100'
                        ELSE '6_100_et_plus' END AS tranche_usd,
                   COUNT(*) AS nb_trips, ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER (),2) AS pct_trips
            FROM trips GROUP BY 1 ORDER BY 1""",
        "distance_distribution": """
            SELECT CASE WHEN trip_distance < 1 THEN '1_moins_de_1'
                        WHEN trip_distance < 3 THEN '2_1_a_3'
                        WHEN trip_distance < 5 THEN '3_3_a_5'
                        WHEN trip_distance < 10 THEN '4_5_a_10'
                        WHEN trip_distance < 20 THEN '5_10_a_20'
                        ELSE '6_20_et_plus' END AS tranche_miles,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER (),2) AS pct_trips
            FROM trips GROUP BY 1 ORDER BY 1""",
        "duration_distribution": """
            SELECT CASE WHEN duration_min < 5 THEN '1_moins_de_5_min'
                        WHEN duration_min < 10 THEN '2_5_a_10_min'
                        WHEN duration_min < 20 THEN '3_10_a_20_min'
                        WHEN duration_min < 30 THEN '4_20_a_30_min'
                        WHEN duration_min < 60 THEN '5_30_a_60_min'
                        ELSE '6_60_min_et_plus' END AS tranche_duree,
                   COUNT(*) AS nb_trips, ROUND(AVG(fare_amount),2) AS avg_fare,
                   ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER (),2) AS pct_trips
            FROM trips GROUP BY 1 ORDER BY 1""",
        "tip_summary": """
            SELECT COUNT(*) AS nb_trips_carte,
                   ROUND(AVG(tip_amount),2) AS avg_tip,
                   ROUND(AVG(CASE WHEN fare_amount > 0 THEN 100.0*tip_amount/fare_amount END),2) AS avg_tip_pct_of_fare,
                   ROUND(100.0*AVG(CASE WHEN tip_amount > 0 THEN 1.0 ELSE 0.0 END),2) AS pct_trips_with_tip
            FROM trips WHERE payment_type = 1""",
        "fees_summary": """
            SELECT ROUND(100.0*AVG(CASE WHEN Airport_fee > 0 THEN 1.0 ELSE 0.0 END),2) AS pct_airport_fee,
                   ROUND(100.0*AVG(CASE WHEN cbd_congestion_fee > 0 THEN 1.0 ELSE 0.0 END),2) AS pct_cbd_congestion_fee,
                   ROUND(100.0*AVG(CASE WHEN congestion_surcharge > 0 THEN 1.0 ELSE 0.0 END),2) AS pct_congestion_surcharge,
                   ROUND(100.0*AVG(CASE WHEN tolls_amount > 0 THEN 1.0 ELSE 0.0 END),2) AS pct_tolls
            FROM trips""",
        "top_pickup_zones": """
            SELECT t.PULocationID AS zone_id, COALESCE(z.Zone, CONCAT('Zone ', t.PULocationID)) AS zone,
                   COALESCE(z.Borough, 'Inconnu') AS borough, COUNT(*) AS nb_trips,
                   ROUND(AVG(t.fare_amount),2) AS avg_fare
            FROM trips t LEFT JOIN zones z ON t.PULocationID = z.LocationID
            GROUP BY 1,2,3 ORDER BY nb_trips DESC LIMIT 20""",
        "top_dropoff_zones": """
            SELECT t.DOLocationID AS zone_id, COALESCE(z.Zone, CONCAT('Zone ', t.DOLocationID)) AS zone,
                   COALESCE(z.Borough, 'Inconnu') AS borough, COUNT(*) AS nb_trips,
                   ROUND(AVG(t.fare_amount),2) AS avg_fare
            FROM trips t LEFT JOIN zones z ON t.DOLocationID = z.LocationID
            GROUP BY 1,2,3 ORDER BY nb_trips DESC LIMIT 20""",
        "top_routes": """
            SELECT t.PULocationID AS pu_id, COALESCE(zp.Zone, CONCAT('Zone ', t.PULocationID)) AS pickup_zone,
                   t.DOLocationID AS do_id, COALESCE(zd.Zone, CONCAT('Zone ', t.DOLocationID)) AS dropoff_zone,
                   COUNT(*) AS nb_trips, ROUND(AVG(t.fare_amount),2) AS avg_fare
            FROM trips t LEFT JOIN zones zp ON t.PULocationID = zp.LocationID
                         LEFT JOIN zones zd ON t.DOLocationID = zd.LocationID
            GROUP BY 1,2,3,4 ORDER BY nb_trips DESC LIMIT 20""",
        "borough_summary": """
            SELECT COALESCE(z.Borough, 'Inconnu') AS borough, COUNT(*) AS nb_trips,
                   ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER (),2) AS pct_trips,
                   ROUND(AVG(t.fare_amount),2) AS avg_fare, ROUND(AVG(t.trip_distance),2) AS avg_distance
            FROM trips t LEFT JOIN zones z ON t.PULocationID = z.LocationID
            GROUP BY 1 ORDER BY nb_trips DESC""",
    }
    for name, sql in queries.items():
        save(spark.sql(sql), name)

    # ------------------------------------------------------------------
    # F. API DataFrame : libellés des codes et corrélations
    # ------------------------------------------------------------------
    def by_code(code_col, mapping, out_name, id_name):
        return (trips.withColumn("libelle", label(F.col(code_col), mapping))
                .groupBy(F.col(code_col).cast("int").alias(id_name), "libelle")
                .agg(F.count("*").alias("nb_trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                     F.round(F.avg("tip_amount"), 2).alias("avg_tip"))
                .withColumn("pct_trips", F.round(100.0 * F.col("nb_trips") / F.lit(n_clean), 2))
                .orderBy(id_name))

    save(by_code("payment_type", PAYMENT, "payment_types", "payment_type"), "payment_types")
    save(by_code("RatecodeID", RATECODE, "ratecodes", "ratecode_id"), "ratecodes")
    save(by_code("VendorID", VENDOR, "vendors", "vendor_id"), "vendors")

    pass_corr = spark.sql("SELECT CORR(fare_amount, passenger_count) AS c FROM trips").first()["c"]
    corr_rows = [
        Row(paire="fare_amount ~ trip_distance", correlation=round(trips.stat.corr("fare_amount", "trip_distance"), 4)),
        Row(paire="fare_amount ~ duration_min", correlation=round(trips.stat.corr("fare_amount", "duration_min"), 4)),
        Row(paire="fare_amount ~ passenger_count", correlation=round(pass_corr, 4) if pass_corr is not None else None),
    ]
    save(spark.createDataFrame(corr_rows, "paire string, correlation double"), "correlations")

    print(f"\nAnalyse descriptive terminée : {n_raw} lignes brutes, {n_clean} conservées.")
    print(f"Tableaux écrits dans {DESCRIPTIVE_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
