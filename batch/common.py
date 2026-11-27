"""Constantes et fonctions partagées par les jobs batch et streaming."""
import os

# Racine HDFS (surchargeable pour les tests locaux : export TAXI_BASE=file:///tmp/taxi)
BASE = os.environ.get("TAXI_BASE", "hdfs://namenode:9000/taxi")

RAW_PATH = os.environ.get("TAXI_RAW_PATH", f"{BASE}/raw")                 # Parquet brut TLC (20 colonnes)
ZONE_LOOKUP_PATH = f"{BASE}/ref/taxi_zone_lookup.csv"                        # table officielle des zones TLC
HISTORY_PATH = f"{BASE}/stream/raw"             # archive Kafka -> HDFS (12 colonnes)
DESCRIPTIVE_PATH = f"{BASE}/results/descriptive"  # analyse descriptive complète (descriptive_analysis.py)
INDICATORS_PATH = f"{BASE}/results/indicators"  # indicateurs sur l'archive Kafka (analytics_batch.py)
METRICS_PATH = f"{BASE}/results/ml_metrics"     # métriques ML (semaine 3)
MODEL_PATH = f"{BASE}/models/fare_model_v1"     # PipelineModel sauvegardé (semaine 3)
PRED_PATH = f"{BASE}/stream/predictions"        # prédictions temps réel (semaine 4)
PRED_CHECKPOINT = f"{BASE}/stream/checkpoint_predictions"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "taxi-trips"

# Période couverte par le dataset (janvier 2025) et plage des identifiants de zones TLC
PERIOD_START = "2025-01-01"
PERIOD_END = "2025-02-01"
ZONE_MIN, ZONE_MAX = 1, 265

COLUMNS = ["event_id", "event_timestamp", "source_row_number", "VendorID",
           "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
           "trip_distance", "PULocationID", "DOLocationID", "fare_amount", "total_amount"]


def clean_trips(df):
    """Règles de nettoyage appliquées avant les indicateurs et l'entraînement.
    R1 fare_amount > 0 | R2 fare_amount < 500 | R3 zones de départ et d'arrivée
    entre 1 et 265 | R4 date de prise en charge non nulle."""
    from pyspark.sql import functions as F
    return (
        df.filter(F.col("fare_amount") > 0)
          .filter(F.col("fare_amount") < 500)
          .filter(F.col("PULocationID").between(ZONE_MIN, ZONE_MAX))
          .filter(F.col("DOLocationID").between(ZONE_MIN, ZONE_MAX))
          .filter(F.col("tpep_pickup_datetime").isNotNull())
    )


def quality_rules():
    """Règles d'anomalies comptées (non exclusives : une ligne peut en cumuler plusieurs).
    Retourne une liste (nom, expression SQL vraie si la ligne est anormale)."""
    return [
        ("fare_nul_ou_negatif", "fare_amount <= 0"),
        ("fare_superieur_ou_egal_500", "fare_amount >= 500"),
        ("distance_nulle_ou_manquante", "trip_distance IS NULL OR trip_distance <= 0"),
        ("passagers_zero_ou_manquant", "passenger_count IS NULL OR passenger_count = 0"),
        ("zone_invalide_ou_manquante",
         f"PULocationID IS NULL OR DOLocationID IS NULL OR PULocationID NOT BETWEEN {ZONE_MIN} AND {ZONE_MAX} "
         f"OR DOLocationID NOT BETWEEN {ZONE_MIN} AND {ZONE_MAX}"),
        ("depose_avant_prise_en_charge", "tpep_dropoff_datetime < tpep_pickup_datetime"),
        ("prise_en_charge_hors_periode",
         f"tpep_pickup_datetime < TIMESTAMP '{PERIOD_START}' OR tpep_pickup_datetime >= TIMESTAMP '{PERIOD_END}'"),
    ]
