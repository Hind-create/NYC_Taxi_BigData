"""Restitution : charge les tableaux Spark (Parquet dans HDFS) dans PostgreSQL via JDBC.

Tables créées :  desc_<tableau>   <- /taxi/results/descriptive/<tableau>   (analyse descriptive complète)
                 stream_<tableau> <- /taxi/results/indicators/<tableau>    (contrôle de l'archive Kafka)

Usage : load_to_postgres.py            écrit dans PostgreSQL
        load_to_postgres.py --dry-run  liste les tableaux trouvés sans écrire
Variables facultatives : PG_JDBC_URL, POSTGRES_USER, POSTGRES_PASSWORD (valeurs par défaut = docker-compose.yml).
"""
import os
import sys

from pyspark.sql import SparkSession

from common import DESCRIPTIVE_PATH, INDICATORS_PATH

PG_URL = os.environ.get("PG_JDBC_URL", "jdbc:postgresql://postgres:5432/nyctaxi")
PG_USER = os.environ.get("POSTGRES_USER", "nyc")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "nyctaxi_dev")
GROUPS = [("desc", DESCRIPTIVE_PATH), ("stream", INDICATORS_PATH)]


def list_tables(spark, base):
    """Noms des sous-dossiers (un par tableau) d'un dossier HDFS ou local."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(base)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return []
    return sorted(s.getPath().getName() for s in fs.listStatus(path) if s.isDirectory())


def main():
    dry_run = "--dry-run" in sys.argv
    spark = SparkSession.builder.appName("NYC-Taxi-Load-PostgreSQL").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    total = 0
    for prefix, base in GROUPS:
        names = list_tables(spark, base)
        if not names:
            print(f"Aucun tableau dans {base} (job correspondant non exécuté) : ignoré.")
            continue
        for name in names:
            df = spark.read.parquet(f"{base}/{name}")
            table = f"{prefix}_{name}"
            if dry_run:
                print(f"[dry-run] {table} <- {base}/{name} : {df.count()} lignes, colonnes {df.columns}")
            else:
                (df.write.format("jdbc")
                   .option("url", PG_URL).option("dbtable", table)
                   .option("user", PG_USER).option("password", PG_PASSWORD)
                   .option("driver", "org.postgresql.Driver")
                   .mode("overwrite").save())
                print(f"Table {table} écrite : {df.count()} lignes")
            total += 1
    print(f"{total} tableaux traités." if total else "Rien à charger : lancer d'abord l'analyse Spark.")
    spark.stop()


if __name__ == "__main__":
    main()
