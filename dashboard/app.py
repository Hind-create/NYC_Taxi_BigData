"""Dashboard Streamlit : visualisation des résultats calculés par Spark.

Il ne recalcule rien. Deux sources possibles (choix dans la barre latérale) :
  - les fichiers Parquet produits par Spark, exportés depuis HDFS dans dashboard/results/ ;
  - la base PostgreSQL alimentée par batch/load_to_postgres.py (variables PG_HOST, PG_PORT,
    PG_DB, PG_USER, PG_PASSWORD ; valeurs par défaut = docker-compose.yml, port hôte 5433).
"""
import glob
import os
import warnings
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "dashboard" / "results"
GROUPS = {"desc": "descriptive", "stream": "indicators"}  # préfixe PostgreSQL -> dossier exporté
DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]

st.set_page_config(page_title="NYC Taxi | Résultats Spark", page_icon="🚕", layout="wide")
st.markdown("""
<style>
.block-container {padding-top: 1.4rem; padding-bottom: 2rem;}
[data-testid="stMetric"] {background: rgba(120,120,120,.07); padding: 14px; border-radius: 12px;}
</style>
""", unsafe_allow_html=True)

st.title("🚕 NYC Taxi — Analyse descriptive")
st.caption("Résultats calculés avec Apache Spark (API DataFrame et Spark SQL) · Yellow Taxi · Janvier 2025")


# ----------------------------------------------------------------------------- chargement
def pg_connect():
    import psycopg2  # importé ici : facultatif si on utilise les fichiers exportés
    return psycopg2.connect(host=os.environ.get("PG_HOST", "localhost"),
                            port=int(os.environ.get("PG_PORT", "5433")),
                            dbname=os.environ.get("PG_DB", "nyctaxi"),
                            user=os.environ.get("PG_USER", "nyc"),
                            password=os.environ.get("PG_PASSWORD", "nyctaxi_dev"))


@st.cache_data(show_spinner=False)
def load_table(source: str, group: str, name: str):
    """Retourne un DataFrame pandas, ou None si le tableau n'existe pas."""
    if source == "PostgreSQL":
        try:
            conn = pg_connect()
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    return pd.read_sql(f'SELECT * FROM "{group}_{name}"', conn)
            finally:
                conn.close()
        except Exception:
            return None
    files = sorted(glob.glob(str(RESULTS_DIR / GROUPS[group] / name / "part-*.parquet")))
    if not files:
        return None
    return pd.concat([pd.read_parquet(p) for p in files], ignore_index=True)


source = st.sidebar.radio("Source des résultats", ["Fichiers Spark exportés", "PostgreSQL"])
source_key = "PostgreSQL" if source == "PostgreSQL" else "files"

DESC_TABLES = ["schema_missing", "numeric_summary", "data_quality_rules", "cleaning_summary", "global_kpis",
               "trips_by_hour", "trips_by_weekday", "trips_by_date", "hour_weekday_matrix", "rush_vs_offpeak",
               "passenger_distribution", "fare_distribution", "distance_distribution", "duration_distribution",
               "tip_summary", "fees_summary", "top_pickup_zones", "top_dropoff_zones", "top_routes",
               "borough_summary", "payment_types", "ratecodes", "vendors", "correlations"]
STREAM_TABLES = ["global_kpis", "cleaning_summary", "data_quality_rules", "data_quality_missing"]

desc = {n: load_table(source_key, "desc", n) for n in DESC_TABLES}
desc = {n: d for n, d in desc.items() if d is not None}
stream = {n: load_table(source_key, "stream", n) for n in STREAM_TABLES}
stream = {n: d for n, d in stream.items() if d is not None}

if not desc:
    st.warning("Aucun résultat de l'analyse descriptive n'est disponible pour cette source.")
    st.markdown("Lancer l'analyse Spark sur le cluster, puis exporter les résultats (ou charger PostgreSQL) :")
    st.code("docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 "
            "--conf spark.hadoop.dfs.replication=2 --conf spark.driver.host=spark-master "
            "--conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.memory=1g --conf spark.cores.max=4 "
            "/opt/app/batch/descriptive_analysis.py", language="powershell")
    st.code(".\\dashboard\\export_spark_results.ps1", language="powershell")
    st.stop()

page = st.sidebar.radio("Choisir une vue", ["Vue générale", "Qualité des données", "Analyse temporelle",
                                            "Tarifs, distances et durées", "Paiements et pourboires",
                                            "Zones et arrondissements", "Contrôle du flux Kafka → HDFS"])
st.sidebar.divider()
st.sidebar.success(f"{len(desc)} tableaux d'analyse chargés ({source})")


def show(frames, name, title, **kw):
    df = frames.get(name)
    if df is None:
        st.info(f"Le tableau `{name}` n'est pas disponible. Relancer l'analyse Spark puis l'export.")
        return None
    st.markdown(f"#### {title}")
    st.dataframe(df, use_container_width=True, hide_index=True, **kw)
    return df


def has(df):
    return df is not None and not df.empty


def fmt_int(x):
    return f"{int(x):,}".replace(",", " ")


# ----------------------------------------------------------------------------- vues
if page == "Vue générale":
    kpi = desc.get("global_kpis")
    if has(kpi):
        r = kpi.iloc[0]
        c = st.columns(5)
        c[0].metric("Courses analysées", fmt_int(r["nb_trips"]))
        c[1].metric("Tarif moyen", f"${r['avg_fare']:,.2f}")
        c[2].metric("Tarif médian", f"${r['median_fare']:,.2f}")
        c[3].metric("Distance moyenne", f"{r['avg_distance']:,.2f} mi")
        c[4].metric("Durée médiane", f"{r['median_duration_min']:,.1f} min")
        show(desc, "global_kpis", "Indicateurs globaux (tarif en USD, distance en miles)")
    cs = desc.get("cleaning_summary")
    if has(cs):
        st.markdown("#### Bilan du nettoyage (chaque ligne écartée par la première règle violée)")
        st.plotly_chart(px.bar(cs, x="etape", y="nb_lignes", text="pct_lignes", log_y=True,
                               labels={"etape": "Étape", "nb_lignes": "Nombre de lignes (échelle log)"}),
                        use_container_width=True)
    hourly = desc.get("trips_by_hour")
    if has(hourly):
        st.markdown("#### Courses par heure de prise en charge")
        st.plotly_chart(px.bar(hourly, x="hour", y="nb_trips",
                               labels={"hour": "Heure", "nb_trips": "Courses"}).update_layout(xaxis=dict(dtick=1)),
                        use_container_width=True)

elif page == "Qualité des données":
    st.subheader("Qualité des données (fichier brut, 20 colonnes)")
    miss = show(desc, "schema_missing", "Valeurs manquantes par colonne")
    if has(miss):
        st.plotly_chart(px.bar(miss[miss["nb_manquants"] > 0], x="colonne", y="pct_manquants",
                               labels={"colonne": "Colonne", "pct_manquants": "% de valeurs manquantes"}),
                        use_container_width=True)
    show(desc, "data_quality_rules", "Anomalies détectées par règle (non exclusives)")
    show(desc, "cleaning_summary", "Nettoyage : lignes écartées par la première règle violée")
    show(desc, "numeric_summary", "Statistiques des colonnes numériques (brut)")

elif page == "Analyse temporelle":
    st.subheader("Comportement temporel des courses")
    hourly = show(desc, "trips_by_hour", "Par heure")
    if has(hourly):
        c1, c2 = st.columns(2)
        c1.plotly_chart(px.bar(hourly, x="hour", y="nb_trips", labels={"hour": "Heure", "nb_trips": "Courses"})
                        .update_layout(xaxis=dict(dtick=1)), use_container_width=True)
        c2.plotly_chart(px.line(hourly, x="hour", y=["avg_fare", "median_speed_mph"], markers=True,
                                labels={"hour": "Heure", "value": "Valeur", "variable": "Mesure"})
                        .update_layout(xaxis=dict(dtick=1)), use_container_width=True)
    wk = show(desc, "trips_by_weekday", "Par jour de la semaine")
    if has(wk):
        st.plotly_chart(px.bar(wk, x="weekday", y="nb_trips", category_orders={"weekday": DAYS},
                               labels={"weekday": "Jour", "nb_trips": "Courses"}), use_container_width=True)
    daily = show(desc, "trips_by_date", "Par date")
    if has(daily):
        st.plotly_chart(px.line(daily, x="pickup_date", y="nb_trips", markers=True,
                                labels={"pickup_date": "Date", "nb_trips": "Courses"}), use_container_width=True)
    mat = desc.get("hour_weekday_matrix")
    if has(mat):
        st.markdown("#### Carte de chaleur : jour × heure")
        piv = mat.pivot_table(index="weekday", columns="hour", values="nb_trips", aggfunc="sum")
        piv = piv.reindex([d for d in DAYS if d in piv.index])
        st.plotly_chart(px.imshow(piv, aspect="auto", labels=dict(x="Heure", y="Jour", color="Courses")),
                        use_container_width=True)
    show(desc, "rush_vs_offpeak", "Heures de pointe, hors pointe et week-end")

elif page == "Tarifs, distances et durées":
    st.subheader("Tarifs, distances, durées et passagers")
    show(desc, "global_kpis", "Indicateurs globaux")
    for name, xcol, title in [("fare_distribution", "tranche_usd", "Distribution des tarifs (USD)"),
                              ("distance_distribution", "tranche_miles", "Distribution des distances (miles)"),
                              ("duration_distribution", "tranche_duree", "Distribution des durées"),
                              ("passenger_distribution", "passengers", "Passagers (-1 = valeur manquante)")]:
        df = show(desc, name, title)
        if has(df):
            st.plotly_chart(px.bar(df, x=xcol, y="nb_trips", labels={"nb_trips": "Courses"})
                            .update_xaxes(type="category"), use_container_width=True)
    show(desc, "correlations", "Corrélations avec le tarif (descriptif : aucune causalité)")

elif page == "Paiements et pourboires":
    st.subheader("Paiements, tarification et pourboires")
    pay = show(desc, "payment_types", "Types de paiement")
    if has(pay):
        st.plotly_chart(px.pie(pay, names="libelle", values="nb_trips"), use_container_width=True)
    show(desc, "tip_summary", "Pourboires (paiements par carte uniquement)")
    show(desc, "ratecodes", "Codes tarifaires")
    show(desc, "vendors", "Fournisseurs")
    show(desc, "fees_summary", "Part des courses avec frais ou péages (%)")
    st.caption("Pourboire, montant total et durée sont décrits ici mais ne seront pas utilisés pour prédire le tarif : "
               "ils ne sont connus qu'après la course (fuite de données).")

elif page == "Zones et arrondissements":
    st.subheader("Zones de départ, d'arrivée et arrondissements")
    st.caption("Les noms viennent de la table officielle Taxi Zone Lookup ; sans elle, seuls les identifiants s'affichent.")
    boro = show(desc, "borough_summary", "Arrondissements de départ")
    if has(boro):
        st.plotly_chart(px.bar(boro, x="borough", y="nb_trips", labels={"nb_trips": "Courses"}),
                        use_container_width=True)
    for name, title in [("top_pickup_zones", "Zones de départ les plus fréquentes"),
                        ("top_dropoff_zones", "Zones d'arrivée les plus fréquentes")]:
        df = show(desc, name, title)
        if has(df):
            st.plotly_chart(px.bar(df.sort_values("nb_trips"), x="nb_trips", y="zone", orientation="h",
                                   labels={"nb_trips": "Courses", "zone": "Zone"}), use_container_width=True)
    show(desc, "top_routes", "Trajets les plus fréquents")

else:
    st.subheader("Contrôle du flux Kafka → Spark Streaming → HDFS")
    st.caption("Résultats de batch/analytics_batch.py sur l'archive HDFS alimentée par Kafka "
               "(12 colonnes par événement). À comparer avec le fichier brut.")
    if not stream:
        st.info("Les tableaux de l'archive Kafka ne sont pas disponibles : exécuter analytics_batch.py puis l'export.")
    else:
        for n, t in [("global_kpis", "Indicateurs globaux de l'archive"),
                     ("cleaning_summary", "Bilan du nettoyage de l'archive"),
                     ("data_quality_rules", "Anomalies par règle"),
                     ("data_quality_missing", "Valeurs manquantes (12 colonnes archivées)")]:
            show(stream, n, t)

st.divider()
st.caption("Le dashboard ne recalcule pas les indicateurs : il visualise les résultats produits par les jobs Spark.")
