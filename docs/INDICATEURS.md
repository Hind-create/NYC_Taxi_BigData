# Indicateurs de l'analyse descriptive

Produits par `batch/descriptive_analysis.py` (fichier brut, 20 colonnes) et écrits dans `/taxi/results/descriptive/`. Dans PostgreSQL, chaque tableau s'appelle `desc_<nom>`. Les tableaux marqués (API) sont calculés avec l'API DataFrame de PySpark, les autres avec Spark SQL.

| Tableau | Contenu | À interpréter dans le rapport |
|---|---|---|
| `schema_missing` (API) | type et valeurs manquantes des 20 colonnes | colonnes à 15,54 % de manquants (`passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, `Airport_fee`) : mêmes lignes ? conséquences pour le modèle |
| `numeric_summary` (API) | count, moyenne, écart-type, min, quartiles, max des colonnes numériques | valeurs extrêmes, asymétrie (moyenne contre médiane) |
| `data_quality_rules` | anomalies comptées règle par règle (non exclusives) | importance de chaque type d'anomalie |
| `cleaning_summary` | lignes écartées par la première règle violée (R1 à R5) et lignes conservées | impact du nettoyage, justification des seuils |
| `global_kpis` | nombre de courses, tarif (min, max, moyenne, écart-type, quartiles, P95), distance, durée, montant total, pourboire, période | niveau et dispersion du tarif |
| `trips_by_hour` | courses, tarif moyen, distance moyenne et vitesse médiane par heure | pointes de demande, effet de la circulation sur la vitesse |
| `trips_by_weekday` | courses, tarif moyen, distance moyenne par jour | semaine contre week-end |
| `trips_by_date` | courses et tarif moyen par date | jours atypiques (jours fériés, météo) |
| `hour_weekday_matrix` | courses et tarif moyen par jour et heure | carte de chaleur de la demande |
| `rush_vs_offpeak` | semaine (pointe, hors pointe) et week-end | différence de demande, de tarif et de vitesse |
| `passenger_distribution` | courses par nombre de passagers (-1 = manquant) | poids des courses individuelles |
| `fare_distribution`, `distance_distribution`, `duration_distribution` | répartition en tranches avec pourcentages | forme des distributions, queue longue |
| `tip_summary` | pourboire moyen, pourcentage du tarif et part des courses avec pourboire (carte uniquement) | comportement des clients (descriptif seulement) |
| `fees_summary` | part des courses avec frais d'aéroport, de congestion (CBD, nouveauté 2025) ou péages | poids des suppléments dans le prix total |
| `payment_types`, `ratecodes`, `vendors` (API) | courses, tarif et pourboire moyens par code, avec libellés du dictionnaire TLC | tarifs particuliers (JFK, négocié), qualité du renseignement |
| `top_pickup_zones`, `top_dropoff_zones`, `top_routes` | zones et trajets les plus fréquents, avec noms et arrondissements | concentration géographique |
| `borough_summary` | courses, part, tarif et distance moyens par arrondissement de départ | poids de Manhattan, aéroports |
| `correlations` (API) | corrélations du tarif avec distance, durée et passagers | variables explicatives candidates ; corrélation n'est pas causalité |

Les tableaux de `batch/analytics_batch.py` (archive Kafka, 12 colonnes) sont écrits dans `/taxi/results/indicators/` et chargés dans PostgreSQL sous le nom `stream_<nom>`. Ils servent à contrôler le flux Kafka -> Spark -> HDFS (comptes, doublons, qualité de l'archive).

**Fuite de données.** Pourboire, montant total, durée, vitesse, distance d'arrivée et heure de dépose sont connus seulement après la course. Ils sont décrits ici mais ne doivent pas être utilisés pour prédire `fare_amount`.
