"""Exporte les tables Gold utiles aux dashboards vers PostgreSQL (schéma "serving").

    serving.kpi_daily        indicateurs par jour
    serving.hourly_profile   départs moyens par heure, semaine vs week-end
    serving.station_summary  une ligne par station (position, capacité, flux)
    serving.cube_trips       cube jour x heure x usager x type de vélo
    serving.model_metrics    résultats des modèles ML

Usage : run_spark.cmd spark\\serving\\export_serving.py
"""
import json
import sys

sys.path.insert(0, "/opt/project/spark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.serving import write_table

LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("export_serving").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
gold = lambda t: spark.read.format("delta").load(f"{LAKE}/gold/{t}")  # noqa: E731

# 1. Indicateurs par jour
write_table(gold("kpi_daily").toPandas(), "kpi_daily",
            comment="Indicateurs journaliers (trajets, durée, part abonnés, part vélos électriques)")

# 2. Profil horaire
flows = gold("station_flows_hourly")
nb_jours = flows.select("date", "is_weekend").distinct().groupBy("is_weekend").count()
profil = (
    flows.groupBy("is_weekend", "hour").agg(F.sum("departures").alias("departs"))
    .join(nb_jours, "is_weekend")
    .withColumn("departs_moyens_par_heure", F.round(F.col("departs") / F.col("count"), 1))
    .withColumn("type_jour", F.when(F.col("is_weekend"), "week-end").otherwise("semaine"))
    .select("type_jour", "hour", "departs_moyens_par_heure").orderBy("type_jour", "hour")
)
write_table(profil.toPandas(), "hourly_profile",
            comment="Départs moyens par heure sur l'ensemble du réseau, semaine vs week-end")

# 3. Résumé par station
resume = (
    flows.groupBy("station_id")
    .agg(
        F.first("name", ignorenulls=True).alias("name"),
        F.first("capacity", ignorenulls=True).alias("capacity"),
        F.first("lat", ignorenulls=True).alias("lat"),
        F.first("lon", ignorenulls=True).alias("lon"),
        F.sum("departures").alias("total_departs"),
        F.sum("arrivals").alias("total_arrivees"),
        F.sum("net_flow").alias("flux_net"),
    )
    .filter(F.col("lat").isNotNull())
)
write_table(resume.toPandas(), "station_summary",
            comment="Une ligne par station : position, capacité, départs, arrivées et flux net sur 3 mois")

# 4. Cube
write_table(gold("cube_trips").toPandas(), "cube_trips",
            comment="Cube : trajets par jour x heure x usager x type de vélo (NULL = tous)")

# 5. Résultats des modèles
with open(f"{LAKE}/models/resultats.json", encoding="utf-8") as f:
    import pandas as pd
    write_table(pd.DataFrame(json.load(f)), "model_metrics",
                comment="Comparaison des modèles (test sur septembre 2024)")

print("\nExport terminé.")
