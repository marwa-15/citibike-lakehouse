"""CHEMIN SPEED : scoring temps réel des stations et alertes de rééquilibrage.

À chaque cycle :
  1. lit dans Bronze le DERNIER relevé temps réel GBFS de chaque station (vélos présents) ;
  2. prend l'état de la demande de la station à la même heure et au même jour de la
     semaine que maintenant (heure de New York), dans les features issues des trajets ;
  3. prévoit avec les modèles GBT les départs et les arrivées de l'heure suivante ;
  4. calcule : vélos_dans_1h = vélos_maintenant + arrivées_prévues - départs_prévus ;
  5. classe la station : "vide" (< 10 % de la capacité), "pleine" (> 90 %) ou "ok".

Résultats : gold/station_risk (Delta) et serving.station_risk + historique (PostgreSQL),
lus par Grafana.

Usage : run_spark.cmd spark\\speed\\score_stations.py            (un seul calcul)
        run_spark.cmd spark\\speed\\score_stations.py --loop 60  (toutes les 60 s)
"""
import argparse
import sys
import time

sys.path.insert(0, "/opt/project/spark")

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.serving import write_table

LAKE = "/opt/project/lake"
SEUIL_VIDE, SEUIL_PLEINE = 0.10, 0.90

parser = argparse.ArgumentParser()
parser.add_argument("--loop", type=int, default=0, help="secondes entre deux calculs (0 = une fois)")
args = parser.parse_args()

spark = SparkSession.builder.appName("score_stations").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

model_dep = PipelineModel.load(f"{LAKE}/models/gbt_departures")
model_arr = PipelineModel.load(f"{LAKE}/models/gbt_arrivals")

stations = spark.read.format("delta").load(f"{LAKE}/silver/stations") \
    .select("station_id", F.col("short_name").alias("code"), "name", "capacity", "lat", "lon")
features = spark.read.format("delta").load(f"{LAKE}/gold/ml_features").cache()

status_schema = T.StructType([
    T.StructField("station_id", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("snapshot_ts", T.LongType()),
])


def score_once():
    # 1. Dernier relevé GBFS par station (directement dans Bronze : donnée la plus fraîche)
    w = Window.partitionBy("station_id").orderBy(F.col("snapshot_ts").desc())
    live = (
        spark.read.format("delta").load(f"{LAKE}/bronze/events")
        .filter(F.col("topic") == "gbfs_station_status")
        .select(F.from_json("value", status_schema).alias("s")).select("s.*")
        .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        .withColumn("gbfs_snapshot_ts", F.to_timestamp(F.from_unixtime("snapshot_ts")))
        .drop("snapshot_ts")
    )

    # 2. Heure de référence : même jour de semaine et même heure qu'à New York maintenant
    now_ny = spark.sql(
        "SELECT from_utc_timestamp(current_timestamp(), 'America/New_York') AS t").first().t
    dow = (now_ny.isoweekday() % 7) + 1          # convention Spark : 1 = dimanche
    ref = (
        features.filter((F.dayofweek("hour_ts") == dow) & (F.hour("hour_ts") == now_ny.hour))
        .agg(F.max("hour_ts").alias("h")).first().h
    )
    etat = features.filter(F.col("hour_ts") == ref)

    # 3. Prévisions de l'heure suivante
    pred = (
        model_arr.transform(
            model_dep.transform(etat).withColumnRenamed("prediction", "pred_departs")
            .drop("features"))
        .withColumnRenamed("prediction", "pred_arrivees")
        .select(F.col("station_id").alias("code"),
                F.greatest(F.col("pred_departs"), F.lit(0.0)).alias("pred_departs"),
                F.greatest(F.col("pred_arrivees"), F.lit(0.0)).alias("pred_arrivees"))
    )

    # 4. et 5. Combinaison avec le temps réel et classement
    risk = (
        live.join(stations, "station_id")
        .join(pred, "code", "left")
        .fillna(0.0, subset=["pred_departs", "pred_arrivees"])
        .filter(F.col("capacity") > 0)
        .withColumn("bikes_now", F.col("num_bikes_available"))
        .withColumn("bikes_pred_1h", F.round(F.least(F.col("capacity").cast("double"),
                    F.greatest(F.lit(0.0), F.col("bikes_now") + F.col("pred_arrivees")
                               - F.col("pred_departs"))), 1))
        .withColumn("taux_pred_1h", F.round(F.col("bikes_pred_1h") / F.col("capacity"), 3))
        .withColumn("risk", F.when(F.col("taux_pred_1h") < SEUIL_VIDE, "vide")
                    .when(F.col("taux_pred_1h") > SEUIL_PLEINE, "pleine").otherwise("ok"))
        .withColumn("risk_level", F.when(F.col("risk") == "vide", 1)
                    .when(F.col("risk") == "pleine", 2).otherwise(0))
        .withColumn("pred_departs", F.round("pred_departs", 2))
        .withColumn("pred_arrivees", F.round("pred_arrivees", 2))
        .withColumn("scored_at", F.date_trunc("second", F.current_timestamp()))
        .withColumn("reference_hour", F.lit(ref))
        .select("scored_at", "station_id", "code", "name", "lat", "lon", "capacity",
                "bikes_now", "pred_departs", "pred_arrivees", "bikes_pred_1h",
                "taux_pred_1h", "risk", "risk_level", "gbfs_snapshot_ts", "reference_hour")
    )

    risk.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(f"{LAKE}/gold/station_risk")
    pdf = spark.read.format("delta").load(f"{LAKE}/gold/station_risk").toPandas()
    write_table(pdf, "station_risk", "replace",
                comment="Dernier scoring : vélos prévus dans 1 h et risque par station")
    write_table(pdf, "station_risk_history", "append",
                comment="Historique des scorings (une série par cycle)")

    c = pdf["risk"].value_counts().to_dict()
    print(f"[{time.strftime('%H:%M:%S')}] heure NY {now_ny:%a %H:%M} | référence {ref} | "
          f"{len(pdf)} stations : {c.get('vide', 0)} bientôt vides, "
          f"{c.get('pleine', 0)} bientôt pleines, {c.get('ok', 0)} ok")


score_once()
while args.loop > 0:
    time.sleep(args.loop)
    score_once()
