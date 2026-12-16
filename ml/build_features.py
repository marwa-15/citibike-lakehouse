"""Construit la table des features ML : gold/ml_features.

Une ligne = une station x une heure, y compris les heures sans aucun trajet
(sinon le modèle ne verrait jamais les heures creuses).

Cibles (ce qu'on veut prévoir pour l'heure SUIVANTE) :
    target_departures   nombre de départs dans l'heure suivante
    target_arrivals     nombre d'arrivées dans l'heure suivante
Le flux net prévu (arrivées - départs) permet ensuite d'estimer le nombre de
vélos dans 1 h : vélos_maintenant (flux GBFS temps réel) + flux_net_prévu.

Features : uniquement des informations connues à l'heure t (pas de fuite de données).

Usage : run_spark.cmd ml\\build_features.py
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("build_features").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

flows = spark.read.format("delta").load(f"{LAKE}/gold/station_flows_hourly") \
    .select("station_id", F.col("window_start").alias("hour_ts"), "departures", "arrivals")
trips = spark.read.format("delta").load(f"{LAKE}/silver/trips")
# jointure sur le code court de la station (format utilisé dans les trajets, ex. "5905.14")
stations = spark.read.format("delta").load(f"{LAKE}/silver/stations") \
    .dropDuplicates(["short_name"]) \
    .select(F.col("short_name").alias("station_id"), "capacity")

# 1. Grille complète station x heure (les heures sans trajet valent 0)
bornes = flows.agg(F.min("hour_ts").alias("debut"), F.max("hour_ts").alias("fin")).first()
heures = spark.sql(
    f"SELECT explode(sequence(timestamp'{bornes.debut}', timestamp'{bornes.fin}', "
    f"interval 1 hour)) AS hour_ts"
)
liste_stations = flows.select("station_id").distinct()
grille = liste_stations.crossJoin(heures)

base = (
    grille.join(flows, ["station_id", "hour_ts"], "left")
    .fillna(0, subset=["departures", "arrivals"])
)

# 2. Caractéristiques fixes des stations (position moyenne des départs, capacité)
position = trips.groupBy(F.col("start_station_id").alias("station_id")).agg(
    F.avg("start_lat").alias("lat"), F.avg("start_lng").alias("lon"))
base = (
    base.join(position, "station_id", "left")
    .join(stations, "station_id", "left")
    .withColumn("capacity_known", F.col("capacity").isNotNull().cast("int"))
    .fillna(0, subset=["capacity", "lat", "lon"])
)

# 3. Décalages temporels (lags) et cibles (lead)
w = Window.partitionBy("station_id").orderBy("hour_ts")
features = (
    base
    # ce qui s'est passé pendant l'heure t et les heures d'avant
    .withColumn("dep_lag1", F.lag("departures", 1).over(w))
    .withColumn("arr_lag1", F.lag("arrivals", 1).over(w))
    .withColumn("dep_same_hour_yesterday", F.lag("departures", 23).over(w))
    .withColumn("arr_same_hour_yesterday", F.lag("arrivals", 23).over(w))
    .withColumn("dep_same_hour_last_week", F.lag("departures", 167).over(w))
    .withColumn("arr_same_hour_last_week", F.lag("arrivals", 167).over(w))
    .withColumn("dep_last_3h", F.sum("departures").over(w.rowsBetween(-2, 0)))
    .withColumn("arr_last_3h", F.sum("arrivals").over(w.rowsBetween(-2, 0)))
    # cibles : l'heure suivante
    .withColumn("target_departures", F.lead("departures", 1).over(w))
    .withColumn("target_arrivals", F.lead("arrivals", 1).over(w))
    # calendrier de l'heure à prévoir
    .withColumn("target_ts", F.col("hour_ts") + F.expr("INTERVAL 1 HOUR"))
    .withColumn("target_hour", F.hour("target_ts"))
    .withColumn("target_dow", F.dayofweek("target_ts"))
    .withColumn("target_weekend", F.col("target_dow").isin(1, 7).cast("int"))
    .withColumn("date", F.to_date("hour_ts"))
    # on retire les lignes sans historique d'une semaine ou sans cible
    .dropna(subset=["dep_same_hour_last_week", "target_departures"])
)

features.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .partitionBy("date").save(f"{LAKE}/gold/ml_features")

result = spark.read.format("delta").load(f"{LAKE}/gold/ml_features")
print(f"\ngold/ml_features : {result.count():,} lignes, "
      f"{result.select('station_id').distinct().count():,} stations")
result.select("station_id", "hour_ts", "departures", "dep_lag1",
              "dep_same_hour_yesterday", "target_departures", "target_hour").show(5)
