"""Couche GOLD (chemin batch) : tables agrégées orientées métier.

Produit 4 tables Delta, consommées par le SQL, le ML et les dashboards :
    gold/station_flows_hourly    départs, arrivées, flux net par station et par heure
    gold/station_status_hourly   occupation moyenne des stations par heure (flux GBFS)
    gold/kpi_daily               indicateurs par jour
    gold/cube_trips              cube : trajets selon jour x heure x usager x type de vélo
"""
import sys

sys.path.insert(0, "/opt/project/spark")   # pour importer la logique partagée

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.indicators import station_flows, trip_events

LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("gold_batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

trips = spark.read.format("delta").load(f"{LAKE}/silver/trips")
status = spark.read.format("delta").load(f"{LAKE}/silver/station_status")
stations = spark.read.format("delta").load(f"{LAKE}/silver/stations")
# Les trajets identifient les stations par leur code court (ex. "5905.14"), alors que le
# flux GBFS utilise un identifiant long (UUID) : on prépare les deux clés de jointure.
stations_by_code = stations.dropDuplicates(["short_name"]).select(
    F.col("short_name").alias("station_id"), "name", "capacity", "lat", "lon")
stations_by_uuid = stations.select("station_id", "capacity")


def write(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(f"{LAKE}/gold/{name}")
    n = spark.read.format("delta").load(f"{LAKE}/gold/{name}").count()
    print(f"gold/{name} : {n:,} lignes")


# ---------------------------------------------------- 1. Flux par station et par heure
flows = (
    station_flows(trip_events(trips), "1 hour")
    .withColumn("date", F.to_date("window_start"))
    .withColumn("hour", F.hour("window_start"))
    .withColumn("day_of_week", F.dayofweek("window_start"))      # 1 = dimanche
    .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
    .join(stations_by_code, "station_id", "left")
)
write(flows, "station_flows_hourly")

# ---------------------------------------------------- 2. Occupation des stations (GBFS)
occupation = (
    status.join(stations_by_uuid, "station_id")
    .withColumn("hour_ts", F.date_trunc("hour", "snapshot_ts"))
    .groupBy("station_id", "hour_ts")
    .agg(
        F.avg("num_bikes_available").alias("avg_bikes"),
        F.avg("num_docks_available").alias("avg_docks"),
        F.first("capacity").alias("capacity"),
        F.avg(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)).alias("pct_time_empty"),
        F.avg(F.when(F.col("num_docks_available") == 0, 1).otherwise(0)).alias("pct_time_full"),
    )
    .withColumn("occupancy_rate", F.round(F.col("avg_bikes") / F.col("capacity"), 3))
)
write(occupation, "station_status_hourly")

# ---------------------------------------------------- 3. Indicateurs par jour
kpi = (
    trips.groupBy("trip_date")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
        F.round(F.avg(F.when(F.col("member_casual") == "member", 1).otherwise(0)), 3)
            .alias("pct_members"),
        F.round(F.avg(F.when(F.col("rideable_type") == "electric_bike", 1).otherwise(0)), 3)
            .alias("pct_ebikes"),
        F.countDistinct("start_station_id").alias("active_stations"),
    )
    .orderBy("trip_date")
)
write(kpi, "kpi_daily")

# ---------------------------------------------------- 4. Cube analytique (GROUP BY CUBE)
trips.withColumn("day_of_week", F.dayofweek("started_at")).createOrReplaceTempView("trips")
cube = spark.sql("""
    SELECT
        day_of_week,
        start_hour,
        member_casual,
        rideable_type,
        COUNT(*)                     AS trips,
        ROUND(AVG(duration_min), 1)  AS avg_duration_min
    FROM trips
    GROUP BY CUBE(day_of_week, start_hour, member_casual, rideable_type)
""")
# Une valeur NULL dans une dimension signifie "toutes les valeurs" (sous-total du cube)
write(cube, "cube_trips")

print("\nGold terminé.")
