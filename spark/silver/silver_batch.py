"""Couche SILVER : données nettoyées, typées, dédoublonnées et pseudonymisées.

Lit la table Bronze (messages bruts) et produit 4 tables Delta :
    silver/trips            trajets valides
    silver/station_status   relevés temps réel des stations
    silver/stations         état actuel de chaque station (dernier événement CDC)
    silver/techniciens      techniciens pseudonymisés (RGPD)

Le job est rejouable : chaque exécution recalcule et remplace les tables Silver.
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LAKE = "/opt/project/lake"
SALT = os.getenv("SILVER_SALT", "citibike-salt-2026")   # sel de pseudonymisation

spark = SparkSession.builder.appName("silver_batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = spark.read.format("delta").load(f"{LAKE}/bronze/events")


def pseudo(col):
    """Pseudonymisation : hachage SHA-256 salé (irréversible sans le sel)."""
    return F.sha2(F.concat(F.lit(SALT), F.col(col).cast("string")), 256)


def write(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(f"{LAKE}/silver/{name}")
    n = spark.read.format("delta").load(f"{LAKE}/silver/{name}").count()
    print(f"silver/{name} : {n:,} lignes")
    return n


# ---------------------------------------------------------------- 1. TRAJETS
trip_schema = T.StructType([T.StructField(c, T.StringType()) for c in [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]])

trips_raw = (
    bronze.filter(F.col("topic") == "trips")
    .select(F.from_json("value", trip_schema).alias("t"), "ingestion_ts")
    .select("t.*", "ingestion_ts")
)

# Chemin batch (Lambda) : l'historique chargé depuis les CSV, s'il existe
HISTORY = f"{LAKE}/bronze/trips_history"
if DeltaTable.isDeltaTable(spark, HISTORY):
    history = spark.read.format("delta").load(HISTORY).select(*trip_schema.fieldNames(), "ingestion_ts")
    trips_raw = trips_raw.unionByName(history)
    print("Historique batch trouvé : fusion avec les trajets reçus par Kafka")

n_raw = trips_raw.count()

trips = (
    trips_raw
    # typage
    .withColumn("started_at", F.to_timestamp("started_at"))
    .withColumn("ended_at", F.to_timestamp("ended_at"))
    .withColumn("start_lat", F.col("start_lat").cast("double"))
    .withColumn("start_lng", F.col("start_lng").cast("double"))
    .withColumn("end_lat", F.col("end_lat").cast("double"))
    .withColumn("end_lng", F.col("end_lng").cast("double"))
    .withColumn("duration_min",
                (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60.0)
    # nettoyage
    .filter(F.col("ride_id").isNotNull())
    .filter(F.col("start_station_id").isNotNull() & F.col("end_station_id").isNotNull())
    .filter(F.col("started_at").isNotNull() & F.col("ended_at").isNotNull())
    .filter((F.col("duration_min") >= 1) & (F.col("duration_min") <= 24 * 60))
    .filter(F.col("start_lat").between(40.4, 41.0) & F.col("start_lng").between(-74.3, -73.6))
    # dédoublonnage (un trajet rejoué deux fois n'est gardé qu'une fois)
    .dropDuplicates(["ride_id"])
    # RGPD : pseudonymisation de l'identifiant et coordonnées arrondies (~100 m)
    .withColumn("ride_id", pseudo("ride_id"))
    .withColumn("start_lat", F.round("start_lat", 3))
    .withColumn("start_lng", F.round("start_lng", 3))
    .withColumn("end_lat", F.round("end_lat", 3))
    .withColumn("end_lng", F.round("end_lng", 3))
    # colonnes utiles pour la suite
    .withColumn("trip_date", F.to_date("started_at"))
    .withColumn("start_hour", F.hour("started_at"))
)
n_trips = write(trips, "trips")
print(f"   ({n_raw:,} trajets en Bronze, {n_raw - n_trips:,} rejetés ou doublons)")

# ---------------------------------------------------------------- 2. RELEVÉS GBFS
status_schema = T.StructType([
    T.StructField("station_id", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_ebikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("num_bikes_disabled", T.IntegerType()),
    T.StructField("num_docks_disabled", T.IntegerType()),
    T.StructField("is_renting", T.IntegerType()),
    T.StructField("is_returning", T.IntegerType()),
    T.StructField("last_reported", T.LongType()),
    T.StructField("snapshot_ts", T.LongType()),
])

status = (
    bronze.filter(F.col("topic") == "gbfs_station_status")
    .select(F.from_json("value", status_schema).alias("s"), "ingestion_ts")
    .select("s.*", "ingestion_ts")
    .withColumn("last_reported", F.to_timestamp(F.from_unixtime("last_reported")))
    .withColumn("snapshot_ts", F.to_timestamp(F.from_unixtime("snapshot_ts")))
    .filter(F.col("station_id").isNotNull())
    .filter((F.col("num_bikes_available") >= 0) & (F.col("num_docks_available") >= 0))
    .dropDuplicates(["station_id", "snapshot_ts"])
)
write(status, "station_status")

# ---------------------------------------------------------------- 3 et 4. CDC
cdc_schema_stations = T.StructType([
    T.StructField("op", T.StringType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("after", T.StructType([
        T.StructField("station_id", T.StringType()),
        T.StructField("short_name", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("capacity", T.IntegerType()),
        T.StructField("region_id", T.StringType()),
    ])),
])


def latest_state(topic, schema, key):
    """Garde le dernier événement CDC de chaque clé (état actuel de la table)."""
    events = (
        bronze.filter(F.col("topic") == topic)
        .select(F.from_json("value", schema).alias("e"))
        .select("e.op", "e.ts_ms", "e.after.*")
        .filter(F.col(key).isNotNull())
    )
    w = Window.partitionBy(key).orderBy(F.col("ts_ms").desc())
    return (
        events.withColumn("rn", F.row_number().over(w))
        .filter((F.col("rn") == 1) & (F.col("op") != "d"))
        .drop("rn", "op")
        .withColumn("cdc_ts", F.to_timestamp(F.from_unixtime(F.col("ts_ms") / 1000)))
        .drop("ts_ms")
    )


stations = latest_state("cdc.public.stations", cdc_schema_stations, "station_id") \
    .filter(F.col("capacity") > 0)
write(stations, "stations")

cdc_schema_tech = T.StructType([
    T.StructField("op", T.StringType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("after", T.StructType([
        T.StructField("technicien_id", T.IntegerType()),
        T.StructField("nom", T.StringType()),
        T.StructField("prenom", T.StringType()),
        T.StructField("telephone", T.StringType()),
        T.StructField("zone", T.StringType()),
    ])),
])

techniciens = (
    latest_state("cdc.public.techniciens", cdc_schema_tech, "technicien_id")
    # RGPD : nom, prénom et téléphone ne sortent jamais en clair de Bronze
    .withColumn("technicien_pseudo", pseudo("technicien_id"))
    .drop("nom", "prenom", "telephone", "technicien_id")
)
write(techniciens, "techniciens")

print("\nSilver terminé.")
