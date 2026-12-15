"""Logique métier PARTAGÉE par le chemin batch et le chemin speed (architecture Lambda).

Le principal risque de Lambda est de coder deux fois la même logique. Ici, les deux
chemins appellent les mêmes fonctions : seule la taille de la fenêtre change
(1 heure pour le batch, quelques minutes pour le speed).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def trip_events(trips: DataFrame) -> DataFrame:
    """Transforme chaque trajet en deux événements : un départ et une arrivée.

    Fonctionne en batch comme en streaming (simple union, sans jointure).
    """
    departs = trips.select(
        F.col("start_station_id").alias("station_id"),
        F.col("started_at").alias("event_ts"),
        F.lit(1).alias("departure"),
        F.lit(0).alias("arrival"),
        F.when(F.col("member_casual") == "member", 1).otherwise(0).alias("member_departure"),
        F.when(F.col("rideable_type") == "electric_bike", 1).otherwise(0).alias("ebike_departure"),
    )
    arrivees = trips.select(
        F.col("end_station_id").alias("station_id"),
        F.col("ended_at").alias("event_ts"),
        F.lit(0).alias("departure"),
        F.lit(1).alias("arrival"),
        F.lit(0).alias("member_departure"),
        F.lit(0).alias("ebike_departure"),
    )
    return departs.unionByName(arrivees)


def station_flows(events: DataFrame, window: str) -> DataFrame:
    """Départs, arrivées et flux net par station et par fenêtre de temps."""
    return (
        events.groupBy("station_id", F.window("event_ts", window).alias("w"))
        .agg(
            F.sum("departure").alias("departures"),
            F.sum("arrival").alias("arrivals"),
            F.sum("member_departure").alias("member_departures"),
            F.sum("ebike_departure").alias("ebike_departures"),
        )
        .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
        .withColumn("window_start", F.col("w.start"))
        .withColumn("window_end", F.col("w.end"))
        .drop("w")
    )
