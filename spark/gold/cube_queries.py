"""Exemples de requêtes analytiques Spark SQL sur la couche Gold (le "cube").

Usage : run_spark.cmd spark\\gold\\cube_queries.py
"""
from pyspark.sql import SparkSession

LAKE = "/opt/project/lake/gold"

spark = SparkSession.builder.appName("cube_queries").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for t in ["station_flows_hourly", "station_status_hourly", "kpi_daily", "cube_trips"]:
    spark.read.format("delta").load(f"{LAKE}/{t}").createOrReplaceTempView(t)

REQUETES = {
    "1. Profil horaire des trajets (tous jours, tous usagers)": """
        SELECT start_hour, trips, avg_duration_min
        FROM cube_trips
        WHERE day_of_week IS NULL AND member_casual IS NULL
          AND rideable_type IS NULL AND start_hour IS NOT NULL
        ORDER BY start_hour
    """,
    "2. Abonnés vs occasionnels par type de vélo": """
        SELECT member_casual, rideable_type, trips, avg_duration_min
        FROM cube_trips
        WHERE day_of_week IS NULL AND start_hour IS NULL
          AND member_casual IS NOT NULL AND rideable_type IS NOT NULL
        ORDER BY trips DESC
    """,
    "3. Stations qui se vident le plus (flux net le plus négatif)": """
        SELECT station_id, name, capacity,
               SUM(departures) AS departs, SUM(arrivals) AS arrivees,
               SUM(net_flow)   AS flux_net
        FROM station_flows_hourly
        GROUP BY station_id, name, capacity
        ORDER BY flux_net ASC
        LIMIT 10
    """,
    "4. Heures de pointe de la semaine vs week-end": """
        SELECT is_weekend, hour, SUM(departures) AS departs
        FROM station_flows_hourly
        GROUP BY is_weekend, hour
        ORDER BY is_weekend, departs DESC
    """,
    "5. Stations les plus souvent vides (flux temps réel)": """
        SELECT station_id, ROUND(AVG(pct_time_empty), 2) AS part_du_temps_vide,
               ROUND(AVG(occupancy_rate), 2) AS taux_occupation_moyen
        FROM station_status_hourly
        GROUP BY station_id
        ORDER BY part_du_temps_vide DESC
        LIMIT 10
    """,
    "6. Indicateurs par jour": "SELECT * FROM kpi_daily ORDER BY trip_date",
}

for titre, sql in REQUETES.items():
    print(f"\n===== {titre} =====")
    spark.sql(sql).show(30, truncate=False)
