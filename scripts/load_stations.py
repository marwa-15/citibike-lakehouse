"""Charge les stations Citi Bike réelles (API GBFS) dans PostgreSQL.

Chaque insertion est captée par Debezium et envoyée dans le topic cdc.public.stations.

Usage : python scripts\load_stations.py
"""
import requests

try:  # psycopg2 (classique) ou psycopg 3, selon ce qui est installé
    import psycopg2 as pg
except ImportError:
    import psycopg as pg

URL = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"

print("Téléchargement des stations...")
stations = requests.get(URL, timeout=30).json()["data"]["stations"]
print(f"{len(stations)} stations reçues")

conn = pg.connect(
    host="localhost", port=5432,
    user="citibike", password="citibike", dbname="citibike",
)

sql = """
    INSERT INTO stations (station_id, short_name, name, lat, lon, capacity, region_id, updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (station_id) DO UPDATE SET
        short_name = EXCLUDED.short_name,
        name       = EXCLUDED.name,
        lat        = EXCLUDED.lat,
        lon        = EXCLUDED.lon,
        capacity   = EXCLUDED.capacity,
        region_id  = EXCLUDED.region_id,
        updated_at = NOW()
"""

cur = conn.cursor()
for s in stations:
    cur.execute(sql, (
        s["station_id"], s.get("short_name"), s["name"],
        s.get("lat"), s.get("lon"), s.get("capacity"), s.get("region_id"),
    ))
conn.commit()
cur.close()
conn.close()
print("Stations chargées dans PostgreSQL.")
