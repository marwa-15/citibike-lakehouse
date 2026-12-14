"""Rejoue les trajets Citi Bike dans Kafka, dans l'ordre chronologique.

Exemples :
    python scripts\\producer_trips.py --month 202407 --limit 50000 --speedup 0
    python scripts\\producer_trips.py --month 202407 --speedup 3600

--speedup 3600 : une heure de trajets est envoyée en une seconde.
--speedup 0    : tout est envoyé le plus vite possible.
--limit        : nombre de trajets à envoyer (pratique pour tester).
"""
import argparse
import json
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

COLONNES = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]

parser = argparse.ArgumentParser()
parser.add_argument("--month", required=True, help="AAAAMM, ex. 202407")
parser.add_argument("--limit", type=int, default=None)
parser.add_argument("--speedup", type=float, default=3600)
args = parser.parse_args()

# 1. Lire tous les CSV du mois (même dans les sous-dossiers)
fichiers = sorted(Path("data/raw/trips", args.month).rglob("*.csv"))
print(f"{len(fichiers)} fichier(s) trouvé(s) pour {args.month}")
df = pd.concat(
    (pd.read_csv(f, usecols=COLONNES, dtype=str) for f in fichiers),
    ignore_index=True,
)

# 2. Trier par heure de départ (les CSV ne sont pas dans l'ordre)
df["ts_event"] = pd.to_datetime(df["started_at"], errors="coerce")
df = df.dropna(subset=["ts_event"]).sort_values("ts_event")
if args.limit:
    df = df.head(args.limit)
print(f"{len(df):,} trajets à envoyer")

# 3. Se connecter à Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50,
)

# 4. Envoyer chaque trajet, en respectant le temps (accéléré)
debut_donnees = df["ts_event"].iloc[0]
debut_reel = time.time()
envoyes = 0

for ligne in df.itertuples(index=False):
    if args.speedup > 0:
        cible = debut_reel + (ligne.ts_event - debut_donnees).total_seconds() / args.speedup
        attente = cible - time.time()
        if attente > 0:
            time.sleep(attente)

    trajet = {c: getattr(ligne, c) for c in COLONNES}
    trajet = {k: (None if pd.isna(v) else v) for k, v in trajet.items()}
    producer.send("trips", key=trajet["start_station_id"] or "", value=trajet)

    envoyes += 1
    if envoyes % 10_000 == 0:
        print(f"{envoyes:,} envoyés (heure simulée : {ligne.ts_event})")

producer.flush()
print(f"Terminé : {envoyes:,} trajets envoyés dans le topic 'trips'.")
