"""Envoie en continu l'état des stations Citi Bike (flux temps réel GBFS) dans Kafka.

Exemples :
    python scripts\\producer_gbfs.py --interval 30 --record data\\gbfs.jsonl
    python scripts\\producer_gbfs.py --replay data\\gbfs.jsonl --interval 5

--record : enregistre aussi chaque relevé dans un fichier (secours pour la démo sans internet)
--replay : rejoue un fichier enregistré au lieu d'appeler l'API
"""
import argparse
import json
import time

import requests
from kafka import KafkaProducer

URL = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
TOPIC = "gbfs_station_status"
CHAMPS = [
    "station_id", "num_bikes_available", "num_ebikes_available",
    "num_docks_available", "num_bikes_disabled", "num_docks_disabled",
    "is_renting", "is_returning", "last_reported",
]

parser = argparse.ArgumentParser()
parser.add_argument("--interval", type=int, default=30)
parser.add_argument("--record", default=None)
parser.add_argument("--replay", default=None)
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def publier(releve):
    """Envoie un message par station pour un relevé GBFS."""
    stations = releve["data"]["stations"]
    for s in stations:
        message = {c: s.get(c) for c in CHAMPS}
        message["snapshot_ts"] = releve.get("last_updated")
        producer.send(TOPIC, key=str(message["station_id"]), value=message)
    producer.flush()
    return len(stations)


# Mode secours : rejouer un enregistrement
if args.replay:
    with open(args.replay, encoding="utf-8") as f:
        for ligne in f:
            n = publier(json.loads(ligne))
            print(f"Relevé rejoué : {n} stations")
            time.sleep(args.interval)
    raise SystemExit

# Mode normal : interroger l'API en boucle (Ctrl+C pour arrêter)
while True:
    try:
        releve = requests.get(URL, timeout=20).json()
        n = publier(releve)
        if args.record:
            with open(args.record, "a", encoding="utf-8") as f:
                f.write(json.dumps(releve) + "\n")
        print(f"{time.strftime('%H:%M:%S')} : {n} stations envoyées")
    except Exception as erreur:
        print(f"Erreur : {erreur}")
    time.sleep(args.interval)