"""Outils RGPD sur le lakehouse : droit à l'effacement et durée de conservation.

  verifier  --id N     où apparaît le technicien N (source, Bronze, Silver) ?
  effacer   --id N     droit à l'effacement : supprime le technicien N partout,
                       puis VACUUM pour détruire physiquement les anciens fichiers
  retention --jours N  supprime de Bronze les données ingérées il y a plus de N jours

IMPORTANT : arrêtez bronze_streaming.py (Ctrl+C) avant "effacer" ou "retention",
car le VACUUM ne doit pas tourner pendant qu'un autre job écrit dans Bronze.

Usage : run_spark.cmd spark\\governance\\rgpd_tools.py verifier --id 1
        run_spark.cmd spark\\governance\\rgpd_tools.py effacer --id 1
        run_spark.cmd spark\\governance\\rgpd_tools.py retention --jours 365
"""
import argparse
import os

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE = "/opt/project/lake"
SALT = os.getenv("SILVER_SALT", "citibike-salt-2026")   # même sel que silver_batch.py
PG = dict(host="postgres", port=5432, user="citibike", password="citibike", dbname="citibike")

parser = argparse.ArgumentParser()
parser.add_argument("action", choices=["verifier", "effacer", "retention"])
parser.add_argument("--id", type=int)
parser.add_argument("--jours", type=int, default=365)
args = parser.parse_args()

spark = (SparkSession.builder.appName("rgpd_tools")
         .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

BRONZE = f"{LAKE}/bronze/events"
SILVER_TECH = f"{LAKE}/silver/techniciens"


def cond_bronze(tid):
    """Messages CDC du topic techniciens qui concernent le technicien tid."""
    return (
        (F.col("topic") == "cdc.public.techniciens")
        & ((F.get_json_object("value", "$.after.technicien_id") == str(tid))
           | (F.get_json_object("value", "$.before.technicien_id") == str(tid)))
    )


def pseudo(tid):
    return spark.sql(f"SELECT sha2(concat('{SALT}', '{tid}'), 256) AS p").first().p


def verifier(tid):
    with psycopg2.connect(**PG) as c, c.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM techniciens WHERE technicien_id = %s", (tid,))
        n_src = cur.fetchone()[0]
    n_bronze = spark.read.format("delta").load(BRONZE).filter(cond_bronze(tid)).count()
    n_silver = spark.read.format("delta").load(SILVER_TECH) \
        .filter(F.col("technicien_pseudo") == pseudo(tid)).count()
    print(f"\nTechnicien {tid} : source PostgreSQL = {n_src} | Bronze = {n_bronze} message(s) "
          f"| Silver = {n_silver} ligne(s)")
    return n_src + n_bronze + n_silver


def effacer(tid):
    print("AVANT l'effacement :")
    verifier(tid)

    # 1. Source : la base opérationnelle
    with psycopg2.connect(**PG) as c, c.cursor() as cur:
        cur.execute("SELECT to_regclass('public.interventions') IS NOT NULL")
        if cur.fetchone()[0]:          # table facultative : supprimée seulement si elle existe
            cur.execute("DELETE FROM interventions WHERE technicien_id = %s", (tid,))
        cur.execute("DELETE FROM techniciens WHERE technicien_id = %s", (tid,))
    print("1. Supprimé de PostgreSQL (source)")

    # 2. Bronze : messages bruts contenant nom et téléphone
    DeltaTable.forPath(spark, BRONZE).delete(cond_bronze(tid))
    print("2. Supprimé de Bronze (messages CDC)")

    # 3. Silver : ligne pseudonymisée
    DeltaTable.forPath(spark, SILVER_TECH).delete(F.col("technicien_pseudo") == pseudo(tid))
    print("3. Supprimé de Silver")

    # 4. Destruction physique : sans VACUUM, les anciennes versions resteraient lisibles
    #    par "time travel" (Delta garde les fichiers supprimés).
    DeltaTable.forPath(spark, BRONZE).vacuum(0)
    DeltaTable.forPath(spark, SILVER_TECH).vacuum(0)
    print("4. VACUUM : anciennes versions détruites physiquement")

    print("\nAPRÈS l'effacement :")
    reste = verifier(tid)
    print("EFFACEMENT COMPLET" if reste == 0 else "ATTENTION : des données subsistent")
    print("\nHistorique Delta de silver/techniciens (preuve de l'opération) :")
    DeltaTable.forPath(spark, SILVER_TECH).history(3) \
        .select("version", "timestamp", "operation").show(truncate=False)


def retention(jours):
    for chemin in [BRONZE, f"{LAKE}/bronze/trips_history"]:
        if not DeltaTable.isDeltaTable(spark, chemin):
            continue
        avant = spark.read.format("delta").load(chemin).count()
        DeltaTable.forPath(spark, chemin).delete(
            F.col("ingestion_ts") < F.expr(f"current_timestamp() - INTERVAL {jours} DAYS"))
        apres = spark.read.format("delta").load(chemin).count()
        DeltaTable.forPath(spark, chemin).vacuum(168)   # garde 7 jours d'historique technique
        print(f"{chemin.replace(LAKE + '/', '')} : {avant - apres:,} lignes de plus de "
              f"{jours} jours supprimées ({apres:,} restantes)")


if args.action == "verifier":
    verifier(args.id)
elif args.action == "effacer":
    effacer(args.id)
else:
    retention(args.jours)
