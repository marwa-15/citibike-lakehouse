"""Contrôles qualité Great Expectations sur la couche Silver.

Pour chaque table Silver, une suite d'attentes (expectations) est vérifiée.
Le résultat détaillé est enregistré en JSON dans lake/quality/, et un résumé
est affiché. Le script s'arrête avec le code 1 si un contrôle échoue, ce qui
permettra à Airflow de bloquer la suite de la chaîne.

Usage : run_spark.cmd ..\\quality\\validate_silver.py   (voir README)
"""
import json
import sys
from datetime import datetime
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import SparkSession

LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("validate_silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

context = gx.get_context(mode="ephemeral")
source = context.data_sources.add_spark(name="silver")

# ------------------------------------------------------------------ attentes
SUITES = {
    "trips": [
        gxe.ExpectColumnValuesToNotBeNull(column="ride_id"),
        gxe.ExpectColumnValuesToBeUnique(column="ride_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="start_station_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="end_station_id"),
        gxe.ExpectColumnValuesToBeBetween(column="duration_min", min_value=1, max_value=1440),
        gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="ended_at", column_B="started_at"),
        gxe.ExpectColumnValuesToBeBetween(column="start_lat", min_value=40.4, max_value=41.0),
        gxe.ExpectColumnValuesToBeBetween(column="start_lng", min_value=-74.3, max_value=-73.6),
        gxe.ExpectColumnValuesToBeInSet(column="member_casual", value_set=["member", "casual"]),
        gxe.ExpectColumnValuesToBeInSet(column="rideable_type",
                                        value_set=["classic_bike", "electric_bike"]),
    ],
    "station_status": [
        gxe.ExpectColumnValuesToNotBeNull(column="station_id"),
        gxe.ExpectColumnValuesToBeBetween(column="num_bikes_available", min_value=0),
        gxe.ExpectColumnValuesToBeBetween(column="num_docks_available", min_value=0),
        gxe.ExpectColumnValuesToBeInSet(column="is_renting", value_set=[0, 1]),
        gxe.ExpectColumnValuesToNotBeNull(column="snapshot_ts"),
    ],
    "stations": [
        gxe.ExpectColumnValuesToNotBeNull(column="station_id"),
        gxe.ExpectColumnValuesToBeUnique(column="station_id"),
        gxe.ExpectColumnValuesToBeBetween(column="capacity", min_value=1, max_value=300),
        gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=40.4, max_value=41.0),
        gxe.ExpectColumnValuesToBeBetween(column="lon", min_value=-74.3, max_value=-73.6),
    ],
    "techniciens": [
        gxe.ExpectColumnValuesToNotBeNull(column="technicien_pseudo"),
        gxe.ExpectColumnValuesToBeUnique(column="technicien_pseudo"),
        # RGPD : aucune colonne nominative ne doit exister en Silver
        gxe.ExpectTableColumnsToMatchSet(column_set=["zone", "cdc_ts", "technicien_pseudo"],
                                         exact_match=True),
    ],
}

# ------------------------------------------------------------------ validation
out_dir = Path(LAKE) / "quality"
out_dir.mkdir(parents=True, exist_ok=True)
stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
all_ok = True
summary = {}

for table, expectations in SUITES.items():
    df = spark.read.format("delta").load(f"{LAKE}/silver/{table}")
    batch = (
        source.add_dataframe_asset(name=table)
        .add_batch_definition_whole_dataframe(f"{table}_all")
        .get_batch(batch_parameters={"dataframe": df})
    )
    suite = context.suites.add(gx.ExpectationSuite(name=f"{table}_suite"))
    for e in expectations:
        suite.add_expectation(e)

    result = batch.validate(suite)
    all_ok = all_ok and result.success

    print(f"\n===== silver/{table} : {'OK' if result.success else 'ÉCHEC'} =====")
    lignes = []
    for r in result.results:
        cfg = r.expectation_config
        cible = cfg.kwargs.get("column") or cfg.kwargs.get("column_A") or "table"
        unexpected = r.result.get("unexpected_count", 0) if r.result else 0
        etat = "OK " if r.success else "KO "
        print(f"  [{etat}] {cfg.type:<45} {cible:<20} valeurs en erreur : {unexpected}")
        lignes.append({"expectation": cfg.type, "colonne": cible,
                       "succes": r.success, "valeurs_en_erreur": unexpected})
    summary[table] = {"succes": result.success, "controles": lignes}

rapport = out_dir / f"silver_validation_{stamp}.json"
rapport.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"\nRapport enregistré : {rapport}")
print("RÉSULTAT GLOBAL :", "TOUS LES CONTRÔLES PASSENT" if all_ok else "AU MOINS UN CONTRÔLE ÉCHOUE")
sys.exit(0 if all_ok else 1)
