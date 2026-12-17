"""Génère le catalogue de métadonnées de la plateforme.

Combine :
  - les informations saisies à la main dans governance/catalogue.yaml
    (description, responsable, sensibilité, conservation, colonnes sensibles) ;
  - les informations techniques lues dans Delta Lake
    (schéma, nombre de lignes, fichiers, taille, dernière opération).

Produit :
  - docs/catalogue_donnees.md            catalogue lisible, pour le rapport et le dépôt Git
  - serving.data_catalog (PostgreSQL)    une ligne par table, consultable dans Superset
  - serving.data_catalog_columns         une ligne par colonne

Usage : run_spark.cmd spark\\governance\\build_catalog.py
"""
import sys
from datetime import datetime

import pandas as pd
import yaml

sys.path.insert(0, "/opt/project/spark")

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from common.serving import write_table

LAKE = "/opt/project/lake"
CATALOGUE = "/opt/project/governance/catalogue.yaml"
SORTIE_MD = "/opt/project/docs/catalogue_donnees.md"

spark = SparkSession.builder.appName("build_catalog").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

with open(CATALOGUE, encoding="utf-8") as f:
    cat = yaml.safe_load(f)
proprietaires = cat["proprietaires"]

lignes_tables, lignes_colonnes = [], []
for t in cat["tables"]:
    chemin = f"{LAKE}/{t['chemin']}"
    if not DeltaTable.isDeltaTable(spark, chemin):
        print(f"(table absente, ignorée : {t['nom']})")
        continue
    dt = DeltaTable.forPath(spark, chemin)
    detail = dt.detail().first()
    derniere = dt.history(1).first()
    df = spark.read.format("delta").load(chemin)
    nb = df.count()
    sensibles = t.get("colonnes_sensibles") or {}

    lignes_tables.append({
        "table_name": t["nom"], "couche": t["couche"], "description": t["description"],
        "source": t["source"], "proprietaire": proprietaires[t["proprietaire"]],
        "sensibilite": t["sensibilite"], "conservation": t["conservation"],
        "nb_lignes": nb, "nb_fichiers": detail.numFiles,
        "taille_mo": round(detail.sizeInBytes / 1024 / 1024, 1),
        "derniere_operation": derniere.operation,
        "derniere_maj": derniere.timestamp,
        "chemin": t["chemin"],
    })
    for champ in df.schema.fields:
        lignes_colonnes.append({
            "table_name": t["nom"], "colonne": champ.name,
            "type": champ.dataType.simpleString(),
            "sensible": champ.name in sensibles,
            "traitement_rgpd": sensibles.get(champ.name, ""),
        })
    print(f"{t['nom']:28s} {nb:>12,} lignes  {detail.numFiles:>5} fichiers")

tables = pd.DataFrame(lignes_tables)
colonnes = pd.DataFrame(lignes_colonnes)
write_table(tables, "data_catalog", comment="Catalogue de métadonnées : une ligne par table du lakehouse")
write_table(colonnes, "data_catalog_columns", comment="Catalogue de métadonnées : une ligne par colonne")

# --- Catalogue lisible (Markdown)
md = ["# Catalogue de données - plateforme Citi Bike", "",
      f"Généré automatiquement le {datetime.now():%d/%m/%Y à %H:%M} par "
      "`spark/governance/build_catalog.py`, à partir de `governance/catalogue.yaml` "
      "et des métadonnées Delta Lake.", "",
      "## Vue d'ensemble", "",
      "| Table | Couche | Lignes | Taille (Mo) | Sensibilité | Conservation | Responsable |",
      "| --- | --- | ---: | ---: | --- | --- | --- |"]
for r in lignes_tables:
    md.append(f"| `{r['table_name']}` | {r['couche']} | {r['nb_lignes']:,} | {r['taille_mo']} | "
              f"{r['sensibilite']} | {r['conservation']} | {r['proprietaire']} |")
for r in lignes_tables:
    md += ["", f"## `{r['table_name']}`", "", r["description"], "",
           f"- **Couche** : {r['couche']}",
           f"- **Source** : {r['source']}",
           f"- **Responsable** : {r['proprietaire']}",
           f"- **Sensibilité** : {r['sensibilite']}",
           f"- **Conservation** : {r['conservation']}",
           f"- **Volume** : {r['nb_lignes']:,} lignes, {r['nb_fichiers']} fichiers, {r['taille_mo']} Mo",
           f"- **Dernière opération Delta** : {r['derniere_operation']} ({r['derniere_maj']:%d/%m/%Y %H:%M})",
           "", "| Colonne | Type | Donnée sensible | Traitement RGPD |", "| --- | --- | --- | --- |"]
    for c in lignes_colonnes:
        if c["table_name"] == r["table_name"]:
            md.append(f"| `{c['colonne']}` | {c['type']} | {'oui' if c['sensible'] else ''} | "
                      f"{c['traitement_rgpd']} |")

with open(SORTIE_MD, "w", encoding="utf-8") as f:
    f.write("\n".join(md) + "\n")
print(f"\nCatalogue écrit dans docs/catalogue_donnees.md ({len(lignes_tables)} tables)")
