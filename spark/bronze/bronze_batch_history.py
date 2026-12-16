"""Couche BRONZE, chemin BATCH (architecture Lambda) : chargement de l'historique.

L'historique complet des trajets (fichiers CSV mensuels) entre directement dans Bronze,
sans passer par Kafka. Kafka ne transporte que le flux "temps réel" (chemin speed).
Les données restent brutes : toutes les colonnes en texte, telles que dans les fichiers,
plus le fichier source et l'heure d'ingestion.

Usage : run_spark.cmd spark\\bronze\\bronze_batch_history.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW = "/opt/project/raw/trips"
LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("bronze_batch_history").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

history = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")          # tout en texte : on ne modifie rien en Bronze
    .option("recursiveFileLookup", "true")   # les CSV sont dans des sous-dossiers
    .csv(RAW)
    .withColumn("source_file", F.input_file_name())
    .withColumn("ingestion_ts", F.current_timestamp())
    .withColumn("month", F.substring("started_at", 1, 7))
)

(
    history.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("month")
    .save(f"{LAKE}/bronze/trips_history")
)

result = spark.read.format("delta").load(f"{LAKE}/bronze/trips_history")
print("\nTrajets historiques chargés dans bronze/trips_history :")
result.groupBy("month").count().orderBy("month").show()
print(f"TOTAL : {result.count():,} trajets")
