"""Affiche le contenu de la couche Bronze (nombre de messages par topic)."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check_bronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.format("delta").load("/opt/project/lake/bronze/events")

print("\nNombre de messages par topic :")
df.groupBy("topic").count().show(truncate=False)

print("Exemple de messages :")
df.select("topic", "key", "value", "ingestion_ts").show(5, truncate=80)