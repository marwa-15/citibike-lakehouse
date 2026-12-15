"""Affiche un aperçu des 4 tables Silver."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check_silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for name in ["trips", "station_status", "stations", "techniciens"]:
    df = spark.read.format("delta").load(f"/opt/project/lake/silver/{name}")
    print(f"\n===== silver/{name} : {df.count():,} lignes =====")
    df.printSchema()
    df.show(3, truncate=40)
