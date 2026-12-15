"""Couche BRONZE : copie brute de tous les topics Kafka dans Delta Lake.

Rien n'est modifié : on garde le message tel quel, plus sa source (topic, partition,
offset) et deux horodatages (celui de Kafka et celui de l'ingestion).
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Expression régulière : lit les topics existants et ajoute les autres dès qu'ils apparaissent
TOPICS_PATTERN = r"trips|gbfs_station_status|cdc\.public\..*"
LAKE = "/opt/project/lake"

spark = SparkSession.builder.appName("bronze_streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Lire les topics Kafka en continu
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribePattern", TOPICS_PATTERN)
    .option("startingOffsets", "earliest")   # reprend depuis le début des topics
    .option("failOnDataLoss", "false")
    .load()
)

# 2. Garder le message brut + la source + les horodatages
bronze = kafka.select(
    F.col("topic"),
    F.col("partition"),
    F.col("offset"),
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),     # le JSON brut, non modifié
    F.col("timestamp").alias("kafka_ts"),
    F.current_timestamp().alias("ingestion_ts"),
)

# 3. Écrire en Delta Lake, une partition par topic
query = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .partitionBy("topic")
    .option("checkpointLocation", f"{LAKE}/_checkpoints/bronze")
    .trigger(processingTime="30 seconds")
    .start(f"{LAKE}/bronze/events")
)

print("Bronze en cours d'écriture... (Ctrl+C pour arrêter)")
query.awaitTermination()