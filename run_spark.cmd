@echo off
REM Lance un job Spark dans le conteneur "spark" avec Delta Lake et Kafka.
REM Usage : run_spark.cmd spark\silver\silver_batch.py   ou   run_spark.cmd quality\validate_silver.py
set JOB=%1
set JOB=%JOB:\=/%
docker exec -it spark /opt/spark/bin/spark-submit ^
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 ^
  --conf spark.jars.ivy=/tmp/.ivy2 ^
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension ^
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog ^
  --driver-memory 3g ^
  /opt/project/%JOB% %2 %3 %4 %5 %6 %7 %8 %9
