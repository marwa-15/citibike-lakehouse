"""DAG Airflow : chaîne décisionnelle Citi Bike, de Silver jusqu'au modèle ML.

Chaque tâche lance un job Spark dans le conteneur "spark" (via le socket Docker),
exactement comme run_spark.cmd. Si une tâche échoue, les suivantes ne s'exécutent pas :
par exemple, un contrôle Great Expectations en échec bloque Gold et le ML.

    silver -> qualite -> gold -> features -> entrainement -> export -> scoring

L'ingestion (Kafka -> Bronze) tourne en continu à part (bronze_streaming.py) ;
l'historique (bronze_batch_history.py) n'est chargé qu'une fois.
"""
from datetime import datetime, timedelta

import docker
from airflow import DAG
from airflow.operators.python import PythonOperator

SPARK_CONTAINER = "spark"
SPARK_SUBMIT = [
    "/opt/spark/bin/spark-submit",
    "--packages", "io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "--conf", "spark.jars.ivy=/tmp/.ivy2",
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "--driver-memory", "3g",
]


def run_spark_job(script, *args):
    """Exécute spark-submit dans le conteneur spark et échoue si le job échoue."""
    client = docker.from_env()
    container = client.containers.get(SPARK_CONTAINER)
    cmd = SPARK_SUBMIT + [f"/opt/project/{script}", *args]
    print("Commande :", " ".join(cmd))

    exec_id = client.api.exec_create(container.id, cmd)
    for chunk in client.api.exec_start(exec_id, stream=True):
        for line in chunk.decode("utf-8", errors="replace").splitlines():
            if " INFO " not in line:          # on garde les lignes utiles dans les logs Airflow
                print(line)

    code = client.api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise RuntimeError(f"Le job {script} a échoué (code {code})")
    print(f"Job {script} terminé avec succès")


default_args = {
    "owner": "equipe-citibike",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="citibike_pipeline",
    description="Silver -> Great Expectations -> Gold -> features -> GBT (MLflow) -> dashboards",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["citibike", "lakehouse", "ml"],
    doc_md=__doc__,
) as dag:

    silver = PythonOperator(
        task_id="silver",
        python_callable=run_spark_job,
        op_args=["spark/silver/silver_batch.py"],
    )

    qualite = PythonOperator(
        task_id="controles_great_expectations",
        python_callable=run_spark_job,
        op_args=["quality/validate_silver.py"],
    )

    gold = PythonOperator(
        task_id="gold",
        python_callable=run_spark_job,
        op_args=["spark/gold/gold_batch.py"],
    )

    features = PythonOperator(
        task_id="features_ml",
        python_callable=run_spark_job,
        op_args=["ml/build_features.py"],
    )

    entrainement = PythonOperator(
        task_id="entrainement_mlflow",
        python_callable=run_spark_job,
        op_args=["ml/train_model.py", "0.3"],
    )

    export = PythonOperator(
        task_id="export_serving_postgres",
        python_callable=run_spark_job,
        op_args=["spark/serving/export_serving.py"],
    )

    scoring = PythonOperator(
        task_id="scoring_stations",
        python_callable=run_spark_job,
        op_args=["spark/speed/score_stations.py"],
    )

    silver >> qualite >> gold >> features >> entrainement >> export >> scoring
