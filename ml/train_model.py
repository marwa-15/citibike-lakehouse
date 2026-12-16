"""Entraîne et évalue les modèles Spark MLlib, avec suivi MLflow.

Deux cibles : départs et arrivées de l'heure suivante, par station.
Pour chacune, trois approches sont comparées :
    - référence naïve : "comme hier à la même heure"
    - régression linéaire
    - GBT (Gradient-Boosted Trees)
Découpage dans le temps (jamais au hasard) : juillet-août = entraînement, septembre = test.

Usage : run_spark.cmd ml\\train_model.py
        (option : ajouter un nombre entre 0 et 1 pour la part d'entraînement utilisée,
         ex. run_spark.cmd ml\\train_model.py 0.5 ; défaut 0.3 pour aller plus vite)
"""
import json
import sys

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE = "/opt/project/lake"
SAMPLE = float(sys.argv[1]) if len(sys.argv) > 1 else 0.3
TEST_START = "2024-09-01"

FEATURES = [
    "departures", "arrivals", "dep_lag1", "arr_lag1",
    "dep_same_hour_yesterday", "arr_same_hour_yesterday",
    "dep_same_hour_last_week", "arr_same_hour_last_week",
    "dep_last_3h", "arr_last_3h",
    "target_hour", "target_dow", "target_weekend",
    "capacity", "capacity_known", "lat", "lon",
]
CIBLES = {
    "target_departures": "dep_same_hour_yesterday",   # cible : référence naïve
    "target_arrivals": "arr_same_hour_yesterday",
}

spark = SparkSession.builder.appName("train_model").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
mlflow.set_experiment("citibike-prevision-stations")

data = spark.read.format("delta").load(f"{LAKE}/gold/ml_features")
train = data.filter(F.col("date") < TEST_START).sample(fraction=SAMPLE, seed=42).cache()
test = data.filter(F.col("date") >= TEST_START).cache()
print(f"Entraînement : {train.count():,} lignes ({SAMPLE:.0%} de juillet-août) | "
      f"Test : {test.count():,} lignes (septembre)")

assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")


def scores(pred, label, col="prediction"):
    res = {}
    for m in ["rmse", "mae", "r2"]:
        res[m] = round(RegressionEvaluator(labelCol=label, predictionCol=col,
                                           metricName=m).evaluate(pred), 4)
    return res


resume = []
for cible, reference in CIBLES.items():
    nom = cible.replace("target_", "")

    # 1. Référence naïve
    naive = test.withColumn("naive", F.col(reference).cast("double"))
    s = scores(naive, cible, "naive")
    resume.append((nom, "Référence naïve (hier, même heure)", s))
    with mlflow.start_run(run_name=f"{nom}_naive"):
        mlflow.log_param("cible", cible)
        mlflow.log_param("modele", "naive_hier_meme_heure")
        mlflow.log_metrics(s)

    # 2. Régression linéaire
    lr = Pipeline(stages=[assembler, LinearRegression(labelCol=cible, maxIter=50, regParam=0.01)])
    with mlflow.start_run(run_name=f"{nom}_linear_regression"):
        model = lr.fit(train)
        s = scores(model.transform(test), cible)
        mlflow.log_params({"cible": cible, "modele": "LinearRegression",
                           "regParam": 0.01, "part_entrainement": SAMPLE})
        mlflow.log_metrics(s)
    resume.append((nom, "Régression linéaire", s))

    # 3. GBT
    gbt = GBTRegressor(labelCol=cible, maxIter=30, maxDepth=6, stepSize=0.1, seed=42)
    with mlflow.start_run(run_name=f"{nom}_gbt"):
        model = Pipeline(stages=[assembler, gbt]).fit(train)
        pred = model.transform(test)
        s = scores(pred, cible)
        mlflow.log_params({"cible": cible, "modele": "GBTRegressor", "maxIter": 30,
                           "maxDepth": 6, "stepSize": 0.1, "part_entrainement": SAMPLE,
                           "features": ",".join(FEATURES)})
        mlflow.log_metrics(s)

        importances = dict(sorted(
            zip(FEATURES, [round(float(v), 4) for v in model.stages[-1].featureImportances]),
            key=lambda kv: -kv[1]))
        mlflow.log_dict(importances, "feature_importances.json")

        chemin = f"{LAKE}/models/gbt_{nom}"
        model.write().overwrite().save(chemin)          # utilisé par le scoring
        mlflow.set_tag("chemin_modele", chemin)
        try:
            import mlflow.spark
            mlflow.spark.log_model(model, artifact_path="model")
        except Exception as erreur:                     # le modèle reste sauvegardé dans le lake
            print(f"(modèle non envoyé à MLflow : {erreur})")

        print(f"\nImportance des features ({nom}) :")
        for f_, v in list(importances.items())[:8]:
            print(f"   {f_:28s} {v}")
    resume.append((nom, "GBT", s))

print("\n================ RÉSULTATS (test = septembre 2024) ================")
print(f"{'Cible':12s} {'Modèle':38s} {'RMSE':>8s} {'MAE':>8s} {'R²':>8s}")
for nom, modele, s in resume:
    print(f"{nom:12s} {modele:38s} {s['rmse']:>8} {s['mae']:>8} {s['r2']:>8}")

with open(f"{LAKE}/models/resultats.json", "w", encoding="utf-8") as f:
    json.dump([{"cible": n, "modele": m, **s} for n, m, s in resume], f,
              indent=2, ensure_ascii=False)
print(f"\nRésultats enregistrés dans lake/models/resultats.json")
print("Détails et comparaison des runs : http://localhost:5000")
