# Citi Bike Lakehouse : prévision de la disponibilité des vélos

Projet **Processus Décisionnel Big Data** (trinôme).

Plateforme décisionnelle de bout en bout sur les **données réelles de Citi Bike (New York)**.
Elle prévoit, station par station, le nombre de vélos disponibles dans l'heure, et signale
celles qui vont se vider ou saturer, pour aider l'opérateur à planifier le **rééquilibrage**.

| Indicateur | Valeur |
| --- | --- |
| Trajets historiques traités | **14,3 millions** (juillet à septembre 2024) |
| Stations surveillées en temps réel | **2 500** (flux GBFS en direct) |
| Contrôles qualité Great Expectations | **23**, tous au vert |
| Modèle de prévision (GBT, Spark MLlib) | **R² = 0,81**, MAE = 1,4 vélo par station et par heure |

---

## Architecture : Lambda, organisée en médaillon

```
 Trajets CSV (historique) ──────────────────────────┐ chemin BATCH
                                                    ▼
 Trajets rejoués ──┐                         ┌──────────────┐   ┌──────────────┐   ┌───────────────┐
 Flux GBFS direct ─┼─► Kafka ─► Spark ──────►│ BRONZE Delta │──►│ SILVER Delta │──►│  GOLD Delta   │
 PostgreSQL (CDC) ─┘  (Debezium) Streaming   │ brut + source│   │ nettoyé, GE, │   │ cube, features│
                                             └──────────────┘   │ pseudonymisé │   │ ML, risques   │
                                                    │           └──────────────┘   └───────┬───────┘
                                                    └──► chemin SPEED : scoring GBT ───────┤
                                                         en temps réel                     ▼
                                   Airflow (orchestration) · MLflow (suivi ML)   PostgreSQL « serving »
                                                                                   ├─► Superset (métier)
                                                                                   └─► Grafana (temps réel)
```

- **Chemin batch** : l'historique (14,3 M de trajets) alimente Silver, Gold, le cube et l'entraînement du modèle.
- **Chemin speed** : le flux GBFS en direct passe par Kafka et Bronze, puis il est scoré par le modèle et affiché dans Grafana.
- **Réconciliation dans Gold** : les deux chemins utilisent la **même logique métier** (`spark/common/indicators.py`). Il n'y a donc pas de double code, ce qui est le principal risque de Lambda.

## Stack technique

| Volet | Outils |
| --- | --- |
| Ingestion | Kafka 3.7 (KRaft), Debezium 2.7 (CDC PostgreSQL), producteurs Python |
| Lakehouse | Delta Lake 3.2 sur Spark 3.5 (Structured Streaming et batch) |
| Qualité | Great Expectations 1.1 |
| Analytics | Spark SQL (`GROUP BY CUBE`) |
| Machine Learning | Spark MLlib (GBTRegressor, régression linéaire, référence naïve) |
| MLOps | Airflow 2.10 (DAG de 7 tâches), MLflow 2.16 (suivi et Model Registry) |
| Restitution | Superset 3.1 (dashboard métier), Grafana 10.4 (monitoring temps réel) |
| Gouvernance | Catalogue de métadonnées, rôle PostgreSQL en lecture seule, outils RGPD |

## Sources de données

| Source | Accès | Topic Kafka ou table |
| --- | --- | --- |
| Historique des trajets Citi Bike | CSV mensuels publics ([citibikenyc.com/system-data](https://citibikenyc.com/system-data)) | `bronze/trips_history` |
| Trajets rejoués (simulation du flux) | `scripts/producer_trips.py` | `trips` |
| État des stations en direct (GBFS) | API JSON publique, `scripts/producer_gbfs.py` | `gbfs_station_status` |
| Stations et techniciens | PostgreSQL, capté par **Debezium (CDC)** | `cdc.public.stations`, `cdc.public.techniciens` |

Les données ne sont **pas** dans Git : elles sont téléchargées ou générées par les scripts.

---

## Installation

### Prérequis
- Windows 10/11 avec **Docker Desktop** (8 Go de RAM alloués conseillés)
- **Python 3.10 ou plus** et **Git**
- Environ **20 Go** d'espace disque

### 1. Cloner le dépôt et préparer Python
```cmd
git clone https://github.com/marwa-15/citibike-lakehouse.git
cd citibike-lakehouse
copy .env.example .env
py -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Télécharger les données
Sur [citibikenyc.com/system-data](https://citibikenyc.com/system-data), téléchargez
`202407-citibike-tripdata.zip`, `202408-…` et `202409-…`, puis extrayez-les dans
`data\raw\trips\202407\`, `data\raw\trips\202408\` et `data\raw\trips\202409\`.

### 3. Préparer les bibliothèques des conteneurs (une seule fois)
Les conteneurs installent leurs bibliothèques **sans internet**, depuis `data\wheels`.
```cmd
prepare_offline.cmd
```

### 4. Démarrer la plateforme
```cmd
docker compose up -d
docker compose ps
```

### 5. Initialiser l'ingestion
```cmd
curl -X POST -H "Content-Type: application/json" --data @ingestion\debezium\postgres-connector.json http://localhost:8083/connectors
python scripts\load_stations.py
docker exec -i postgres psql -U citibike -d citibike < ingestion\postgres\security.sql
```

## Exécution de la chaîne

`run_spark.cmd` lance un job dans le conteneur Spark, avec Delta Lake et Kafka.

| Étape | Commande |
| --- | --- |
| Bronze (streaming, à laisser tourner) | `run_spark.cmd spark\bronze\bronze_streaming.py` |
| Flux temps réel GBFS (à laisser tourner) | `python scripts\producer_gbfs.py --interval 60 --record data\gbfs.jsonl` |
| Historique, chemin batch (une fois) | `run_spark.cmd spark\bronze\bronze_batch_history.py` |
| Silver | `run_spark.cmd spark\silver\silver_batch.py` |
| Contrôles qualité | `run_spark.cmd quality\validate_silver.py` |
| Gold et cube | `run_spark.cmd spark\gold\gold_batch.py` puis `run_spark.cmd spark\gold\cube_queries.py` |
| Features et modèle | `run_spark.cmd ml\build_features.py` puis `run_spark.cmd ml\train_model.py` |
| Export vers les dashboards | `run_spark.cmd spark\serving\export_serving.py` |
| Scoring temps réel | `run_spark.cmd spark\speed\score_stations.py --loop 120` |
| Catalogue de métadonnées | `run_spark.cmd spark\governance\build_catalog.py` |

Toute la partie batch (Silver → qualité → Gold → features → entraînement → export → scoring)
est **orchestrée par Airflow** dans le DAG `citibike_pipeline`.

**Démo sans internet** : rejouez les relevés GBFS enregistrés avec
`python scripts\producer_gbfs.py --replay data\gbfs.jsonl --interval 5`.

## Interfaces

| Service | Adresse | Identifiants |
| --- | --- | --- |
| Kafka UI | http://localhost:8085 | — |
| Spark (jobs en cours) | http://localhost:4040 | — |
| MLflow | http://localhost:5000 | — |
| Airflow | http://localhost:8088 | admin / admin |
| Superset (dashboard métier) | http://localhost:8089 | admin / admin |
| Grafana (temps réel) | http://localhost:3000 | admin / admin |

---

## Résultats

### Machine Learning (test sur septembre 2024, jamais vu à l'entraînement)

| Cible | Modèle | RMSE | MAE | R² |
| --- | --- | --- | --- | --- |
| Départs dans l'heure | Référence naïve (hier, même heure) | 3,71 | 1,79 | 0,61 |
| Départs dans l'heure | Régression linéaire | 2,70 | 1,43 | 0,79 |
| Départs dans l'heure | **GBT** | **2,59** | **1,36** | **0,81** |
| Arrivées dans l'heure | **GBT** | **2,65** | **1,39** | **0,80** |

Vélos prévus dans 1 h = vélos maintenant (GBFS) + arrivées prévues − départs prévus.
Une station est signalée **bientôt vide** sous 10 % de sa capacité, et **bientôt pleine** au-dessus de 90 %.

## Captures d'écran

### Dashboard métier (Superset)
![Dashboard Superset](docs/images/superset_dashboard.png)

### Monitoring temps réel (Grafana)
![Dashboard Grafana](docs/images/grafana_temps_reel.png)

### Orchestration (Airflow)
![DAG Airflow](docs/images/airflow_dag.png)

### Suivi des modèles (MLflow)
![Runs MLflow](docs/images/mlflow_runs.png)

### Ingestion CDC (connecteur Debezium dans Kafka UI)
![Connecteur Debezium](docs/images/kafka_ui_debezium.png)

### Droit à l'effacement (RGPD)
Sortie de `run_spark.cmd spark\governance\rgpd_tools.py effacer --id 3` : le technicien est présent
avant (source, Bronze, Silver), absent partout après, et l'historique Delta garde la trace de l'opération.

![Effacement RGPD](docs/images/rgpd_effacement.png)

## Gouvernance et RGPD

- **Pseudonymisation** dès Silver : `ride_id` haché (SHA-256 salé), coordonnées GPS arrondies, noms et téléphones supprimés.
- **Catalogue de métadonnées** : `governance/catalogue.yaml` → `docs/catalogue_donnees.md` et `serving.data_catalog`.
- **Contrôle d'accès** : rôle PostgreSQL `analyste`, en lecture seule sur les agrégats, sans accès aux données nominatives.
- **Droit à l'effacement** : `run_spark.cmd spark\governance\rgpd_tools.py effacer --id N` (source, Bronze, Silver, puis VACUUM).
- **Durées de conservation** : `rgpd_tools.py retention --jours 365`.

Détails dans [`docs/rgpd.md`](docs/rgpd.md) et catalogue complet dans [`docs/catalogue_donnees.md`](docs/catalogue_donnees.md).

## Structure du dépôt

```
├── docker-compose.yml        services : Kafka, PostgreSQL, Debezium, Spark, MLflow, Airflow, Superset, Grafana
├── run_spark.cmd             raccourci pour lancer un job Spark
├── prepare_offline.cmd       téléchargement des bibliothèques des conteneurs
├── docker/                   liste des bibliothèques du conteneur Spark
├── scripts/                  producteurs Kafka, chargement des stations, exploration
├── ingestion/                init et sécurité PostgreSQL, connecteur Debezium
├── spark/
│   ├── common/               logique partagée batch / speed, export PostgreSQL
│   ├── bronze/ silver/ gold/ couches du médaillon
│   ├── speed/                scoring temps réel
│   ├── serving/              export vers les dashboards
│   └── governance/           catalogue de métadonnées, outils RGPD
├── quality/                  contrôles Great Expectations
├── ml/                       features et entraînement (MLlib et MLflow)
├── airflow/dags/             DAG d'orchestration
├── dashboards/grafana/       datasource et dashboard provisionnés
├── governance/               catalogue de métadonnées (saisie manuelle)
└── docs/                     note RGPD, catalogue généré, captures d'écran
```

## Limites

- **Données temporellement décalées** : les trajets datent de 2024, alors que l'état des stations est en direct. Le scoring s'appuie donc sur « une journée typique à cette heure-ci ».
- **Stations sans prévision** : 373 stations créées après 2024 n'ont pas de prévision.
- **Environnement de démonstration** : SQLite et SequentialExecutor pour Airflow, et mots de passe simples. En production, il faudrait PostgreSQL et Celery, un coffre à secrets et TLS.
- **Ressources** : tout tourne sur un seul PC. Spark est en mode local, et la mémoire disponible limite le nombre de jobs simultanés.


