# Catalogue de données - plateforme Citi Bike

Généré automatiquement le 17/12/2026 à 16:28 par `spark/governance/build_catalog.py`, à partir de `governance/catalogue.yaml` et des métadonnées Delta Lake.

## Vue d'ensemble

| Table | Couche | Lignes | Taille (Mo) | Sensibilité | Conservation | Responsable |
| --- | --- | ---: | ---: | --- | --- | --- |
| `bronze.events` | Bronze | 158,200 | 17.0 | personnelle | 12 mois | Membre 1 - ingestion, lakehouse et qualité |
| `bronze.trips_history` | Bronze | 14,324,369 | 705.5 | personnelle | 12 mois | Membre 1 - ingestion, lakehouse et qualité |
| `silver.trips` | Silver | 14,276,782 | 1346.0 | interne | 24 mois | Membre 1 - ingestion, lakehouse et qualité |
| `silver.station_status` | Silver | 12,605 | 0.1 | publique | 24 mois | Membre 1 - ingestion, lakehouse et qualité |
| `silver.stations` | Silver | 2,500 | 0.1 | publique | tant que la station existe | Membre 1 - ingestion, lakehouse et qualité |
| `silver.techniciens` | Silver | 3 | 0.0 | interne | durée du contrat + 12 mois | Membre 1 - ingestion, lakehouse et qualité |
| `gold.station_flows_hourly` | Gold | 3,328,197 | 49.4 | publique | 5 ans (agrégé, non personnel) | Membre 2 - analytics et ML |
| `gold.station_status_hourly` | Gold | 2,500 | 0.1 | publique | 5 ans | Membre 2 - analytics et ML |
| `gold.kpi_daily` | Gold | 93 | 0.0 | publique | 5 ans | Membre 2 - analytics et ML |
| `gold.cube_trips` | Gold | 1,800 | 0.0 | publique | 5 ans | Membre 2 - analytics et ML |
| `gold.ml_features` | Gold | 4,767,334 | 45.9 | publique | 24 mois | Membre 2 - analytics et ML |
| `gold.station_risk` | Gold | 2,500 | 0.2 | publique | dernier calcul (historique dans serving.station_risk_history) | Membre 3 - orchestration, visualisation et gouvernance |

## `bronze.events`

Messages Kafka bruts (trajets rejoués, relevés GBFS, CDC PostgreSQL), sans aucune transformation.

- **Couche** : Bronze
- **Source** : Kafka : trips, gbfs_station_status, cdc.public.*
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : personnelle
- **Conservation** : 12 mois
- **Volume** : 158,200 lignes, 71 fichiers, 17.0 Mo
- **Dernière opération Delta** : VACUUM END (17/12/2026 15:54)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `topic` | string |  |  |
| `partition` | int |  |  |
| `offset` | bigint |  |  |
| `key` | string |  |  |
| `value` | string | oui | contient le JSON brut, dont les noms et téléphones des techniciens (CDC) |
| `kafka_ts` | timestamp |  |  |
| `ingestion_ts` | timestamp |  |  |

## `bronze.trips_history`

Historique des trajets Citi Bike (CSV mensuels), chargé par le chemin batch.

- **Couche** : Bronze
- **Source** : Fichiers CSV publics Citi Bike (juillet-septembre 2024)
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : personnelle
- **Conservation** : 12 mois
- **Volume** : 14,324,369 lignes, 38 fichiers, 705.5 Mo
- **Dernière opération Delta** : WRITE (15/12/2026 21:25)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `ride_id` | string | oui | identifiant de trajet |
| `rideable_type` | string |  |  |
| `started_at` | string |  |  |
| `ended_at` | string |  |  |
| `start_station_name` | string |  |  |
| `start_station_id` | string |  |  |
| `end_station_name` | string |  |  |
| `end_station_id` | string |  |  |
| `start_lat` | string | oui | position GPS |
| `start_lng` | string | oui | position GPS |
| `end_lat` | string | oui | position GPS |
| `end_lng` | string | oui | position GPS |
| `member_casual` | string |  |  |
| `source_file` | string |  |  |
| `ingestion_ts` | timestamp |  |  |
| `month` | string |  |  |

## `silver.trips`

Trajets nettoyés, typés, dédoublonnés ; identifiant haché et positions arrondies (~100 m).

- **Couche** : Silver
- **Source** : bronze.events (topic trips) + bronze.trips_history
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : interne
- **Conservation** : 24 mois
- **Volume** : 14,276,782 lignes, 34 fichiers, 1346.0 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 20:53)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `ride_id` | string | oui | pseudonymisé (SHA-256 salé) |
| `rideable_type` | string |  |  |
| `started_at` | timestamp |  |  |
| `ended_at` | timestamp |  |  |
| `start_station_name` | string |  |  |
| `start_station_id` | string |  |  |
| `end_station_name` | string |  |  |
| `end_station_id` | string |  |  |
| `start_lat` | double | oui | arrondi à 3 décimales |
| `start_lng` | double |  |  |
| `end_lat` | double | oui | arrondi à 3 décimales |
| `end_lng` | double |  |  |
| `member_casual` | string |  |  |
| `ingestion_ts` | timestamp |  |  |
| `duration_min` | double |  |  |
| `trip_date` | date |  |  |
| `start_hour` | int |  |  |

## `silver.station_status`

Relevés temps réel GBFS nettoyés : vélos et bornes disponibles par station.

- **Couche** : Silver
- **Source** : bronze.events (topic gbfs_station_status)
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : publique
- **Conservation** : 24 mois
- **Volume** : 12,605 lignes, 1 fichiers, 0.1 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 20:54)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `station_id` | string |  |  |
| `num_bikes_available` | int |  |  |
| `num_ebikes_available` | int |  |  |
| `num_docks_available` | int |  |  |
| `num_bikes_disabled` | int |  |  |
| `num_docks_disabled` | int |  |  |
| `is_renting` | int |  |  |
| `is_returning` | int |  |  |
| `last_reported` | timestamp |  |  |
| `snapshot_ts` | timestamp |  |  |
| `ingestion_ts` | timestamp |  |  |

## `silver.stations`

État actuel de chaque station (dernier événement CDC) : nom, position, capacité.

- **Couche** : Silver
- **Source** : bronze.events (topic cdc.public.stations)
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : publique
- **Conservation** : tant que la station existe
- **Volume** : 2,500 lignes, 1 fichiers, 0.1 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 20:54)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `station_id` | string |  |  |
| `short_name` | string |  |  |
| `name` | string |  |  |
| `lat` | double |  |  |
| `lon` | double |  |  |
| `capacity` | int |  |  |
| `region_id` | string |  |  |
| `cdc_ts` | timestamp |  |  |

## `silver.techniciens`

Techniciens de rééquilibrage, sans nom, prénom ni téléphone (identifiant pseudonymisé).

- **Couche** : Silver
- **Source** : bronze.events (topic cdc.public.techniciens)
- **Responsable** : Membre 1 - ingestion, lakehouse et qualité
- **Sensibilité** : interne
- **Conservation** : durée du contrat + 12 mois
- **Volume** : 3 lignes, 1 fichiers, 0.0 Mo
- **Dernière opération Delta** : VACUUM END (17/12/2026 15:55)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `zone` | string |  |  |
| `cdc_ts` | timestamp |  |  |
| `technicien_pseudo` | string | oui | pseudonyme (SHA-256 salé) |

## `gold.station_flows_hourly`

Départs, arrivées et flux net par station et par heure.

- **Couche** : Gold
- **Source** : silver.trips, silver.stations
- **Responsable** : Membre 2 - analytics et ML
- **Sensibilité** : publique
- **Conservation** : 5 ans (agrégé, non personnel)
- **Volume** : 3,328,197 lignes, 9 fichiers, 49.4 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 21:02)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `station_id` | string |  |  |
| `departures` | bigint |  |  |
| `arrivals` | bigint |  |  |
| `member_departures` | bigint |  |  |
| `ebike_departures` | bigint |  |  |
| `net_flow` | bigint |  |  |
| `window_start` | timestamp |  |  |
| `window_end` | timestamp |  |  |
| `date` | date |  |  |
| `hour` | int |  |  |
| `day_of_week` | int |  |  |
| `is_weekend` | boolean |  |  |
| `name` | string |  |  |
| `capacity` | int |  |  |
| `lat` | double |  |  |
| `lon` | double |  |  |

## `gold.station_status_hourly`

Occupation moyenne des stations par heure, part du temps vide ou pleine.

- **Couche** : Gold
- **Source** : silver.station_status, silver.stations
- **Responsable** : Membre 2 - analytics et ML
- **Sensibilité** : publique
- **Conservation** : 5 ans
- **Volume** : 2,500 lignes, 1 fichiers, 0.1 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 21:02)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `station_id` | string |  |  |
| `hour_ts` | timestamp |  |  |
| `avg_bikes` | double |  |  |
| `avg_docks` | double |  |  |
| `capacity` | int |  |  |
| `pct_time_empty` | double |  |  |
| `pct_time_full` | double |  |  |
| `occupancy_rate` | double |  |  |

## `gold.kpi_daily`

Indicateurs par jour : trajets, durée moyenne, part d'abonnés et de vélos électriques.

- **Couche** : Gold
- **Source** : silver.trips
- **Responsable** : Membre 2 - analytics et ML
- **Sensibilité** : publique
- **Conservation** : 5 ans
- **Volume** : 93 lignes, 1 fichiers, 0.0 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 21:02)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `trip_date` | date |  |  |
| `trips` | bigint |  |  |
| `avg_duration_min` | double |  |  |
| `pct_members` | double |  |  |
| `pct_ebikes` | double |  |  |
| `active_stations` | bigint |  |  |

## `gold.cube_trips`

Cube GROUP BY CUBE(jour, heure, type d'usager, type de vélo).

- **Couche** : Gold
- **Source** : silver.trips
- **Responsable** : Membre 2 - analytics et ML
- **Sensibilité** : publique
- **Conservation** : 5 ans
- **Volume** : 1,800 lignes, 1 fichiers, 0.0 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 21:03)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `day_of_week` | int |  |  |
| `start_hour` | int |  |  |
| `member_casual` | string |  |  |
| `rideable_type` | string |  |  |
| `trips` | bigint |  |  |
| `avg_duration_min` | double |  |  |

## `gold.ml_features`

Features ML : une ligne par station et par heure, avec décalages et cibles (heure suivante).

- **Couche** : Gold
- **Source** : gold.station_flows_hourly, silver.stations, silver.trips
- **Responsable** : Membre 2 - analytics et ML
- **Sensibilité** : publique
- **Conservation** : 24 mois
- **Volume** : 4,767,334 lignes, 774 fichiers, 45.9 Mo
- **Dernière opération Delta** : WRITE (16/12/2026 21:07)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `station_id` | string |  |  |
| `hour_ts` | timestamp |  |  |
| `departures` | bigint |  |  |
| `arrivals` | bigint |  |  |
| `lat` | double |  |  |
| `lon` | double |  |  |
| `capacity` | int |  |  |
| `capacity_known` | int |  |  |
| `dep_lag1` | bigint |  |  |
| `arr_lag1` | bigint |  |  |
| `dep_same_hour_yesterday` | bigint |  |  |
| `arr_same_hour_yesterday` | bigint |  |  |
| `dep_same_hour_last_week` | bigint |  |  |
| `arr_same_hour_last_week` | bigint |  |  |
| `dep_last_3h` | bigint |  |  |
| `arr_last_3h` | bigint |  |  |
| `target_departures` | bigint |  |  |
| `target_arrivals` | bigint |  |  |
| `target_ts` | timestamp |  |  |
| `target_hour` | int |  |  |
| `target_dow` | int |  |  |
| `target_weekend` | int |  |  |
| `date` | date |  |  |

## `gold.station_risk`

Dernier scoring temps réel : vélos prévus dans 1 h et risque (vide / pleine / ok).

- **Couche** : Gold
- **Source** : bronze.events (GBFS en direct), gold.ml_features, modèles GBT
- **Responsable** : Membre 3 - orchestration, visualisation et gouvernance
- **Sensibilité** : publique
- **Conservation** : dernier calcul (historique dans serving.station_risk_history)
- **Volume** : 2,500 lignes, 1 fichiers, 0.2 Mo
- **Dernière opération Delta** : WRITE (17/12/2026 10:04)

| Colonne | Type | Donnée sensible | Traitement RGPD |
| --- | --- | --- | --- |
| `scored_at` | timestamp |  |  |
| `station_id` | string |  |  |
| `code` | string |  |  |
| `name` | string |  |  |
| `lat` | double |  |  |
| `lon` | double |  |  |
| `capacity` | int |  |  |
| `bikes_now` | int |  |  |
| `pred_departs` | double |  |  |
| `pred_arrivees` | double |  |  |
| `bikes_pred_1h` | double |  |  |
| `taux_pred_1h` | double |  |  |
| `risk` | string |  |  |
| `risk_level` | int |  |  |
| `gbfs_snapshot_ts` | timestamp |  |  |
| `reference_hour` | timestamp |  |  |
