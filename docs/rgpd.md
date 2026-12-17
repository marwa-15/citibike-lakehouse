# Gouvernance, sécurité et conformité RGPD

## 1. Registre simplifié des traitements

| Donnée | Personnes concernées | Finalité | Base légale | Mesures |
| --- | --- | --- | --- | --- |
| Trajets (horaires, stations, positions GPS, type d'usager) | Usagers Citi Bike | Prévoir la disponibilité des vélos et planifier le rééquilibrage | Intérêt légitime de l'opérateur | Identifiant haché, positions arrondies, agrégation en Gold |
| Relevés temps réel des stations (GBFS) | Aucune (données de stations) | Monitoring temps réel | Données publiques | Aucune mesure nécessaire |
| Techniciens (nom, prénom, téléphone, zone) | Salariés | Affectation des interventions de rééquilibrage | Exécution du contrat de travail | Pseudonymisés dès Silver, accès restreint, effacement sur demande |

Les techniciens sont fictifs. Les trajets proviennent des données ouvertes de Citi Bike, déjà publiées sans nom d'usager.

## 2. Minimisation et pseudonymisation (couche Silver)

- `ride_id` est remplacé par une empreinte **SHA-256 salée** : on peut toujours compter et dédoublonner, mais pas remonter à l'identifiant d'origine sans le sel.
- Les **coordonnées GPS** sont arrondies à 3 décimales (environ 100 m).
- Les **nom, prénom et téléphone** des techniciens ne sortent jamais de Bronze : Silver ne garde qu'un pseudonyme et la zone.
- La couche **Gold** ne contient que des agrégats par station et par heure, donc plus aucune donnée personnelle.
- Un contrôle **Great Expectations** vérifie à chaque exécution qu'aucune colonne nominative n'existe dans `silver.techniciens`.
- Le **CDC Debezium** n'envoie plus la ligne complète lors d'une suppression (`REPLICA IDENTITY DEFAULT` sur `techniciens`).

## 3. Durées de conservation

| Couche | Durée | Mise en œuvre |
| --- | --- | --- |
| Kafka | 7 jours | `KAFKA_LOG_RETENTION_HOURS=168` |
| Bronze (données brutes) | 12 mois | `rgpd_tools.py retention --jours 365` (tâche planifiable dans Airflow) |
| Silver | 24 mois | idem |
| Gold (agrégats non personnels) | 5 ans | — |

Les durées par table sont aussi déclarées dans `governance/catalogue.yaml`.

## 4. Droit à l'effacement

`spark/governance/rgpd_tools.py effacer --id N` supprime une personne :

1. dans la **base source** PostgreSQL ;
2. dans **Bronze**, avec les messages CDC qui contiennent son nom et son téléphone ;
3. dans **Silver**, avec sa ligne pseudonymisée ;
4. puis lance un **VACUUM**. Sans lui, Delta Lake garderait les anciennes versions des fichiers, lisibles par « time travel ».

La commande `verifier --id N` prouve, avant et après, qu'il ne reste plus aucune trace. L'historique Delta (`DESCRIBE HISTORY`) garde la trace de l'opération (DELETE, VACUUM), mais pas des données.

## 5. Sécurité et contrôle d'accès

- **Rôle `analyste`** dans PostgreSQL : lecture seule, uniquement sur le schéma `serving` (agrégats). Aucun accès aux tables sources (`ingestion/postgres/security.sql`).
- **Interfaces protégées** par mot de passe : Superset, Grafana, Airflow.
- **Secrets** : le fichier `.env` est exclu de Git (`.gitignore`). Seul `.env.example` est publié.
- **Données hors Git** : `data/` n'est jamais versionné.

## 6. Catalogue de métadonnées

`spark/governance/build_catalog.py` produit `docs/catalogue_donnees.md` et les tables `serving.data_catalog` et `serving.data_catalog_columns`, consultables dans Superset. Pour chaque table, le catalogue donne sa couche, sa description, sa source, son responsable, sa sensibilité et sa durée de conservation, sa volumétrie et sa dernière mise à jour, ainsi que la liste de ses colonnes, avec celles qui sont sensibles.

## 7. Limites

- Les mots de passe sont simples (`admin/admin`, `citibike`), car il s'agit d'un environnement de démonstration local. En production, il faudrait un coffre à secrets et le chiffrement TLS.
- Un message Kafka ne peut pas être supprimé individuellement : l'effacement dans Kafka repose sur la rétention de 7 jours.
- Le sel de pseudonymisation est dans le code. En production, il serait stocké comme un secret.
- Pas de chiffrement au repos des fichiers Delta.
