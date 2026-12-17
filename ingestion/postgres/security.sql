-- Sécurité et minimisation des données dans PostgreSQL.
-- Usage (cmd) : docker exec -i postgres psql -U citibike -d citibike < ingestion\postgres\security.sql

-- 1. Rôle "analyste" : lecture seule, uniquement sur les tables agrégées du schéma serving.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyste') THEN
    CREATE ROLE analyste LOGIN PASSWORD 'analyste';
  END IF;
END $$;

GRANT CONNECT ON DATABASE citibike TO analyste;
GRANT USAGE ON SCHEMA serving TO analyste;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO analyste;
-- les tables recréées plus tard par les jobs Spark restent lisibles par l'analyste
ALTER DEFAULT PRIVILEGES FOR ROLE citibike IN SCHEMA serving GRANT SELECT ON TABLES TO analyste;

-- 2. Aucun accès aux tables sources (données nominatives des techniciens).
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM analyste;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;

-- 3. Minimisation du CDC : à la suppression d'un technicien, Debezium n'envoie plus
--    l'ancienne ligne complète (nom, téléphone), seulement sa clé.
ALTER TABLE techniciens REPLICA IDENTITY DEFAULT;

-- 4. Vérification
SELECT grantee, table_schema, table_name, privilege_type
FROM information_schema.role_table_grants
WHERE grantee = 'analyste'
ORDER BY table_schema, table_name;
