CREATE TABLE IF NOT EXISTS stations (
    station_id   TEXT PRIMARY KEY,
    short_name   TEXT,
    name         TEXT NOT NULL,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    capacity     INTEGER,
    region_id    TEXT,
    updated_at   TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Données personnelles fictives (pour la partie RGPD)
CREATE TABLE IF NOT EXISTS techniciens (
    technicien_id SERIAL PRIMARY KEY,
    nom           TEXT NOT NULL,
    prenom        TEXT NOT NULL,
    telephone     TEXT,
    zone          TEXT,
    updated_at    TIMESTAMP NOT NULL DEFAULT NOW()
);

ALTER TABLE stations    REPLICA IDENTITY FULL;
ALTER TABLE techniciens REPLICA IDENTITY FULL;

INSERT INTO techniciens (nom, prenom, telephone, zone) VALUES
    ('Martin',  'Lucas',  '+1-212-555-0101', 'Manhattan'),
    ('Garcia',  'Sofia',  '+1-212-555-0102', 'Brooklyn'),
    ('Johnson', 'Ethan',  '+1-212-555-0103', 'Queens'),
    ('Nguyen',  'Mai',    '+1-212-555-0104', 'Bronx');