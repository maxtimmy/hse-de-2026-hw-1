CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE TABLE IF NOT EXISTS raw.geocoding_batches (
    batch_id TEXT PRIMARY KEY,
    source_query TEXT NOT NULL,
    payload JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS stg.geocoding_locations (
    batch_id TEXT NOT NULL REFERENCES raw.geocoding_batches(batch_id),
    location_id BIGINT NOT NULL,
    name TEXT NOT NULL,
    country TEXT,
    country_code CHAR(2),
    admin1 TEXT,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    elevation_m DOUBLE PRECISION,
    population BIGINT,
    timezone TEXT,
    feature_code TEXT,
    PRIMARY KEY (batch_id, location_id)
);
CREATE TABLE IF NOT EXISTS ods.geocoding_locations (
    location_id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    country TEXT,
    country_code CHAR(2),
    admin1 TEXT,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    elevation_m DOUBLE PRECISION,
    population BIGINT CHECK (population IS NULL OR population >= 0),
    timezone TEXT,
    feature_code TEXT,
    source_query TEXT NOT NULL,
    source_batch_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ods.etl_state (
    pipeline_name TEXT PRIMARY KEY,
    last_batch_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ods.geocoding_locations_history (
    history_id BIGSERIAL PRIMARY KEY,
    location_id BIGINT NOT NULL,
    name TEXT NOT NULL,
    country TEXT,
    country_code CHAR(2),
    admin1 TEXT,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    elevation_m DOUBLE PRECISION,
    population BIGINT CHECK (population IS NULL OR population >= 0),
    timezone TEXT,
    feature_code TEXT,
    source_batch_id TEXT NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    is_current BOOLEAN NOT NULL,
    CHECK (valid_to IS NULL OR valid_to > valid_from),
    CHECK ((is_current AND valid_to IS NULL) OR (NOT is_current AND valid_to IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_geocoding_locations_history_current
    ON ods.geocoding_locations_history(location_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_geocoding_locations_history_period
    ON ods.geocoding_locations_history(location_id, valid_from, valid_to);
