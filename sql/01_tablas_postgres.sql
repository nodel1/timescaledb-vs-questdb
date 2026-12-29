-- Se ejecuta como noel en la base fabrica (contenedor series-timescaledb); lo lanza carga.py

-- TABLA NORMAL DE POSTGRESQL (REFERENCIA)
DROP TABLE IF EXISTS lecturas_pg;
CREATE TABLE lecturas_pg (
    reading_ts                 TIMESTAMP NOT NULL,
    machine_id                 VARCHAR(12),
    machine_type               VARCHAR(30),
    installation_year          SMALLINT,
    operational_hours          INTEGER,
    temperature_c              REAL,
    vibration_mms              REAL,
    sound_db                   REAL,
    oil_level_pct              REAL,
    coolant_level_pct          REAL,
    power_consumption_kw       REAL,
    last_maintenance_days_ago  SMALLINT,
    maintenance_history_count  SMALLINT,
    failure_history_count      SMALLINT,
    ai_supervision             BOOLEAN,
    error_codes_last_30_days   SMALLINT,
    remaining_useful_life_days REAL,
    failure_within_7_days      BOOLEAN,
    laser_intensity            REAL,
    hydraulic_pressure_bar     REAL,
    coolant_flow_l_min         REAL,
    heat_index                 REAL,
    ai_override_events         SMALLINT
);
CREATE INDEX lecturas_pg_ts ON lecturas_pg (reading_ts DESC);
CREATE INDEX lecturas_pg_tipo_ts ON lecturas_pg (machine_type, reading_ts DESC);

-- HYPERTABLE DE TIMESCALEDB
DROP MATERIALIZED VIEW IF EXISTS lecturas_mes;
DROP MATERIALIZED VIEW IF EXISTS lecturas_dia;
DROP TABLE IF EXISTS lecturas_ts;
CREATE TABLE lecturas_ts (LIKE lecturas_pg);
SELECT create_hypertable('lecturas_ts', by_range('reading_ts', INTERVAL '1 month'));
CREATE INDEX lecturas_ts_tipo_ts ON lecturas_ts (machine_type, reading_ts DESC);
