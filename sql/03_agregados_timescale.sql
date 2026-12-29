-- Se ejecuta como noel en la base fabrica; lo lanza consultas.py

-- Resumen mensual por tipo de máquina
CREATE MATERIALIZED VIEW lecturas_mes WITH (timescaledb.continuous) AS
SELECT time_bucket('1 month', reading_ts) AS mes, machine_type,
       avg(temperature_c) AS temp_media, max(temperature_c) AS temp_max,
       avg(power_consumption_kw) AS consumo_medio, count(*) AS lecturas
FROM lecturas_ts
GROUP BY 1, 2
WITH NO DATA;

-- Resumen diario por tipo de máquina (lo usa el panel de Grafana)
CREATE MATERIALIZED VIEW lecturas_dia WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', reading_ts) AS dia, machine_type,
       avg(temperature_c) AS temp_media, avg(vibration_mms) AS vibracion_media,
       avg(power_consumption_kw) AS consumo_medio, count(*) AS lecturas,
       sum(CASE WHEN failure_within_7_days THEN 1 ELSE 0 END) AS alertas_fallo
FROM lecturas_ts
GROUP BY 1, 2
WITH NO DATA;

-- Política para que se actualicen solos cada hora
SELECT add_continuous_aggregate_policy('lecturas_dia', start_offset => NULL, end_offset => INTERVAL '1 hour',
                                       schedule_interval => INTERVAL '1 hour');
