"""Lanza las consultas C1-C4 en los cuatro sistemas, comprime la hypertable y crea el agregado continuo.

Uso: python consultas.py 500k     (o 5m); antes hay que haber lanzado carga.py con el mismo tamaño
Resultado: resultados/consultas_<tamaño>.csv y resultados/compresion_<tamaño>.csv
"""
import os, sys, time

from comun import AQUI, ejecuta_fichero, flux, guarda, mediana, pg, qdb_exec

DESDE_RANGO = "from(bucket: \"fabrica\") |> range(start: {a}T00:00:00Z, stop: {b}T00:00:00Z)"
SQL_PG = {
    'C1': """SELECT reading_ts, machine_id, temperature_c, vibration_mms, power_consumption_kw FROM {t}
             WHERE machine_type = 'CNC_Mill' AND reading_ts >= '2040-03-01' AND reading_ts < '2040-04-01'
             ORDER BY reading_ts""",
    'C2': """SELECT {mes} AS mes, machine_type, avg(temperature_c) FROM {t}
             WHERE reading_ts >= '2040-01-01' AND reading_ts < '2041-01-01' GROUP BY 1, 2 ORDER BY 1, 2""",
    'C3': """SELECT DISTINCT ON (machine_type) machine_type, reading_ts, temperature_c FROM {t}
             ORDER BY machine_type, reading_ts DESC""",
    'C4': """SELECT {anio} AS anio, avg(power_consumption_kw) FROM {t} GROUP BY 1 ORDER BY 1""",
}
SQL_QDB = {
    'C1': """SELECT reading_ts, machine_id, temperature_c, vibration_mms, power_consumption_kw FROM lecturas
             WHERE machine_type = 'CNC_Mill' AND reading_ts >= '2040-03-01' AND reading_ts < '2040-04-01'
             ORDER BY reading_ts""",
    'C2': """SELECT reading_ts AS mes, machine_type, avg(temperature_c) FROM lecturas
             WHERE reading_ts >= '2040-01-01' AND reading_ts < '2041-01-01' SAMPLE BY 1M ALIGN TO CALENDAR""",
    'C3': """SELECT machine_type, reading_ts, temperature_c FROM lecturas LATEST ON reading_ts PARTITION BY machine_type""",
    'C4': """SELECT reading_ts AS anio, avg(power_consumption_kw) FROM lecturas SAMPLE BY 1y ALIGN TO CALENDAR""",
}
FLUX = {
    'C1': DESDE_RANGO.format(a='2040-03-01', b='2040-04-01') + """
          |> filter(fn: (r) => r._measurement == "lecturas" and r.machine_type == "CNC_Mill")
          |> filter(fn: (r) => r._field == "machine_id" or r._field == "temperature_c" or r._field == "vibration_mms" or r._field == "power_consumption_kw")
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")""",
    'C2': DESDE_RANGO.format(a='2040-01-01', b='2041-01-01') + """
          |> filter(fn: (r) => r._measurement == "lecturas" and r._field == "temperature_c")
          |> aggregateWindow(every: 1mo, fn: mean, createEmpty: false)""",
    'C3': DESDE_RANGO.format(a='2038-01-01', b='2043-01-01') + """
          |> filter(fn: (r) => r._measurement == "lecturas" and r._field == "temperature_c")
          |> last()""",
    'C4': DESDE_RANGO.format(a='2038-01-01', b='2043-01-01') + """
          |> filter(fn: (r) => r._measurement == "lecturas" and r._field == "power_consumption_kw")
          |> group() |> aggregateWindow(every: 1y, fn: mean, createEmpty: false)""",
}
SQL_CAGG = """SELECT mes, machine_type, temp_media FROM lecturas_mes
              WHERE mes >= '2040-01-01' AND mes < '2041-01-01' ORDER BY 1, 2"""


def pg_sql(clave, tabla, timescale):
    mes = "time_bucket('1 month', reading_ts)" if timescale else "date_trunc('month', reading_ts)"
    anio = "time_bucket('1 year', reading_ts)" if timescale else "date_trunc('year', reading_ts)"
    return SQL_PG[clave].format(t=tabla, mes=mes, anio=anio)


def corre(c, sql):
    return lambda: c.execute(sql).fetchall()


def descomprime(c):
    c.execute("SELECT decompress_chunk(ch, true) FROM show_chunks('lecturas_ts') ch")


def comprime(c):
    """Activa la compresión por columnas de TimescaleDB y comprime todos los trozos."""
    antes = c.execute("SELECT hypertable_size('lecturas_ts')").fetchone()[0]
    c.execute("""ALTER TABLE lecturas_ts SET (timescaledb.compress,
                 timescaledb.compress_segmentby = 'machine_type', timescaledb.compress_orderby = 'reading_ts DESC')""")
    t0 = time.perf_counter()
    c.execute("SELECT compress_chunk(ch) FROM show_chunks('lecturas_ts') ch")
    seg = time.perf_counter() - t0
    c.execute('VACUUM ANALYZE lecturas_ts')
    despues = c.execute("SELECT hypertable_size('lecturas_ts')").fetchone()[0]
    print(f'Compresión: {antes / 2**20:.0f} MB -> {despues / 2**20:.0f} MB en {seg:.1f} s')
    return antes, despues, seg


def agregado_continuo(c):
    """Resumen mensual que TimescaleDB mantiene solo; se rellena con todo el histórico."""
    ejecuta_fichero(c, '03_agregados_timescale.sql')
    t0 = time.perf_counter()
    c.execute("CALL refresh_continuous_aggregate('lecturas_mes', NULL, NULL)")
    c.execute("CALL refresh_continuous_aggregate('lecturas_dia', NULL, NULL)")
    return time.perf_counter() - t0


if __name__ == '__main__':
    tam = sys.argv[1] if len(sys.argv) > 1 else '500k'
    sistemas = sys.argv[2:] or ['postgres', 'questdb', 'influx']
    res = []
    if 'postgres' in sistemas:
        with pg() as c:
            c.execute('DROP MATERIALIZED VIEW IF EXISTS lecturas_mes')
            c.execute('DROP MATERIALIZED VIEW IF EXISTS lecturas_dia')
            if c.execute("SELECT compression_enabled FROM timescaledb_information.hypertables "
                         "WHERE hypertable_name = 'lecturas_ts'").fetchone()[0]:
                descomprime(c)
                c.execute("ALTER TABLE lecturas_ts SET (timescaledb.compress = false)")
                c.execute('VACUUM ANALYZE lecturas_ts')
            for k in SQL_PG:
                res.append(['PostgreSQL', k, round(mediana(corre(c, pg_sql(k, 'lecturas_pg', False))), 1)])
                res.append(['TimescaleDB', k, round(mediana(corre(c, pg_sql(k, 'lecturas_ts', True))), 1)])
                print(res[-2], res[-1])
            antes, despues, seg = comprime(c)
            for k in SQL_PG:
                res.append(['TimescaleDB comprimida', k, round(mediana(corre(c, pg_sql(k, 'lecturas_ts', True))), 1)])
                print(res[-1])
            seg_cagg = agregado_continuo(c)
            res.append(['TimescaleDB agregado continuo', 'C2', round(mediana(corre(c, SQL_CAGG)), 1)])
            print(res[-1])
        guarda(f'compresion_{tam}.csv', [[antes, despues, round(seg, 1), round(seg_cagg, 1)]],
               ['bytes_antes', 'bytes_despues', 'segundos_compresion', 'segundos_agregados'])
    for k in SQL_QDB:
        if 'questdb' in sistemas:
            res.append(['QuestDB', k, round(mediana(lambda: qdb_exec(SQL_QDB[k])), 1)])
            print(res[-1])
        if 'influx' in sistemas:
            res.append(['InfluxDB', k, round(mediana(lambda: flux(FLUX[k])), 1)])
            print(res[-1])
    guarda(f'consultas_{tam}.csv', res, ['sistema', 'consulta', 'mediana_ms'], mezcla=True)
