"""Carga las lecturas en los cuatro sistemas y mide el tiempo y el espacio.

Uso: python carga.py 500k     (o 5m para el escalado x10)
Resultado: resultados/carga_<tamaño>.csv
"""
import csv, gzip, os, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from comun import (CSV, ejecuta_fichero, DATOS, INFLUX, INFLUX_BUCKET, INFLUX_HDR, INFLUX_ORG, AQUI, du, guarda, pg, qdb_exec)

ENTEROS = {'installation_year', 'operational_hours', 'last_maintenance_days_ago', 'maintenance_history_count',
           'failure_history_count', 'error_codes_last_30_days', 'ai_override_events'}
BOOLEANOS = {'ai_supervision', 'failure_within_7_days'}


def carga_postgres(fichero):
    with pg() as c:
        ejecuta_fichero(c, '01_tablas_postgres.sql')
        res = []
        for tabla in ('lecturas_pg', 'lecturas_ts'):
            t0 = time.perf_counter()
            c.execute(f"COPY {tabla} FROM '/datos/{fichero}' WITH (FORMAT csv, HEADER true)")
            seg = time.perf_counter() - t0
            c.execute(f'VACUUM ANALYZE {tabla}')
            if tabla == 'lecturas_pg':
                tam = c.execute("SELECT pg_total_relation_size('lecturas_pg')").fetchone()[0]
                nombre = 'PostgreSQL'
            else:
                tam = c.execute("SELECT hypertable_size('lecturas_ts')").fetchone()[0]
                nombre = 'TimescaleDB'
            filas = c.execute(f'SELECT count(*) FROM {tabla}').fetchone()[0]
            print(f'{nombre}: {filas} filas en {seg:.1f} s, {tam / 2**20:.0f} MB')
            res.append([nombre, filas, round(seg, 1), tam])
        return res


def carga_questdb(fichero):
    qdb_exec('DROP TABLE IF EXISTS lecturas')
    qdb_exec(open(os.path.join(AQUI, 'sql', '02_tabla_questdb.sql'), encoding='utf-8').read())
    t0 = time.perf_counter()
    id_ = qdb_exec(f"COPY lecturas FROM '{fichero}' WITH HEADER true TIMESTAMP 'reading_ts' "
                   f"FORMAT 'yyyy-MM-dd HH:mm:ss' PARTITION BY MONTH ON ERROR SKIP_ROW")['dataset'][0][0]
    while True:
        time.sleep(0.5)
        estado = qdb_exec(f"SELECT status, errors FROM sys.text_import_log WHERE id = '{id_}' "
                          f"AND phase IS NULL ORDER BY ts DESC LIMIT 1")['dataset']
        if estado and estado[0][0] in ('finished', 'failed', 'cancelled'):
            break
    seg = time.perf_counter() - t0
    if estado[0][0] != 'finished':
        sys.exit(f'QuestDB: la importación ha acabado en {estado[0][0]}')
    filas = qdb_exec('SELECT count() FROM lecturas')['dataset'][0][0]
    # La partición abierta reserva 16 MB por columna aunque tenga pocas filas: se mide lo que ocupan las
    # particiones ya cerradas y se escala a todas las filas
    parts = sorted(qdb_exec("SELECT name, diskSize, numRows FROM table_partitions('lecturas')")['dataset'])[:-1]
    tam = round(sum(p[1] for p in parts) * filas / sum(p[2] for p in parts))
    print(f'QuestDB: {filas} filas en {seg:.1f} s, {tam / 2**20:.0f} MB')
    return [['QuestDB', filas, round(seg, 1), tam]]


def bucket_vacio():
    """Borra y vuelve a crear el bucket de InfluxDB."""
    org = requests.get(f'{INFLUX}/api/v2/orgs', params={'org': INFLUX_ORG}, headers=INFLUX_HDR).json()['orgs'][0]['id']
    for b in requests.get(f'{INFLUX}/api/v2/buckets', params={'name': INFLUX_BUCKET}, headers=INFLUX_HDR).json()['buckets']:
        requests.delete(f'{INFLUX}/api/v2/buckets/{b["id"]}', headers=INFLUX_HDR).raise_for_status()
    requests.post(f'{INFLUX}/api/v2/buckets', headers=INFLUX_HDR,
                  json={'orgID': org, 'name': INFLUX_BUCKET,   # sin caducidad y con shards de 30 días, como los trozos mensuales
                        'retentionRules': [{'type': 'expire', 'everySeconds': 0, 'shardGroupDurationSeconds': 2592000}]}
                  ).raise_for_status()


def linea(cab, fila):
    """Una lectura en line protocol: medida,etiqueta campo=valor,... instante."""
    campos = []
    for k, v in zip(cab[3:], fila[3:]):
        if v == '':
            continue
        if k in ENTEROS:
            campos.append(f'{k}={int(float(v))}i')
        elif k in BOOLEANOS:
            campos.append(f'{k}={v.lower()}')
        else:
            campos.append(f'{k}={v}')
    ts = int(datetime.fromisoformat(fila[0]).replace(tzinfo=timezone.utc).timestamp())
    return f'lecturas,machine_type={fila[2]} machine_id="{fila[1]}",{",".join(campos)} {ts}'


def envia(lineas):
    r = requests.post(f'{INFLUX}/api/v2/write', params={'org': INFLUX_ORG, 'bucket': INFLUX_BUCKET, 'precision': 's'},
                      headers={**INFLUX_HDR, 'Content-Encoding': 'gzip'},
                      data=gzip.compress('\n'.join(lineas).encode(), 1), timeout=600)
    r.raise_for_status()


def tam_influx():
    out = subprocess.run(['docker', 'exec', 'series-influxdb', 'sh', '-c',
                          "find /var/lib/influxdb2/engine/data -path '*_series*' -prune -o -type f -print0 | xargs -0 cat | wc -c"],
                         capture_output=True, text=True, check=True).stdout
    return int(out.split()[0])


def carga_influx(fichero):
    bucket_vacio()
    t0 = time.perf_counter()
    filas = 0
    with open(os.path.join(DATOS, fichero), newline='') as f, ThreadPoolExecutor(8) as pool:
        r = csv.reader(f)
        cab = [c.lower() for c in next(r)]
        lote, trabajos = [], []
        for fila in r:
            lote.append(linea(cab, fila))
            filas += 1
            if len(lote) == 10000:
                trabajos.append(pool.submit(envia, lote))
                lote = []
        if lote:
            trabajos.append(pool.submit(envia, lote))
        for t in trabajos:
            t.result()
    seg = time.perf_counter() - t0
    # espera a que InfluxDB pase la WAL a ficheros TSM comprimidos y termine de compactar; se miden los ficheros
    # de datos (TSM) y de índice (TSI), sin el fichero de series, que reserva espacio fijo por adelantado
    anterior = -1
    for _ in range(20):
        time.sleep(15)
        tam = tam_influx()
        wal = du('series-influxdb', '/var/lib/influxdb2/engine/wal')
        if wal < 4 * 2**20 and tam == anterior:
            break
        anterior = tam
    print(f'InfluxDB: {filas} puntos en {seg:.1f} s, {tam / 2**20:.0f} MB')
    return [['InfluxDB', filas, round(seg, 1), tam]]


if __name__ == '__main__':
    tam = sys.argv[1] if len(sys.argv) > 1 else '500k'
    fichero = CSV[tam]
    sistemas = sys.argv[2:] or ['postgres', 'questdb', 'influx']
    res = []
    if 'postgres' in sistemas:
        res += carga_postgres(fichero)
    if 'questdb' in sistemas:
        res += carga_questdb(fichero)
    if 'influx' in sistemas:
        res += carga_influx(fichero)
    guarda(f'carga_{tam}.csv', res, ['sistema', 'filas', 'segundos', 'bytes'], mezcla=True)
