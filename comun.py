"""Conexiones y utilidades comunes de la demo."""
import csv, os, statistics, subprocess, time

import psycopg
import requests

AQUI = os.path.dirname(os.path.abspath(__file__))
DATOS = os.path.join(AQUI, 'datos')
RESULTADOS = os.path.join(AQUI, 'resultados')

PG = 'host=localhost port=5433 dbname=fabrica user=noel password=noel'
QDB = 'host=localhost port=8812 dbname=qdb user=admin password=quest'
QDB_HTTP = 'http://localhost:9000'
INFLUX = 'http://localhost:8086'
INFLUX_ORG, INFLUX_BUCKET = 'demo', 'fabrica'
INFLUX_HDR = {'Authorization': 'Token token-demo'}

CSV = {'500k': 'lecturas_500k.csv', '5m': 'lecturas_5m.csv'}


def pg(autocommit=True):
    return psycopg.connect(PG, autocommit=autocommit)


def ejecuta_fichero(c, nombre):
    """Ejecuta un .sql de la carpeta sql sentencia a sentencia (algunas no pueden ir dentro de una transacción)."""
    texto = open(os.path.join(AQUI, 'sql', nombre), encoding='utf-8').read()
    texto = '\n'.join(l for l in texto.splitlines() if not l.startswith('--'))
    for sentencia in texto.split(';'):
        if sentencia.strip():
            c.execute(sentencia)


def qdb():
    return psycopg.connect(QDB, autocommit=True)


def qdb_exec(sql):
    """Lanza una sentencia en QuestDB por su API HTTP y devuelve el JSON."""
    r = requests.get(f'{QDB_HTTP}/exec', params={'query': sql}, timeout=3600)
    r.raise_for_status()
    return r.json()


def flux(query):
    """Lanza una consulta Flux en InfluxDB y devuelve el CSV de respuesta."""
    r = requests.post(f'{INFLUX}/api/v2/query', params={'org': INFLUX_ORG}, timeout=3600,
                      headers={**INFLUX_HDR, 'Content-Type': 'application/vnd.flux', 'Accept': 'application/csv'},
                      data=query.encode())
    r.raise_for_status()
    return r.text


def du(contenedor, ruta):
    """Bytes que ocupa una carpeta dentro de un contenedor."""
    out = subprocess.run(['docker', 'exec', contenedor, 'sh', '-c', f'du -sb {ruta} | cut -f1'],
                         capture_output=True, text=True, check=True).stdout
    return int(out.split()[0])


def mediana(fn, veces=5):
    """Ejecuta fn una vez para calentar la caché y luego `veces` más; devuelve la mediana en ms."""
    fn()
    t = []
    for _ in range(veces):
        t0 = time.perf_counter()
        fn()
        t.append((time.perf_counter() - t0) * 1000)
    return statistics.median(t)


def guarda(nombre, filas, cabecera, mezcla=False):
    """Guarda los resultados; con mezcla=True conserva las filas de los sistemas que no se han medido ahora."""
    os.makedirs(RESULTADOS, exist_ok=True)
    ruta = os.path.join(RESULTADOS, nombre)
    if mezcla and os.path.exists(ruta):
        nuevos = {f[0] for f in filas}
        with open(ruta, encoding='utf-8') as f:
            viejas = [r for r in list(csv.reader(f, delimiter=';'))[1:] if r and r[0] not in nuevos]
        filas = viejas + filas
    with open(ruta, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f, delimiter=';')
        w.writerow(cabecera)
        w.writerows(filas)
    print('Guardado', ruta)
