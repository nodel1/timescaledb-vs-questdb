# TimescaleDB frente a QuestDB

Autor: Noel Del Río González

## Qué es

Comparativa de bases de datos para series temporales con lecturas de los sensores de una fábrica. Carga los mismos datos
en TimescaleDB y QuestDB, con PostgreSQL e InfluxDB como referencia, y mide el tiempo de carga, el espacio en disco y la
velocidad de cuatro consultas. Un panel de Grafana muestra las lecturas.

## Resultados con 5 millones de lecturas

| Sistema | Carga | Espacio | Media mensual por máquina (C2) | Media anual de todo (C4) |
| --- | --- | --- | --- | --- |
| PostgreSQL | 36,0 s | 1.116 MB | 636,2 ms | 1.619,5 ms |
| TimescaleDB | 43,9 s | 1.113 MB (238 MB comprimida) | 184,2 ms (1,2 ms con agregado continuo) | 703,0 ms |
| QuestDB | 7,1 s | 432 MB | 22,4 ms | 24,9 ms |
| InfluxDB | 41,5 s | 438 MB | 20,6 ms | 661,3 ms |

Cada consulta es la mediana de cinco ejecuciones en un ordenador personal. Todas las medidas, también con 500.000
lecturas, están en `resultados/`.

## Contenido

| Archivo o carpeta | Descripción |
| --- | --- |
| `docker-compose.yml` | TimescaleDB, QuestDB, InfluxDB y Grafana |
| `prepara_datos.py` | Genera los ficheros de 500.000 y 5 millones de lecturas |
| `carga.py` | Carga los datos y mide el tiempo y el espacio |
| `consultas.py` | Lanza las consultas, comprime TimescaleDB y crea sus agregados continuos |
| `comun.py` | Conexiones y funciones comunes |
| `sql/` | Tablas y agregados |
| `grafana/` | Conexión y panel, ya configurados |
| `resultados/` | Medidas en CSV |

## Cómo arrancarlo

Hace falta Docker Desktop y Python 3. Los datos no se incluyen: hay que poner el fichero
`factory_sensor_simulator_2040.csv` (500.000 lecturas simuladas) en la carpeta `datos/`.

```bash
pip install -r requirements.txt
python prepara_datos.py
docker compose up -d
python carga.py 5m
python consultas.py 5m
```

Con `500k` en lugar de `5m` se usa el fichero pequeño. Grafana queda en http://localhost:3000. Para pararlo todo:
`docker compose down -v`. Las contraseñas del proyecto son de prueba, solo para uso local.

## Licencia

MIT
