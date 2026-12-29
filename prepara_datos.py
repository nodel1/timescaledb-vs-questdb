"""Prepara las lecturas de la fábrica para la demo.

Añade a cada lectura una fecha repartida entre 2038 y 2042 y genera dos ficheros:
  datos/lecturas_500k.csv   las 500.000 lecturas originales
  datos/lecturas_5m.csv     escalado x10: cada lectura se repite 10 veces en otros momentos, con +-2% de variación
Uso: python prepara_datos.py [ruta del csv original]
"""
import csv, os, random, sys
from datetime import datetime, timedelta

AQUI = os.path.dirname(os.path.abspath(__file__))
ORIGEN = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    AQUI, 'datos', 'factory_sensor_simulator_2040.csv')
DATOS = os.path.join(AQUI, 'datos')
INICIO, FIN = datetime(2038, 1, 1), datetime(2043, 1, 1)
COPIAS = 10

# columnas numéricas que se varían en el escalado (las de sensores; los contadores y años se dejan igual)
SENSORES = ['Temperature_C', 'Vibration_mms', 'Sound_dB', 'Oil_Level_pct', 'Coolant_Level_pct', 'Power_Consumption_kW',
            'Laser_Intensity', 'Hydraulic_Pressure_bar', 'Coolant_Flow_L_min', 'Heat_Index']


def main():
    os.makedirs(DATOS, exist_ok=True)
    with open(ORIGEN, newline='') as f:
        r = csv.reader(f)
        cab = next(r)
        filas = list(r)
    n = len(filas)
    cab_out = ['Reading_TS'] + cab
    idx = [cab.index(c) for c in SENSORES]
    total = (FIN - INICIO).total_seconds()

    # 500k: una lectura cada 315 s, en el orden del fichero (como llegarían por la red)
    paso = total / n
    with open(os.path.join(DATOS, 'lecturas_500k.csv'), 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cab_out)
        for i, fila in enumerate(filas):
            w.writerow([(INICIO + timedelta(seconds=round(i * paso))).strftime('%Y-%m-%d %H:%M:%S')] + fila)

    # 5M: las 10 copias se reparten a lo largo de los 5 años, con la fecha siempre creciente
    rnd = random.Random(2026)
    paso = total / (n * COPIAS)
    with open(os.path.join(DATOS, 'lecturas_5m.csv'), 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cab_out)
        for k in range(COPIAS):
            for i, fila in enumerate(filas):
                nueva = list(fila)
                if k:
                    for j in idx:
                        if nueva[j]:
                            nueva[j] = f'{float(nueva[j]) * rnd.uniform(0.98, 1.02):.2f}'
                ts = INICIO + timedelta(seconds=round((k * n + i) * paso))
                w.writerow([ts.strftime('%Y-%m-%d %H:%M:%S')] + nueva)
    print('OK', n, 'y', n * COPIAS, 'lecturas en', DATOS)


if __name__ == '__main__':
    main()
