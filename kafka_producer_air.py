# kafka_producer_air.py
import time
import json
from kafka import KafkaProducer
import pandas as pd

# Ruta al dataset original o limpio
INPUT_CSV = "/home/dneita/datos/calidad_aire_cali.csv"

# Cargar CSV
df = pd.read_csv(INPUT_CSV, header=0)

# Renombrar columnas
df = df.rename(columns={
    "PM10 (ug/m3)": "PM10_ug_m3",
    "PM2,5 (ug/m3)": "PM2_5_ug_m3",
    "O3  (ug/m3)": "O3_ug_m3",
    "Vel Viento  (m/s)": "Vel_Viento_m_s",
    "Dir Viento (Grados)": "Dir_Viento_Grados",
    "Temperatura (C°)": "Temperatura_C",
    "Humedad (%)": "Humedad",
    "Radiacion Solar (Watt/M2)": "Radiacion_Solar_Watt_M2",
    "Lluvia (mm)": "Lluvia_mm",
    "Fecha & Hora": "Fecha_Hora"
})

# Limpieza: reemplazar "ND" o vacíos por NaN
df.replace(["ND", "ND ", " ND", "NaN", "-", ""], pd.NA, inplace=True)

# Filtrar filas con fecha válida
df = df[df["Fecha_Hora"].notna()].reset_index(drop=True)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
)

print(f"✅ Producer listo. Cargadas {len(df)} filas. Enviando al topic 'sensor_data'... (Ctrl+C para detener)")

def safe_float(x):
    """Convierte a float si es válido, si no devuelve None."""
    try:
        if pd.isna(x): 
            return None
        x = str(x).replace(',', '.')
        return float(x)
    except Exception:
        return None

i = 0
n = len(df)

try:
    while True:
        row = df.iloc[i % n].to_dict()
        message = {
            "id": safe_float(row.get("_id")),
            "timestamp": row.get("Fecha_Hora"),
            "pm10": safe_float(row.get("PM10_ug_m3")),
            "pm25": safe_float(row.get("PM2_5_ug_m3")),
            "o3": safe_float(row.get("O3_ug_m3")),
            "temp": safe_float(row.get("Temperatura_C")),
            "humidity": safe_float(row.get("Humedad")),
            "rain": safe_float(row.get("Lluvia_mm"))
        }
        producer.send('sensor_data', value=message)
        print("📤 Sent:", message)
        time.sleep(1)  # Enviar un mensaje por segundo
        i += 1
except KeyboardInterrupt:
    print("\n🛑 Producer detenido por usuario.")
finally:
    producer.flush()
    producer.close()

