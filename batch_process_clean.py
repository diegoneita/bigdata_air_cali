from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, avg, count, to_timestamp, trim, when
from pyspark.sql.types import FloatType

# === 1. Crear sesión Spark ===
spark = SparkSession.builder \
    .appName("CalidadAireCali_Batch_Final_Robusto") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# === 2. Leer dataset ===
input_path = "/home/dneita/datos/calidad_aire_cali.csv"
df = spark.read.option("header", True).option("encoding", "UTF-8").csv(input_path)

print("=== Esquema original ===")
df.printSchema()

# === 3. Limpiar nombres de columnas ===
def limpiar_nombre(nombre):
    reemplazos = [" ", "&", ",", "°", "(", ")", ".", "%", "/", "ó", "ú"]
    limpio = nombre
    for r in reemplazos:
        limpio = limpio.replace(r, "_")
    while "__" in limpio:
        limpio = limpio.replace("__", "_")
    return limpio.strip("_")

for old_col in df.columns:
    df = df.withColumnRenamed(old_col, limpiar_nombre(old_col))

print("\n=== Columnas limpias ===")
print(df.columns)

# === 4. Limpiar valores de texto ===
for c in df.columns:
    df = df.withColumn(c, regexp_replace(col(c), '"', ''))         # quitar comillas
    df = df.withColumn(c, regexp_replace(col(c), 'ND', ''))        # quitar ND
    df = df.withColumn(c, regexp_replace(col(c), ',', '.'))        # cambiar coma decimal a punto
    df = df.withColumn(c, trim(col(c)))                            # quitar espacios

# === 5. Convertir columnas numéricas con try_cast ===
# Spark 4.0 tiene try_cast nativo, pero usaremos una forma universal para cualquier versión.
columnas_numericas = [
    "PM10_ug_m3", "PM2_5_ug_m3", "O3_ug_m3", "Vel_Viento_m_s",
    "Dir_Viento_Grados", "Temperatura_C", "Humedad",
    "Radiacion_Solar_Watt_M2", "Lluvia_mm"
]

for c in columnas_numericas:
    if c in df.columns:
        df = df.withColumn(
            c,
            when((col(c) == "") | (col(c).isNull()), None)
            .otherwise(col(c).cast(FloatType()))
        )

# === 6. Crear columna de timestamp ===
if "Fecha_Hora" in df.columns:
    df = df.withColumn("timestamp", to_timestamp("Fecha_Hora"))
elif "Fecha__Hora" in df.columns:
    df = df.withColumn("timestamp", to_timestamp("Fecha__Hora"))

print("\n=== Muestra de datos limpios ===")
df.select(df.columns).show(10, truncate=False)

# === 7. Agregar análisis exploratorio ===
agg_df = (
    df.agg(
        avg("PM10_ug_m3").alias("avg_pm10"),
        avg("PM2_5_ug_m3").alias("avg_pm25"),
        avg("O3_ug_m3").alias("avg_o3"),
        avg("Temperatura_C").alias("avg_temp"),
        avg("Humedad").alias("avg_humidity"),
        count("*").alias("total_records")
    )
)

print("\n=== Promedios generales ===")
agg_df.show(truncate=False)

# === 8. Guardar resultado limpio ===
output_path = "/home/dneita/bigdata_air/output/calidad_aire_limpio"
df.write.mode("overwrite").csv(output_path, header=True)

print(f"\n✅ Datos limpios guardados en: {output_path}")

spark.stop()

