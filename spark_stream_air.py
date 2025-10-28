# spark_stream_air.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("CalidadAire_Streaming") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Definir esquema esperado del mensaje JSON
schema = StructType([
    StructField("id", FloatType(), True),
    StructField("timestamp", StringType(), True),
    StructField("pm10", FloatType(), True),
    StructField("pm25", FloatType(), True),
    StructField("o3", FloatType(), True),
    StructField("temp", FloatType(), True),
    StructField("humidity", FloatType(), True),
    StructField("rain", FloatType(), True)
])

# Leer datos del topic de Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sensor_data") \
    .option("startingOffsets", "latest") \
    .load()

# Convertir el valor del mensaje de Kafka de binario a string y luego a columnas
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*")

# Convertir el timestamp a formato adecuado
df_parsed = df_parsed.withColumn("timestamp", col("timestamp").cast(TimestampType()))

# Calcular promedios en microbatch (cada 10 segundos)
df_stats = df_parsed.groupBy().agg(
    avg("pm10").alias("avg_pm10"),
    avg("pm25").alias("avg_pm25"),
    avg("o3").alias("avg_o3"),
    avg("temp").alias("avg_temp"),
    avg("humidity").alias("avg_humidity")
)

# Mostrar resultados en consola
query = df_stats.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()

