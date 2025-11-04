# ================================================================
# CURSO: Big Data (202016911)
# AUTOR: Yoan Nicolás Castellanos Cristancho
# ARCHIVO: batch_processing.py
# DESCRIPCIÓN:
# Procesamiento batch del conjunto de datos meteorológicos:
# limpieza, análisis exploratorio (EDA) y almacenamiento optimizado.
# ================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when, avg, stddev
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType

# Inicializar SparkSession
spark = SparkSession.builder.appName("Batch_Sensor_Processing").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Definir esquema del dataset
schema = StructType([
    StructField("sensor_id", IntegerType(), True),
    StructField("temperature", FloatType(), True),
    StructField("humidity", FloatType(), True),
    StructField("wind_speed", FloatType(), True),
    StructField("timestamp", StringType(), True)
])

# Rutas de entrada y salida
input_path = "/home/vboxuser/data/sensor_data_raw.csv"
output_path = "/home/vboxuser/results/batch_processed/"
summary_path = "/home/vboxuser/results/batch_summary_csv/"
counts_path = "/home/vboxuser/results/counts_by_sensor_csv/"

# Cargar datos
df = spark.read.csv(input_path, header=True, schema=schema)
df.printSchema()
df.show(5, truncate=False)

# Conversión de tipos y limpieza
df = df.withColumn("timestamp", to_timestamp(col("timestamp")))
df = df.filter(col("sensor_id").isNotNull() & col("timestamp").isNotNull())

# Corrección de valores fuera de rango
df_clean = df.withColumn(
    "temperature",
    when((col("temperature") < -50) | (col("temperature") > 60), None).otherwise(col("temperature"))
).withColumn(
    "humidity",
    when((col("humidity") < 0) | (col("humidity") > 100), None).otherwise(col("humidity"))
)

# Cálculo de medias por sensor
means_by_sensor = df_clean.groupBy("sensor_id").agg(
    avg("temperature").alias("avg_temp"),
    avg("humidity").alias("avg_hum")
)

# Imputación de valores nulos
df_join = df_clean.join(means_by_sensor, on="sensor_id", how="left")
df_imputed = df_join.withColumn(
    "temperature",
    when(col("temperature").isNull(), col("avg_temp")).otherwise(col("temperature"))
).withColumn(
    "humidity",
    when(col("humidity").isNull(), col("avg_hum")).otherwise(col("humidity"))
).drop("avg_temp", "avg_hum")

# Eliminación de registros aún nulos
df_final = df_imputed.dropna(subset=["temperature", "humidity"])

# Estadísticas y análisis exploratorio
total_count = df_final.count()
print("Total de registros:", total_count)

counts_by_sensor = df_final.groupBy("sensor_id").count()
counts_by_sensor.show(10, truncate=False)

summary = df_final.describe(["temperature", "humidity", "wind_speed"])
summary.show(truncate=False)

# Detección de outliers (temperatura)
stats = df_final.select(avg("temperature").alias("mean_t"), stddev("temperature").alias("std_t")).collect()[0]
mean_t = stats["mean_t"]
std_t = stats["std_t"]

df_outliers = df_final.withColumn(
    "is_temp_outlier",
    (col("temperature") > (mean_t + 3 * std_t)) | (col("temperature") < (mean_t - 3 * std_t))
)
df_outliers.filter(col("is_temp_outlier") == True).show(10, truncate=False)

# Almacenamiento de resultados
df_final.write.mode("overwrite").partitionBy("sensor_id").parquet(output_path)
summary.coalesce(1).write.mode("overwrite").csv(summary_path)
counts_by_sensor.coalesce(1).write.mode("overwrite").csv(counts_path)

spark.stop()
