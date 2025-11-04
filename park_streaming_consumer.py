# ================================================================
# CURSO: Big Data (202016911)
# AUTOR: Yoan Nicolás Castellanos Cristancho
# ARCHIVO: spark_streaming_consumer.py
# DESCRIPCIÓN:
# Procesamiento en tiempo real con Apache Spark Structured Streaming
# que consume mensajes desde Kafka, calcula promedios y detecta anomalías.
# ================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, count, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, LongType

# Inicializar sesión Spark
spark = SparkSession.builder.appName("SparkKafkaStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Esquema del mensaje JSON
schema = StructType([
    StructField("sensor_id", IntegerType()),
    StructField("temperature", FloatType()),
    StructField("humidity", FloatType()),
    StructField("wind_speed", FloatType()),
    StructField("timestamp", LongType())
])

kafka_bootstrap = "localhost:9092"
kafka_topic = "sensor_data"

# Lectura del stream desde Kafka
raw_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap) \
    .option("subscribe", kafka_topic) \
    .option("startingOffsets", "latest") \
    .load()

# Parsear JSON y convertir timestamp
json_df = raw_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
stream_df = json_df.withColumn("event_time", to_timestamp((col("timestamp")).cast("timestamp")))

# Ventanas de agregación de 1 minuto
windowed_agg = stream_df.groupBy(window(col("event_time"), "1 minute"), col("sensor_id")).agg(
    avg("temperature").alias("avg_temperature"),
    avg("humidity").alias("avg_humidity"),
    count("*").alias("events_count")
)

# Detección de anomalías
anomalies = stream_df.filter(col("temperature") > 32.0) \
    .select("sensor_id", "temperature", "humidity", "event_time")

# Salidas a consola
query_agg = windowed_agg.writeStream.outputMode("update").format("console").option("truncate", False).start()
query_anom = anomalies.writeStream.outputMode("append").format("console").option("truncate", False).start()

# Guardado en Parquet
parquet_sink = "/home/vboxuser/results/streaming_agg/"
query_parquet = windowed_agg.writeStream.outputMode("update").format("parquet") \
    .option("path", parquet_sink) \
    .option("checkpointLocation", "/home/vboxuser/checkpoints/streaming_agg") \
    .start()

query_agg.awaitTermination()
query_anom.awaitTermination()
