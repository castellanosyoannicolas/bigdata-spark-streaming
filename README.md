# Big Data: Procesamiento en Tiempo Real con Apache Spark y Kafka

## Autor
Yoan Nicolás Castellanos Cristancho  
Universidad Nacional Abierta y a Distancia (UNAD)  
Curso: Big Data  
Código: 202016911

## Descripción del proyecto
Este proyecto desarrolla una arquitectura de procesamiento de datos en tiempo real utilizando Apache Spark Structured Streaming y Apache Kafka.  
El objetivo es simular el envío de datos meteorológicos desde sensores (temperatura, humedad y velocidad del viento), procesarlos en tiempo real y detectar valores anómalos.

El sistema está compuesto por tres componentes:
1. Procesamiento Batch (batch_processing.py): Limpieza y análisis del dataset original.
2. Kafka Producer (kafka_producer.py): Generación y envío de datos simulados.
3. Spark Streaming Consumer (spark_streaming_consumer.py): Procesamiento en tiempo real y detección de anomalías.

## Arquitectura general
Kafka Producer → Kafka Broker (Topic: sensor_data) → Spark Structured Streaming → Parquet / Consola

## Requisitos previos
- Apache Spark 3.x
- Apache Kafka
- Python 3.8 o superior
- Java 8 o superior
- Librerías requeridas:
