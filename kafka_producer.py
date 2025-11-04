# ================================================================
# CURSO: Big Data (202016911)
# AUTOR: Yoan Nicolás Castellanos Cristancho
# ARCHIVO: kafka_producer.py
# DESCRIPCIÓN:
# Genera datos simulados de sensores y los envía a un topic de Kafka.
# ================================================================

import time
import json
import random
from kafka import KafkaProducer

# Inicializar productor Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

def generate_sensor_data():
    return {
        "sensor_id": random.randint(1, 10),
        "temperature": round(random.uniform(15, 35), 2),
        "humidity": round(random.uniform(20, 90), 2),
        "wind_speed": round(random.uniform(0, 12), 2),
        "timestamp": int(time.time())
    }

if __name__ == "__main__":
    while True:
        data = generate_sensor_data()
        producer.send('sensor_data', value=data)
        print("Enviado:", data)
        time.sleep(1)
