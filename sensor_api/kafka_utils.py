import time
from kafka import KafkaProducer, KafkaConsumer, TopicPartition
import json
from datetime import datetime

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "sensor-readings"

def get_latest_readings(sensor_type: str, n: int = 1):
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    tp = TopicPartition(TOPIC_NAME, 0)
    consumer.assign([tp])
    consumer.seek_to_end(tp)
    end_offset = consumer.position(tp)

    start = max(0, end_offset - 50)
    consumer.seek(tp, start)

    readings = []
    timeout = time.time() + 2

    for msg in consumer:
        if time.time() > timeout:
            break

        data = msg.value
        if data.get("sensor") == sensor_type:
            readings.append(data)
            if len(readings) >= n:
                break

    consumer.close()
    return readings[-n:] if readings else []

def publish_reading(reading: dict):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda m: json.dumps(m).encode("utf-8")
    )
    future = producer.send(TOPIC_NAME, reading)
    record_metadata = future.get(timeout=10)
    producer.flush()
    producer.close()
    return {
        "topic": record_metadata.topic,
        "partition": record_metadata.partition,
        "offset": record_metadata.offset
    }
