from confluent_kafka import Producer
import json
import time
from datetime import datetime

def delivery_report(err, msg):
    if err:
        print(f"Failed: {err}")
    else:
        print(f"✅ Sent to {msg.topic()} [{msg.partition()}]")

def main():
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'acks': 'all'
    }

    producer = Producer(conf)

    for i in range(50):
        event = {
            "sensor": "temperature",
            "value": 25.5 + (i * 0.1),
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "source": "site-A-rack-12"
        }

        producer.produce(
            "sensor-events",
            key=str(i).encode(),
            value=json.dumps(event).encode(),
            on_delivery=delivery_report
        )
        producer.poll(0)
        time.sleep(0.2)

    producer.flush()
    print("\n🎉 ALL DATA SENT TO KAFKA!")

if __name__ == "__main__":
    main()
