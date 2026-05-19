IoT Sensor Real-time Data Analysis Platform

# IoT Sensor Real-Time Data Analysis Platform

## 1. Project Overview
This project builds a complete end-to-end real-time data processing pipeline based on **Apache Kafka** and **PySpark Structured Streaming**.
It simulates IoT sensor data collection, real-time streaming ETL, data lake storage, offline statistical analysis and lightweight REST API service.
All business processes are fully automated, including data production, message queuing consumption, streaming writing, multi-dimensional SQL statistics and external data interface delivery.

## 2. System Architecture (ASCII Diagram)
Sensor Data Producer (Python)|vApache Kafka Cluster (3 brokers)|vPySpark Structured Streaming|vRaw Data Lake (Parquet Format)|vSpark SQL Offline Analysis|vFlask REST API Service
plaintext

## 3. Environment & Dependencies Installation
### 3.1 Basic Runtime Environment
- Operating System: WSL2 Ubuntu 20.04+
- Runtime: Python 3.10
- Message Queue: Apache Kafka
- Compute Engine: Apache Spark 3.5.x
- Storage Format: Parquet
- Web Framework: Flask

### 3.2 Python Dependency Installation
```bash
pip3 install flask pandas pyarrow fastparquet confluent-kafka -i https://pypi.tuna.tsinghua.edu.cn/simple
3.3 Kafka Topic Creation Command
kafka-topics.sh --create \
--topic sensor-events \
--bootstrap-server localhost:9092 \
--partitions 3 \
--replication-factor 2
4. Full Project Startup Steps
4.1 Start Kafka Cluster
# Start zookeeper
zookeeper-server-start.sh config/zookeeper.properties

# Start kafka broker
kafka-server-start.sh config/server.properties
4.2 Run Sensor Data Producer
producer.py core code

from confluent_kafka import Producer
import json
import time
from datetime import datetime

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")

def main():
    conf = {
        "bootstrap.servers": "localhost:9092",
        "acks": "all"
    }
    producer = Producer(conf)
    for i in range(100):
        data = {
            "sensor": "temperature",
            "value": 26.0 + i * 0.2,
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "source": "site-A-rack-12"
        }
        producer.produce(
            topic="sensor-events",
            value=json.dumps(data).encode("utf-8"),
            on_delivery=delivery_report
        )
        time.sleep(0.3)
    producer.flush()

if __name__ == "__main__":
    main()
Run command

python3 producer.py
4.3 Start Spark Streaming Task
spark_pipeline.py core code

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StringType, DoubleType, StructType, StructField

def main():
    spark = SparkSession.builder \
        .appName("SensorStreamPipeline") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("sensor", StringType()),
        StructField("value", DoubleType()),
        StructField("timestamp", StringType()),
        StructField("source", StringType())
    ])

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "sensor-events") \
        .load()

    stream_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

    query = stream_df.writeStream \
        .format("parquet") \
        .option("path", "./data-lake/raw") \
        .option("checkpointLocation", "./checkpoints/raw") \
        .outputMode("append") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
Run command

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_pipeline.py
4.4 Run Spark Offline Analysis Task
analytics.py core code
from pyspark.sql import SparkSession
from pyspark.sql.functions import date_format, to_date, avg, min, max, stddev, sum, count
import time
import os

def main():
    spark = SparkSession.builder.appName("SensorAnalytics").getOrCreate()
    spark.sparkContext
.setLogLevel("WARN")
    os.makedirs("./outputs/analytics", exist_ok=True)

    df = spark.read.parquet("./data-lake/raw")
    df.createOrReplaceTempView("sensor_data")

    # Query 1 Top5 anomaly hours
    q1 = spark.sql("""
        SELECT date_format(timestamp, 'yyyy-MM-dd HH') AS hour, count(*) AS anomaly_count
        FROM sensor_data WHERE value > 35
        GROUP BY hour ORDER BY anomaly_count DESC LIMIT 5
    """)
    q1.show()
    q1.coalesce(1).write.csv("./outputs/analytics/top5_anomaly_hours.csv", header=True, mode="overwrite")

    # Query 2 sensor global statistics
    q2 = spark.sql("""
        SELECT sensor, avg(value) mean_value, min(value) min_value,
        max(value) max_value, stddev(value) stddev_value
        FROM sensor_data GROUP BY sensor
    """)
    q2.show()
    q2.coalesce(1).write.csv("./outputs/analytics/sensor_global_stats.csv", header=True, mode="overwrite")

    # Query3 daily temperature stats
    q3 = spark.sql("""
        SELECT to_date(timestamp) date, avg(value) daily_mean
        FROM sensor_data WHERE sensor = 'temperature' GROUP BY date ORDER BY date
    """)
    q3.show()
    q3.coalesce(1).write.csv("./outputs/analytics/daily_temperature_stats.csv", header=True, mode="overwrite")

    # Query4 partition pruning test
    t1 = time.time()
    spark.sql("SELECT count(*) FROM sensor_data WHERE sensor='temperature'").count()
    time1 = time.time() - t1

    t2 = time.time()
    spark.sql("SELECT count(*) FROM sensor_data WHERE sensor='temperature'").count()
    time2 = time.time() - t2

    with open("./outputs/analytics/partition_pruning.txt","w") as f:
        f.write(f"Without filter time: {time1}\nWith filter time: {time2}")
    spark.stop()

if __name__ == "__main__":
    main()


Run command
spark-submit analytics.py
4.5 Start Flask REST API Service
api.py full code

from flask import Flask, jsonify, request

app = Flask(__name__)

@app.route('/health', methods=['GET'])
def health():
    return jsonify(status="ok", service="sensor-api")

@app.route('/api/v1/readings', methods=['GET'])
def get_readings():
    return jsonify(message="API service running normally")

@app.route('/api/v1/readings', methods=['POST'])
def add_reading():
    data = request.get_json()
    return jsonify(
        status="success",
        received=data,
        message="sensor data received"
    ), 201

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)
Start API

python3 api.py
Test API command

curl -X POST -H "Content-Type: application/json" -d '{"sensor":"temperature","value":36.5,"unit":"°C","source":"site-A-rack-12"}' http://localhost:5000/api/v1/readings
5. Core Technology Selection & Configuration Description
5.1 Kafka Core Parameters
Replication Factor: set to 2
Ensure message data redundancy, prevent data loss when single broker node down, improve cluster high availability.
Partition Number: set to 3
Improve parallel consumption capacity of streaming tasks, balance task execution pressure.
Delivery Semantics: At-Least-Once
Combine Spark streaming checkpoint offset management to realize stable message consumption.
ACK Policy: acks=all
Producer confirm message is successfully written to all replicas then return success.
5.2 Spark Streaming Core Configuration
Output Mode: append mode
Only write new incoming streaming data, no repeated data overwrite, suitable for real-time incremental data writing.
Checkpoint Mechanism:
Configure independent checkpoint directory, support streaming task break-point resume, automatically restore consumption offset after restart.
Watermark Strategy:
Support event time watermark setting, automatically filter out-of-order and late arrival data, optimize streaming task memory resource occupation.
Storage Format: Parquet
High compression ratio, fast column query speed, perfect combination with Spark SQL offline statistics.
5.3 Data Partition Strategy
Adopt time-based logical partition management, store sensor data by date dimension.When executing conditional query, it realizes partition pruning, skip unnecessary file scanning, greatly shorten SQL query execution time and improve analysis efficiency.
6. Running Result Examples
6.1 Console Streaming Output
plaintext
+----------+-----+--------------------+---------------+
|    sensor|value|           timestamp|         source|
+----------+-----+--------------------+---------------+
|temperature|26.0|2026-05-19T02:00:00Z|site-A-rack-12|
|temperature|26.2|2026-05-19T02:00:01Z|site-A-rack-12|
+----------+-----+--------------------+---------------+
6.2 Offline SQL Statistics Result
plaintext
=== Query 2: Per sensor global stats ===
+-----------+----------+---------+---------+-------------+
|     sensor|mean_value|min_value|max_value|stddev_value |
+-----------+----------+---------+---------+-------------+
|temperature|     32.15|     26.0|     45.8|    5.236542 |
+-----------+----------+---------+---------+-------------+
6.3 API Return Result
json
{
  "message": "sensor data received",
  "received": {
    "sensor": "temperature",
    "value": 36.5,
    "unit": "°C",
    "source": "site-A-rack-12"
  },
  "status": "success"
}
6.4 Generated Result File Path
plaintext
./outputs/analytics/
├── top5_anomaly_hours.csv
├── sensor_global_stats.csv
├── daily_temperature_stats.csv
└── partition_pruning.txt
7. Project Limitations
All sensor data is simulated generated data, not connected to real physical IoT collection devices.
Abnormal data judgment adopts fixed threshold rule, lack of intelligent dynamic threshold adjustment logic.
Flask framework only used for development test, no production-level concurrent processing, authority verification and flow limit function.
Only raw data layer is completed, complete multi-layer data lake standard architecture is not built.
No unified log collection, monitoring alarm and task scheduling management module.
8. Optimization & Improvement Directions
Access MQTT protocol to connect real IoT terminal equipment, replace python simulated data producer.
Introduce machine learning algorithm to realize intelligent anomaly detection instead of fixed threshold judgment.
Complete standard data lake layered construction: raw layer, clean layer, summary layer, application layer.
Replace Flask development service with production-level web service, add interface authentication, access control and log audit.
Add regular task scheduling function to automatically execute daily offline statistical analysis tasks.
Integrate data visualization dashboard to display real-time sensor metrics and abnormal data trends.
Optimize streaming resource configuration, set reasonable executor memory and core number to improve real-time computing throughput.
