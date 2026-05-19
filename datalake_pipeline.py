from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp,
    year, month, dayofmonth, hour
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType,
    LongType, BooleanType
)

# --------------------------
# 路径配置
# --------------------------
LAKE_ROOT = "/tmp/datalake"
RAW_PATH = f"{LAKE_ROOT}/raw/source=kafka/topic=sensor-events"
CURATED_PATH = f"{LAKE_ROOT}/curated/domain=iot"

CKPT_RAW = "/tmp/datalake-ckpt/raw"
CKPT_CUR = "/tmp/datalake-ckpt/curated"

KAFKA_BROKERS = "localhost:9092,localhost:9094,localhost:9096"
TOPIC = "sensor-events"

# --------------------------
# Spark
# --------------------------
spark = SparkSession.builder \
    .appName("DataLakePipeline") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --------------------------
# Schema
# --------------------------
SENSOR_SCHEMA = StructType([
    StructField("sensor", StringType(), False),
    StructField("value", DoubleType(), False),
    StructField("unit", StringType(), False),
    StructField("timestamp", LongType(), False),
    StructField("source", StringType(), True),
    StructField("anomaly", BooleanType(), True),
])

# --------------------------
# 读取 Kafka
# --------------------------
raw_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

# --------------------------
# 写入 RAW ZONE（立刻写）
# --------------------------
query_raw = raw_kafka \
    .select(col("value").cast("string")) \
    .writeStream \
    .outputMode("append") \
    .format("json") \
    .option("path", RAW_PATH) \
    .option("checkpointLocation", CKPT_RAW) \
    .trigger(availableNow=True) \
    .start()

query_raw.awaitTermination()

# --------------------------
# 写入 CURATED ZONE（清洗 + 立刻写）
# --------------------------
parsed = raw_kafka \
    .select(from_json(col("value").cast("string"), SENSOR_SCHEMA).alias("d")) \
    .select(
        col("d.sensor").alias("sensor_type"),
        col("d.value"),
        col("d.unit"),
        col("d.anomaly").alias("is_anomaly"),
        (col("d.timestamp") / 1000).cast("timestamp").alias("event_time")
    ) \
    .filter(col("sensor_type").isNotNull()) \
    .filter(col("value").isNotNull())

curated = parsed \
    .withColumn("year", year("event_time")) \
    .withColumn("month", month("event_time")) \
    .withColumn("day", dayofmonth("event_time"))

query_curated = curated.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", CURATED_PATH) \
    .option("checkpointLocation", CKPT_CUR) \
    .option("compression", "snappy") \
    .partitionBy("sensor_type", "year", "month", "day") \
    .trigger(availableNow=True) \
    .start()

query_curated.awaitTermination()

print("✅ 数据已成功写入 RAW 和 CURATED ZONE！")
spark.stop()
