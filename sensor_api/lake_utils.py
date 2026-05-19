from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, count, to_date
from datetime import datetime

def get_spark():
    try:
        spark = SparkSession.builder \
            .appName("SensorLakeQuery") \
            .master("local[*]") \
            .getOrCreate()
        return spark
    except:
        return None

def get_sensor_types():
    # 没有数据也返回默认传感器类型
    return ["temperature", "humidity", "pressure"]

def get_statistics(sensor_type: str, days: int = 7):
    spark = get_spark()
    if not spark:
        return []

    try:
        df = spark.read.parquet("/tmp/datalake/curated/domain=iot/")
    except:
        # 没有数据 → 返回空列表，不报错
        spark.stop()
        return []

    cutoff = (datetime.now().timestamp() - days * 86400) * 1000

    stats_df = df.filter(col("sensor") == sensor_type) \
        .filter(col("timestamp") >= cutoff) \
        .groupBy(to_date(col("timestamp")).alias("date")) \
        .agg(
            count("*").alias("count"),
            avg("value").alias("avg_value"),
            min("value").alias("min_value"),
            max("value").alias("max_value")
        )

    stats = stats_df.toPandas().to_dict("records")
    spark.stop()
    return stats
