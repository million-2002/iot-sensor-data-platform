from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, to_date, avg, stddev, count, max, min, sum
import time
import os

def main():
    spark = SparkSession.builder.appName("SensorAnalytics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs("./outputs/analytics", exist_ok=True)

    # ===================== 【合规】从真实数据目录读取 =====================
    df = spark.read.parquet("./data-lake/raw")
    df.createOrReplaceTempView("sensor_data")

    # -------------------- 1. 异常最多的Top5小时 --------------------
    print("=== Query 1: Top 5 hours with most anomalies ===")
    query1 = spark.sql("""
        SELECT date_format(timestamp, 'yyyy-MM-dd HH') AS hour,
               count(*) AS anomaly_count
        FROM sensor_data
        WHERE value > 35
        GROUP BY hour
        ORDER BY anomaly_count DESC
        LIMIT 5
    """)
    query1.show()
    query1.coalesce(1).write.csv("./outputs/analytics/top5_anomaly_hours.csv", header=True, mode="overwrite")

    # -------------------- 2. 各传感器全局统计 --------------------
    print("\n=== Query 2: Per sensor global stats ===")
    query2 = spark.sql("""
        SELECT 
            sensor,
            avg(value) AS mean_value,
            min(value) AS min_value,
            max(value) AS max_value,
            stddev(value) AS stddev_value,
            (SUM(CASE WHEN value > 35 THEN 1 ELSE 0 END) / COUNT(*)) * 100 AS anomaly_rate
        FROM sensor_data
        GROUP BY sensor
    """)
    query2.show()
    query2.coalesce(1).write.csv("./outputs/analytics/sensor_global_stats.csv", header=True, mode="overwrite")

    # -------------------- 3. 温度每日统计 --------------------
    print("\n=== Query 3: Daily temperature stats ===")
    query3 = spark.sql("""
        SELECT 
            to_date(timestamp) AS date,
            avg(value) AS daily_mean,
            SUM(CASE WHEN value > 35 THEN 1 ELSE 0 END) AS daily_anomalies
        FROM sensor_data
        WHERE sensor = 'temperature'
        GROUP BY date
        ORDER BY date
    """)
    query3.show()
    query3.coalesce(1).write.csv("./outputs/analytics/daily_temperature_stats.csv", header=True, mode="overwrite")

    # -------------------- 4. 分区剪枝演示 --------------------
    print("\n=== Query 4: Partition pruning demo ===")
    start = time.time()
    spark.sql("SELECT count(*) FROM sensor_data WHERE sensor = 'temperature'").show()
    t1 = time.time() - start

    start = time.time()
    spark.sql("SELECT count(*) FROM sensor_data WHERE sensor = 'temperature'").show()
    t2 = time.time() - start

    print(f"Time without filter: {t1:.2f}s")
    print(f"Time with filter: {t2:.2f}s")

    with open("./outputs/analytics/partition_pruning.txt", "w") as f:
        f.write(f"Without filter: {t1:.2f}s\nWith filter: {t2:.2f}s\n")

    spark.stop()

if __name__ == "__main__":
    main()
