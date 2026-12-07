
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import count


def run_spark_analysis(csv_path):
    start = time.time()

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("SIGNALFUSE")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(csv_path)
        )

        total_records = df.count()

        category_counts = (
            df.groupBy("category")
            .agg(count("*").alias("incident_count"))
            .orderBy("incident_count", ascending=False)
        )

        results = category_counts.toPandas()
        execution_time = round(time.time() - start, 2)

        return {
            "total_records": total_records,
            "category_counts": results,
            "execution_time": execution_time,
        }

    finally:
        spark.stop()
