import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

from common.spark_session import create_spark_session

def main():
    parser = argparse.ArgumentParser(description="Q4 - Soma de bytes por recurso")

    parser.add_argument("input", help="Caminho do arquivo CSV no HDFS")

    args = parser.parse_args()

    spark = create_spark_session("Q4-Bytes-Por-Recurso")

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

        result = df.groupBy("recurso").agg(sum("bytes").alias("total_bytes")).orderBy("recurso")

        result.show(n=100, truncate=False)

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
