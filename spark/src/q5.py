import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

from common.spark_session import create_spark_session

def main():
    parser = argparse.ArgumentParser(description="Q5 - Top 10 recursos mais acessados")

    parser.add_argument("input", help="Caminho do arquivo CSV no HDFS")

    args = parser.parse_args()

    spark = create_spark_session("Q5-Top-Recursos")

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

        result = df.groupBy("recurso").agg(count("*").alias("acessos")).orderBy(col("acessos").desc(), col("recurso").asc()).limit(10)

        result.show(n=10, truncate=False)

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
