import argparse

from common.spark_session import create_spark_session

def main():
    parser = argparse.ArgumentParser(description="Q3 - Contagem de acessos por status HTTP")

    parser.add_argument("input", help="Caminho do arquivo CSV no HDFS")

    args = parser.parse_args()

    spark = create_spark_session("Q3-Acessos-Por-Status")

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

        result = df.groupBy("status").count().orderBy("status")

        result.show(n=100, truncate=False)

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
