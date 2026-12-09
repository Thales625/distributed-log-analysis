import argparse
from common.spark_session import create_spark_session

def main():
    parser = argparse.ArgumentParser(description="Q2 - Contagem de acessos por IP")

    parser.add_argument("input", help="Caminho do arquivo CSV no HDFS")

    args = parser.parse_args()

    spark = create_spark_session("Q2-Acessos-Por-IP")

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

        result = df.groupBy("ip").count().orderBy("ip")

        result.show(n=100, truncate=False)

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
