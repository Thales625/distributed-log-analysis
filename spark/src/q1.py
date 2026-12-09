import argparse

from common.spark_session import create_spark_session

def main():
    parser = argparse.ArgumentParser(description="Q1 - Total de acessos")

    parser.add_argument("input", help="Caminho do arquivo CSV no HDFS")

    args = parser.parse_args()

    spark = create_spark_session("Q1-Total-Acessos")

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

        total = df.count()

        print(f"Total de acessos: {total}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

