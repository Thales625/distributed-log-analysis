import argparse
import csv
import statistics
import subprocess
import sys
import time

from pathlib import Path

def parse_args():
    parser = argparse.ArgumentParser(description="Apache Spark Benchmark Q2")

    parser.add_argument("--input", required=True, help="HDFS CSV path")
    parser.add_argument("--runs", type=int, default=3, help="Number of runs (default: 3)")
    parser.add_argument("--output-dir", default="/user/aluno/benchmark/spark", help="HDFS result base path")
    parser.add_argument("--results", default="experiments/results/spark_benchmark.csv", help="CSV file to log execution times")
    parser.add_argument("--shuffle-partitions", type=int, default=200, help="Number of partitions for shuffle operations")
    parser.add_argument("--executor-cores", type=int, default=None, help="Number of cores per executor")
    parser.add_argument("--num-executors", type=int, default=None, help="Number of executors")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker-output", help=argparse.SUPPRESS)

    return parser.parse_args()

def run_query(input_path, output_path):
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col

    spark = SparkSession.builder.appName("Benchmark-Spark-Q2").getOrCreate()

    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)

        result = df.groupBy("ip").count().orderBy(col("ip").asc())

        result.write.mode("errorifexists").option("header", True).csv(output_path)

    finally:
        spark.stop()

def remove_hdfs_output(path):
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)

def run_benchmark(args):
    script_path = str(Path(__file__).resolve())
    results_path = Path(args.results)

    results_path.parent.mkdir(parents=True, exist_ok=True)

    rows = []
    times = []

    for run in range(1, args.runs + 1):
        output_path = f"{args.output_dir}/run_{run}"

        remove_hdfs_output(output_path)

        command = [
            "spark-submit",
            "--master", "yarn",
            "--deploy-mode", "client",
            "--conf", f"spark.sql.shuffle.partitions={args.shuffle_partitions}",
            "--conf", f"spark.default.parallelism={args.shuffle_partitions}",
            "--conf", "spark.dynamicAllocation.enabled=false",
        ]

        if args.executor_cores is not None:
            command.extend([
                "--conf", f"spark.executor.cores={args.executor_cores}"
            ])

        if args.num_executors is not None:
            command.extend([
                "--conf", f"spark.executor.instances={args.num_executors}"
            ])

        command.extend([
            script_path,
            "--worker",
            "--input", args.input,
            "--worker-output", output_path
        ])

        log_path = results_path.parent / f"spark_run_{run}.log"

        print(f"\nExecution {run}/{args.runs}")
        print(f"Input:  {args.input}")
        print(f"Output: {output_path}")

        start = time.perf_counter()

        with open(log_path, "w") as log:
            process = subprocess.run(
                command,
                stdout=log,
                stderr=subprocess.STDOUT,
                text=True
            )

        elapsed = time.perf_counter() - start

        if process.returncode != 0:
            print(f"error {run}.")
            print(log_path)
            raise RuntimeError(f"spark-submit ended return code: {process.returncode}")

        times.append(elapsed)

        rows.append({
            "framework": "Spark",
            "input": args.input,
            "run": run,
            "shuffle_partitions": args.shuffle_partitions,
            "executor_cores": args.executor_cores or "",
            "num_executors": args.num_executors or "",
            "elapsed_seconds": round(elapsed, 4),
            "output": output_path
        })

        print(f"Time: {elapsed:.4f} seconds")

    write_header = not results_path.exists()

    with open(results_path, "a", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())

        if write_header:
            writer.writeheader()

        writer.writerows(rows)

    print("\n=== Benchmark Sumary ===")
    print(f"Executions: {args.runs}")
    print(f"Median: {statistics.median(times):.4f} seconds")
    print(f"Min: {min(times):.4f} seconds")
    print(f"Max: {max(times):.4f} seconds")
    print(f"Results Path: {results_path}")


def main():
    args = parse_args()

    if args.runs < 1:
        raise ValueError("--runs must be greater than zero")

    if args.shuffle_partitions < 1:
        raise ValueError("--shuffle-partitions must be greater than zero")

    if args.worker:
        if not args.worker_output:
            raise ValueError("Invalid output path")

        run_query(args.input, args.worker_output)
    else:
        run_benchmark(args)

if __name__ == "__main__":
    main()
