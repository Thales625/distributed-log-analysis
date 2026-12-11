import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

CSV_PATH = "report/data.csv"

df = pd.read_csv(CSV_PATH)

OUTPUT_DIR = Path("report/plots")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# normalize data
df["elapsed_seconds"] = pd.to_numeric(df["elapsed_seconds"], errors="coerce")

for column in ["shuffle_partitions", "executor_cores", "num_executors"]:
    df[column] = pd.to_numeric(df[column], errors="coerce")

df["volume"] = df["input"].str.extract(r"(logs_[^/]+\.csv)")
df["volume"] = df["volume"].str.replace("logs_", "", regex=False).str.replace(".csv", "", regex=False)

df = df.dropna(subset=["elapsed_seconds", "volume"])

# comparison Hadoop x Spark
spark_default = df[(df["framework"] == "Spark") & (df["num_executors"].isna())]

hadoop = df[df["framework"] == "Hadoop"]

comparison = pd.concat([hadoop[["framework", "volume", "elapsed_seconds"]], spark_default[["framework", "volume", "elapsed_seconds"]]])

medians = comparison.groupby(["framework", "volume"])["elapsed_seconds"].median().unstack()

ax = medians.plot(kind="bar", figsize=(10, 6), width=0.75)

ax.set_title("Comparação de desempenho: Hadoop x Spark")
ax.set_xlabel("Volume de dados")
ax.set_ylabel("Tempo de execução (s)")
ax.legend(title="Framework")
ax.grid(axis="y", linestyle="--", alpha=0.5)

plt.xticks(rotation=0)
plt.tight_layout()
plt.savefig(OUTPUT_DIR / "comparacao_frameworks.png", dpi=300)
plt.close()

# Spark parallelism
spark_parallel = df[(df["framework"] == "Spark") & (df["num_executors"].notna())].copy()

if not spark_parallel.empty:
    parallel_medians = spark_parallel.groupby("num_executors")["elapsed_seconds"].median()

    ax = parallel_medians.plot(kind="bar", figsize=(8, 5), width=0.65)

    ax.set_title("Desempenho do Spark por número de executores")
    ax.set_xlabel("Número de executores")
    ax.set_ylabel("Tempo mediano (s)")
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    plt.xticks(rotation=0)
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "paralelismo_spark.png", dpi=300)
    plt.close()

# comparacao por volume
if not comparison.empty:
    fig, ax = plt.subplots(figsize=(11, 6))

    comparison.boxplot(
        column="elapsed_seconds",
        by=["volume", "framework"],
        ax=ax,
        grid=False
    )

    ax.set_title("Distribuição dos tempos de execução")
    fig.suptitle("")
    ax.set_xlabel("Volume e framework")
    ax.set_ylabel("Tempo de execução (s)")
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "distribuicao_tempos.png", dpi=300)
    plt.close()

# resumo
print("\n=== Medianas por framework e volume ===")

summary = comparison.groupby(["framework", "volume"])["elapsed_seconds"].agg(["median", "min", "max", "count"])

print(summary.round(3))

if not spark_parallel.empty:
    print("\n=== Paralelismo Spark ===")

    parallel_summary = spark_parallel.groupby("num_executors")["elapsed_seconds"].agg(["median", "min", "max", "count"])

    print(parallel_summary.round(3))

print(f"\nGráficos salvos em: {OUTPUT_DIR}")
