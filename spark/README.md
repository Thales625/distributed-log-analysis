Implementações das consultas Q1 a Q5 utilizando Python e Apache Spark.

## COMANDOS NO CLUSTER:

```bash
# --- APACHE SPARK ---
# TAREFA Q1
spark-submit --master yarn --deploy-mode client spark/src/q1.py hdfs:///user/aluno/logs/logs_exemplo.csv

# TAREFA Q2
spark-submit --master yarn --deploy-mode client spark/src/q2.py hdfs:///user/aluno/logs/logs_exemplo.csv

# TAREFA Q3
spark-submit --master yarn --deploy-mode client spark/src/q3.py hdfs:///user/aluno/logs/logs_exemplo.csv

# TAREFA Q4
spark-submit --master yarn --deploy-mode client spark/src/q4.py hdfs:///user/aluno/logs/logs_exemplo.csv

# TAREFA Q5
spark-submit --master yarn --deploy-mode client spark/src/q5.py hdfs:///user/aluno/logs/logs_exemplo.csv

# BENCHMARK Q2
python3 experiments/benchmark_spark_q2.py --input hdfs:///user/aluno/logs/logs_10k.csv
python3 experiments/benchmark_spark_q2.py --input hdfs:///user/aluno/logs/logs_1m.csv
python3 experiments/benchmark_spark_q2.py --input hdfs:///user/aluno/logs/logs_10m.csv

cat experiments/results/spark_benchmark.csv
```
