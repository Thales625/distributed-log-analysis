# COMANDOS NO CLUSTER:
```bash
./iniciar-cluster.sh 
ssh worker-1 hostname
ssh worker-2 hostname
ssh worker-3 hostname
jps
hdfs dfsadmin -report
yarn node -list

# CLONAR REPO & GERAR LOGS
git clone https://github.com/Thales625/distributed-log-analysis.git
cd distributed-log-analysis/
python3 generator/gerar_logs.py --registros 10000 --saida data/logs_10k.csv
python3 generator/gerar_logs.py --registros 1000000 --saida data/logs_1m.csv
python3 generator/gerar_logs.py --registros 10000000 --saida data/logs_10m.csv

# CRIAR DIRETORIO E ENVIAR DADOS PRO HDFS 
hdfs dfs -mkdir -p /user/aluno/logs
hdfs dfs -put data/logs_exemplo.csv /user/aluno/logs/
hdfs dfs -put data/logs_10k.csv /user/aluno/logs/
hdfs dfs -put data/logs_1m.csv /user/aluno/logs/
hdfs dfs -put data/logs_10m.csv /user/aluno/logs/
hdfs dfs -ls /user/aluno/logs/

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
